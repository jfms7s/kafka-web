from typing import Any

import pytest
from confluent_kafka import IsolationLevel, KafkaError, KafkaException

from kafka_web.api.schemas import SnapshotRequest
from kafka_web.errors import BrokerError, KafkaTimeout, NotFound, ValidationFailed
from kafka_web.services.consume import POLL_SLICE_S, consume_snapshot
from tests.fakes import FakeClock, FakeConsumer, FakeMessage, FakeOffsetsAdmin, eof

CONF = {"bootstrap.servers": "b1:9092", "sasl.password": "s3cret"}


class Harness:
    """Runs `consume_snapshot` against one FakeConsumer on a fake clock."""

    def __init__(self, *, watermark_error: Exception | None = None, **consumer_kwargs: Any) -> None:
        self.clock = FakeClock()
        self.consumers: list[FakeConsumer] = []
        self._kwargs = consumer_kwargs
        self.admin = FakeOffsetsAdmin(
            consumer_kwargs.get("marks"),
            clock=self.clock,
            call_cost=consumer_kwargs.get("call_cost", 0.0),
            error=watermark_error,
        )

    def factory(self, conf: dict[str, Any]) -> FakeConsumer:
        consumer = FakeConsumer(conf, clock=self.clock, **self._kwargs)
        self.consumers.append(consumer)
        return consumer

    def run(self, **params: Any):
        return consume_snapshot(
            CONF,
            self.admin,
            "orders",
            SnapshotRequest(**params),
            consumer_factory=self.factory,
            clock=self.clock,
        )

    @property
    def consumer(self) -> FakeConsumer:
        assert len(self.consumers) == 1
        return self.consumers[0]


def msgs(partition: int, start: int, stop: int, ts: int = 1000) -> list[FakeMessage]:
    return [
        FakeMessage(partition=partition, offset=o, key=f"k{o}".encode(), timestamp=(1, ts + o))
        for o in range(start, stop)
    ]


def test_stops_at_count() -> None:
    h = Harness(marks={0: (0, 10)}, script=msgs(0, 0, 10))

    result = h.run(start="earliest", count=3)

    assert [m.offset for m in result] == [0, 1, 2]
    assert h.consumer.batch_sizes == [2]  # first by poll, the drain capped at what `count` allows


def test_stops_at_deadline_on_an_idle_topic() -> None:
    h = Harness(marks={0: (0, 5)}, script=[])

    result = h.run(start="earliest", timeout=2)

    assert result == []
    assert h.clock.now == pytest.approx(1002.0)  # exactly the 2 s budget was waited
    assert max(h.consumer.poll_timeouts) <= 0.5
    assert h.consumer.closed


def test_poll_timeout_never_overshoots_the_deadline() -> None:
    h = Harness(marks={0: (0, 5)}, script=[])

    h.run(start="earliest", timeout=1.2)

    assert sum(h.consumer.poll_timeouts) == pytest.approx(1.2)


def test_returns_early_when_every_partition_reached_its_end() -> None:
    h = Harness(marks={0: (0, 2), 1: (0, 1)}, script=[*msgs(0, 0, 2), *msgs(1, 0, 1)])

    result = h.run(start="earliest", count=100, timeout=60)

    assert len(result) == 3
    assert len(h.consumer.poll_timeouts) == 1  # one batch took all three; no idle wait after
    assert h.clock.now < 1001


def test_partition_eof_marks_a_partition_done_even_if_end_offset_is_never_delivered() -> None:
    # Transaction markers / compaction leave offsets that are never delivered as messages.
    h = Harness(marks={0: (0, 10)}, script=[*msgs(0, 0, 2), eof(0, 2)])

    result = h.run(start="earliest", count=100, timeout=60)

    assert [m.offset for m in result] == [0, 1]
    assert h.clock.now < 1001


def test_ignores_messages_at_or_after_the_captured_end() -> None:
    h = Harness(marks={0: (0, 2)}, script=msgs(0, 0, 5))

    result = h.run(start="earliest", count=100)

    assert [m.offset for m in result] == [0, 1]


def test_a_message_at_the_captured_end_offset_is_left_out() -> None:
    # Offset 2 is a transaction marker (never delivered); offset 3 was produced after the end
    # offsets were read, so it is past the snapshot.
    h = Harness(marks={0: (0, 3)}, script=[*msgs(0, 0, 2), *msgs(0, 3, 4)])

    result = h.run(start="earliest", count=100)

    assert [m.offset for m in result] == [0, 1]


def test_a_message_from_an_unplanned_partition_is_skipped_not_the_end_of_the_poll() -> None:
    h = Harness(marks={0: (0, 2)}, script=[*msgs(5, 0, 1), *msgs(0, 0, 2)])

    result = h.run(start="earliest", count=100)

    assert [(m.partition, m.offset) for m in result] == [(0, 0), (0, 1)]


def test_partition_eof_events_are_skipped() -> None:
    h = Harness(marks={0: (0, 3), 1: (0, 1)}, script=[*msgs(0, 0, 3), eof(0, 3), *msgs(1, 0, 1)])

    result = h.run(start="earliest")

    assert len(result) == 4


def test_partition_eof_of_an_unplanned_partition_is_ignored() -> None:
    h = Harness(marks={0: (0, 2)}, script=[eof(5, 0), *msgs(0, 0, 2)])

    result = h.run(start="earliest", count=100)

    assert [(m.partition, m.offset) for m in result] == [(0, 0), (0, 1)]


def test_empty_plan_never_assigns_or_polls() -> None:
    h = Harness(marks={0: (0, 0), 1: (4, 4)})

    result = h.run(start="latest")

    assert result == []
    assert h.consumer.assigned is None
    assert "poll" not in h.consumer.calls
    assert "consume" not in h.consumer.calls
    assert h.consumer.closed


def test_consumer_is_closed_when_poll_raises() -> None:
    boom = KafkaException(KafkaError(KafkaError._ALL_BROKERS_DOWN, "all down"))
    h = Harness(marks={0: (0, 5)}, script=[boom])

    with pytest.raises(BrokerError) as exc:
        h.run(start="earliest")

    assert exc.value.code == "broker_unreachable"
    assert h.consumer.closed


def test_message_errors_other_than_eof_are_mapped_and_close_the_consumer() -> None:
    err = FakeMessage(error=KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART))
    h = Harness(marks={0: (0, 5)}, script=[err])

    with pytest.raises(NotFound):
        h.run(start="earliest")

    assert h.consumer.closed


def test_consumer_config_has_no_group_footprint() -> None:
    h = Harness(marks={0: (0, 1)}, script=msgs(0, 0, 1))

    h.run(start="earliest")
    conf = h.consumer.conf

    assert conf["group.id"].startswith("kafka-web-")
    assert conf["enable.auto.commit"] == "false"
    assert conf["enable.partition.eof"] == "true"
    assert conf["auto.offset.reset"] == "earliest"
    assert conf["bootstrap.servers"] == "b1:9092"
    assert conf["sasl.password"] == "s3cret"
    assert "assign" in h.consumer.calls  # FakeConsumer raises if subscribe/commit are called


def test_every_request_gets_its_own_group_id() -> None:
    h = Harness(marks={0: (0, 0)})

    h.run()
    h.run()

    assert h.consumers[0].conf["group.id"] != h.consumers[1].conf["group.id"]


def test_the_callers_config_is_not_mutated() -> None:
    h = Harness(marks={0: (0, 0)})

    h.run()

    assert "group.id" not in CONF


def test_every_blocking_call_has_an_explicit_timeout() -> None:
    h = Harness(marks={0: (0, 1), 1: (0, 1)}, script=[*msgs(0, 0, 1), *msgs(1, 0, 1)])

    h.run(start="earliest")

    assert h.consumer.metadata_timeouts == [10]
    assert h.admin.requests == [
        (10, "EarliestSpec", [0, 1]),
        (10, "LatestSpec", [0, 1]),
    ]  # one batched request each, not one call per partition


def test_twelve_partitions_cost_two_batched_offset_requests_not_twelve_lookups() -> None:
    marks = {p: (0, 3) for p in range(12)}
    h = Harness(marks=marks, script=[msg for p in marks for msg in msgs(p, 0, 3)])

    result = h.run(start="earliest", count=100)

    assert len(result) == 36
    # FakeConsumer.get_watermark_offsets raises: the consumer is never asked per partition.
    assert h.admin.requests == [
        (10, "EarliestSpec", list(range(12))),
        (10, "LatestSpec", list(range(12))),
    ]


def test_unknown_topic_is_404() -> None:
    h = Harness(topic="other")

    with pytest.raises(NotFound) as exc:
        h.run()

    assert exc.value.code == "topic_not_found"
    assert h.consumer.closed


def test_topic_metadata_error_unknown_topic_is_404() -> None:
    h = Harness(marks={0: (0, 1)}, topic_error=KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART))

    with pytest.raises(NotFound):
        h.run()

    assert h.consumer.closed


def test_partition_not_in_topic_is_a_validation_error_on_partition() -> None:
    h = Harness(marks={0: (0, 1), 1: (0, 1)})

    with pytest.raises(ValidationFailed) as exc:
        h.run(partition=7)

    assert exc.value.field == "partition"
    assert h.consumer.closed


def test_watermark_timeout_is_a_504_and_closes() -> None:
    timed_out = KafkaException(KafkaError(KafkaError._TIMED_OUT, "timed out"))
    h = Harness(marks={0: (0, 1)}, watermark_error=timed_out)

    with pytest.raises(KafkaTimeout):
        h.run()

    assert h.consumer.closed


@pytest.mark.parametrize(
    ("params", "field"),
    [
        ({"start": "offset", "partition": 0}, "offset"),
        ({"start": "offset", "offset": 3}, "partition"),
        ({"start": "timestamp"}, "timestamp"),
    ],
)
def test_incomplete_start_params_fail_before_any_consumer_is_created(
    params: dict[str, Any], field: str
) -> None:
    h = Harness()

    with pytest.raises(ValidationFailed) as exc:
        h.run(**params)

    assert exc.value.field == field
    assert h.consumers == []


def test_latest_keeps_the_newest_count_across_partitions() -> None:
    # P=2, count=3 -> per=2: 4 messages are read, the last 3 by timestamp are returned.
    script = [
        FakeMessage(partition=0, offset=8, timestamp=(1, 10)),
        FakeMessage(partition=0, offset=9, timestamp=(1, 30)),
        FakeMessage(partition=1, offset=3, timestamp=(1, 20)),
        FakeMessage(partition=1, offset=4, timestamp=(1, 40)),
    ]
    h = Harness(marks={0: (0, 10), 1: (0, 5)}, script=script)

    result = h.run(start="latest", count=3)

    assert h.consumer.assigned == [(0, 8), (1, 3)]
    assert [(m.partition, m.offset) for m in result] == [(1, 3), (0, 9), (1, 4)]


def test_results_are_sorted_by_timestamp_then_partition_then_offset() -> None:
    script = [
        FakeMessage(partition=1, offset=0, timestamp=(1, 5)),
        FakeMessage(partition=0, offset=1, timestamp=(1, 5)),
        FakeMessage(partition=0, offset=0, timestamp=(1, 5)),
        FakeMessage(partition=1, offset=1, timestamp=(1, 1)),
    ]
    h = Harness(marks={0: (0, 2), 1: (0, 2)}, script=script)

    result = h.run(start="earliest")

    assert [(m.partition, m.offset) for m in result] == [(1, 1), (0, 0), (0, 1), (1, 0)]


def test_messages_without_a_timestamp_sort_first() -> None:
    script = [
        FakeMessage(partition=0, offset=0, timestamp=(1, 9)),
        FakeMessage(partition=0, offset=1, timestamp=(0, -1)),
    ]
    h = Harness(marks={0: (0, 2)}, script=script)

    result = h.run(start="earliest")

    assert [m.offset for m in result] == [1, 0]


def test_offset_mode_assigns_the_clamped_offset_of_one_partition() -> None:
    h = Harness(marks={0: (0, 5), 1: (10, 20)}, script=msgs(1, 12, 20))

    result = h.run(start="offset", partition=1, offset=12, count=3)

    assert h.consumer.assigned == [(1, 12)]
    assert [m.offset for m in result] == [12, 13, 14]
    assert [partitions for _, _, partitions in h.admin.requests] == [[1], [1]]  # only that one


def test_timestamp_mode_skips_partitions_without_a_message_at_or_after_it() -> None:
    h = Harness(marks={0: (0, 5), 1: (0, 5)}, times={0: 2, 1: -1}, script=msgs(0, 2, 5))

    result = h.run(start="timestamp", timestamp=1234)

    assert h.consumer.assigned == [(0, 2)]
    assert [m.offset for m in result] == [2, 3, 4]


def test_timestamp_with_no_match_returns_empty_without_assigning() -> None:
    h = Harness(marks={0: (0, 5)}, times={})

    assert h.run(start="timestamp", timestamp=1234) == []
    assert h.consumer.assigned is None


def test_messages_are_decoded_views() -> None:
    h = Harness(
        marks={0: (0, 1)},
        script=[FakeMessage(offset=0, key=b"k", value=b'{"a": 1}', headers=[("h", b"\xff")])],
    )

    [view] = h.run(start="earliest")

    assert view.key.data == "k"
    assert view.value.is_json is True
    assert view.value.data == '{"a": 1}'
    assert view.headers[0].value.encoding == "base64"


def test_snapshot_params_defaults_and_bounds() -> None:
    p = SnapshotRequest()
    assert (p.count, p.timeout, p.start) == (100, 10, "latest")
    for bad in ({"count": 0}, {"count": 10_001}, {"timeout": 0.5}, {"timeout": 61}):
        with pytest.raises(ValueError):
            SnapshotRequest(**bad)


def test_negative_timestamps_are_rejected_as_listoffsets_sentinels() -> None:
    for sentinel in (-1, -2, -3):
        with pytest.raises(ValueError):
            SnapshotRequest(start="timestamp", timestamp=sentinel)
    assert SnapshotRequest(start="timestamp", timestamp=0).timestamp == 0


def test_a_failed_partition_in_offsets_for_times_fails_the_request() -> None:
    err = KafkaError(KafkaError._TIMED_OUT, "no answer")
    h = Harness(marks={0: (0, 5), 1: (0, 5)}, times={0: 2, 1: -1}, time_errors={1: err})

    with pytest.raises(KafkaTimeout):
        h.run(start="timestamp", timestamp=1234)

    assert h.consumer.assigned is None  # not a silently partial result
    assert h.consumer.closed


def test_offsets_for_times_error_for_an_unknown_partition_is_mapped() -> None:
    err = KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART)
    h = Harness(marks={0: (0, 5)}, time_errors={0: err})

    with pytest.raises(NotFound):
        h.run(start="timestamp", timestamp=1234)


def test_setup_calls_share_one_ten_second_budget() -> None:
    h = Harness(marks={0: (0, 5), 1: (0, 5)}, call_cost=3.0, times={0: 1, 1: 1})

    h.run(start="timestamp", timestamp=1234, timeout=2)

    c = h.consumer
    # Each call is capped by what is left of the 10 s setup budget, whatever `timeout` is.
    assert c.metadata_timeouts == [pytest.approx(10.0)]
    assert h.admin.timeouts == [pytest.approx(7.0), pytest.approx(7.0)]
    assert c.times_timeouts == [pytest.approx(4.0)]


def test_setup_exceeding_its_budget_is_a_504_not_an_unbounded_wait() -> None:
    h = Harness(marks={0: (0, 5), 1: (0, 5)}, times={0: 1, 1: 1}, call_cost=6.0)

    with pytest.raises(KafkaTimeout):
        h.run(start="timestamp", timestamp=1234, timeout=60)

    assert h.admin.timeouts == [pytest.approx(4.0), pytest.approx(4.0)]
    assert h.consumer.times_timeouts == []  # the third setup call never started
    assert h.consumer.poll_timeouts == []
    assert h.consumer.closed


def test_collection_window_is_the_full_timeout_after_setup() -> None:
    h = Harness(marks={0: (0, 5)}, call_cost=0.5)

    h.run(start="earliest", timeout=2)

    assert sum(h.consumer.poll_timeouts) == pytest.approx(2.0)
    assert h.clock.now == pytest.approx(1000 + 1.0 + 2.0)  # setup + the whole window


def test_slow_setup_does_not_eat_a_short_timeout() -> None:
    h = Harness(marks={0: (0, 5)}, call_cost=1.5)  # 3 s of setup

    result = h.run(start="earliest", timeout=1)

    assert result == []
    assert sum(h.consumer.poll_timeouts) == pytest.approx(1.0)  # still collects for 1 s


def test_worst_case_wall_time_is_setup_budget_plus_timeout() -> None:
    h = Harness(marks={0: (0, 5)}, call_cost=4.99)  # just inside the setup budget

    h.run(start="earliest", timeout=3)

    assert h.clock.now - 1000 == pytest.approx(2 * 4.99 + 3)  # metadata + watermarks, then collect
    assert h.clock.now - 1000 <= 10 + 3


def test_a_call_never_waits_longer_than_its_own_cap_even_with_a_big_budget() -> None:
    h = Harness(marks={0: (0, 1)}, script=msgs(0, 0, 1))

    h.run(start="earliest", timeout=60)

    assert h.consumer.metadata_timeouts == [10]
    assert h.admin.timeouts == [10, 10]


def test_snapshot_consumer_never_auto_creates_topics_whatever_the_client_config() -> None:
    h = Harness(marks={0: (0, 0)})
    consume_snapshot(
        {**CONF, "allow.auto.create.topics": "true"},
        h.admin,
        "orders",
        SnapshotRequest(start="earliest"),
        consumer_factory=h.factory,
        clock=h.clock,
    )
    assert h.consumer.conf["allow.auto.create.topics"] == "false"


def test_a_batch_is_consumed_per_call_not_one_message_per_call() -> None:
    h = Harness(marks={0: (0, 1200)}, script=msgs(0, 0, 1200))

    result = h.run(start="earliest", count=1200, timeout=60)

    assert len(result) == 1200
    assert h.consumer.batch_sizes == [499, 499, 199]  # each turn: one polled message plus the drain
    assert [m.offset for m in result] == list(range(1200))


def test_the_cap_holds_across_batches() -> None:
    h = Harness(marks={0: (0, 5000)}, script=msgs(0, 0, 5000))

    result = h.run(start="earliest", count=620, timeout=60)

    assert [m.offset for m in result] == list(range(620))
    assert h.consumer.batch_sizes == [499, 119]


def test_latest_reads_whole_ranges_in_batches_and_trims() -> None:
    h = Harness(marks={0: (0, 700)}, script=msgs(0, 0, 700))

    result = h.run(start="latest", count=600, timeout=60)

    assert [m.offset for m in result] == list(range(100, 700))
    assert h.consumer.batch_sizes == [499, 499]


def test_eof_and_messages_inside_one_batch_are_handled_in_order() -> None:
    h = Harness(marks={0: (0, 10), 1: (0, 1)}, script=[*msgs(0, 0, 2), eof(0, 2), *msgs(1, 0, 1)])

    result = h.run(start="earliest", count=100, timeout=60)

    assert [(m.partition, m.offset) for m in result] == [(0, 0), (1, 0), (0, 1)]  # by timestamp
    assert len(h.consumer.poll_timeouts) == 1


def test_an_error_inside_a_batch_raises_and_closes() -> None:
    err = FakeMessage(error=KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART))
    h = Harness(marks={0: (0, 5)}, script=[*msgs(0, 0, 2), err, *msgs(0, 3, 5)])

    with pytest.raises(NotFound):
        h.run(start="earliest")

    assert h.consumer.closed


def test_the_deadline_still_ends_a_partial_batch() -> None:
    h = Harness(marks={0: (0, 50)}, script=msgs(0, 0, 3))

    result = h.run(start="earliest", count=100, timeout=2)

    assert [m.offset for m in result] == [0, 1, 2]
    assert max(h.consumer.poll_timeouts) <= 0.5
    assert h.clock.now == pytest.approx(1002.0)


def test_snapshot_consumer_bounds_the_prefetch_queue() -> None:
    h = Harness(marks={0: (0, 1)}, script=msgs(0, 0, 1))

    h.run(start="earliest", count=5000)

    assert h.consumer.conf["queued.min.messages"] == "5000"
    assert h.consumer.conf["queued.max.messages.kbytes"] == "4096"


def test_a_snapshot_that_fits_in_one_batch_does_not_wait_out_a_slice_after_the_last_eof() -> None:
    # librdkafka's consume() returns only when the batch is full or its timeout expires, never on
    # EOF: a latest/offset snapshot reads fewer messages than the batch size, so it must not
    # block in consume() for the first events.
    h = Harness(marks={0: (0, 100)}, script=[*msgs(0, 0, 100), eof(0, 100)], tick=0.001)

    result = h.run(start="latest", count=100, timeout=10)

    assert len(result) == 100
    assert h.clock.now - 1000.0 < POLL_SLICE_S


def test_the_first_event_is_waited_for_then_the_rest_is_drained_without_waiting() -> None:
    h = Harness(marks={0: (0, 5)}, script=[None, *msgs(0, 0, 5)], tick=0.001)

    result = h.run(start="earliest", count=100, timeout=10)

    assert [m.offset for m in result] == [0, 1, 2, 3, 4]
    assert h.consumer.poll_timeouts == [POLL_SLICE_S, POLL_SLICE_S]  # idle slice, then the first
    assert set(h.consumer.consume_timeouts) == {0}


@pytest.mark.parametrize(
    ("extra", "expected"),
    [
        ({}, IsolationLevel.READ_COMMITTED),  # librdkafka's consumer default
        ({"isolation.level": "read_uncommitted"}, IsolationLevel.READ_UNCOMMITTED),
        ({"isolation.level": "read_committed"}, IsolationLevel.READ_COMMITTED),
    ],
)
def test_the_end_offsets_are_looked_up_at_the_consumers_isolation_level(
    extra: dict[str, str], expected: IsolationLevel
) -> None:
    # The high watermark is past an open transaction; the LSO (what a read_committed consumer
    # can read up to) is not. A bound the consumer can never reach stalls the snapshot.
    h = Harness(marks={0: (0, 5)}, script=msgs(0, 0, 5))

    consume_snapshot(
        {**CONF, **extra},
        h.admin,
        "orders",
        SnapshotRequest(start="latest"),
        consumer_factory=h.factory,
        clock=h.clock,
    )

    assert h.admin.isolation_levels == [None, expected]  # earliest (unaffected), then latest
