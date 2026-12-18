"""Search service: the predicate compiler, truncation and the worker on a fake consumer."""

import threading
from typing import Any

import pytest

from kafka_web.api.schemas.search import SearchRequest
from kafka_web.errors import BrokerError, NotFound, ValidationFailed
from kafka_web.services import search as search_service
from kafka_web.services.search import (
    FIELD_MAX_BYTES,
    SearchProgress,
    SearchWorker,
    build_match,
    compile_predicate,
    match_view,
    truncate_bytes,
)
from tests.fakes import FakeClock, FakeConsumer, FakeMessage, FakeOffsetsAdmin, eof

# --- predicate compiler ------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("kind", "header", "message", "expected"),
    [
        ("key_equals", None, FakeMessage(key=b"c-1"), True),
        ("key_equals", None, FakeMessage(key=b"c-10"), False),
        ("key_equals", None, FakeMessage(key=None), False),
        ("key_contains", None, FakeMessage(key=b"order-c-1-x"), True),
        ("key_contains", None, FakeMessage(key=b"order-C-1-x"), False),  # case-sensitive
        ("key_contains", None, FakeMessage(key=None), False),
        ("value_contains", None, FakeMessage(value=b'{"id": "c-1"}'), True),
        ("value_contains", None, FakeMessage(value=b"\xff\xfec-1\x00"), True),  # raw bytes
        ("value_contains", None, FakeMessage(value=b'{"id": "c-2"}'), False),
        ("value_contains", None, FakeMessage(value=None), False),
        ("header_equals", "trace", FakeMessage(headers=[("a", b"1"), ("trace", b"c-1")]), True),
        ("header_equals", "trace", FakeMessage(headers=[("trace", b"c-10")]), False),  # exact
        ("header_equals", "trace", FakeMessage(headers=[("Trace", b"c-1")]), False),
        ("header_equals", "trace", FakeMessage(headers=[("trace", None)]), False),
        ("header_equals", "trace", FakeMessage(headers=None), False),
    ],
)
def test_predicate_matches_raw_bytes(
    kind: str, header: str | None, message: FakeMessage, expected: bool
) -> None:
    assert compile_predicate(kind, "c-1", header)(message) is expected


def test_str_payloads_are_matched_as_their_utf8_bytes() -> None:
    message: Any = FakeMessage(key="c-1", value="has c-1 inside")  # type: ignore[arg-type]

    assert compile_predicate("key_equals", "c-1")(message)
    assert compile_predicate("value_contains", "c-1")(message)


def test_needle_is_matched_as_utf8_bytes() -> None:
    assert compile_predicate("value_contains", "café")(FakeMessage(value="un café".encode()))


@pytest.mark.parametrize(
    ("kind", "needle", "header", "field"),
    [
        ("value_contains", "", None, "predicate.needle"),
        ("value_contains", "x" * 1025, None, "predicate.needle"),
        ("value_contains", "\ud800", None, "predicate.needle"),
        ("header_equals", "v", None, "predicate.header"),
        ("header_equals", "v", "", "predicate.header"),
        ("regex", "v", None, "predicate.kind"),
    ],
)
def test_predicate_rejects_invalid_input(
    kind: str, needle: str, header: str | None, field: str
) -> None:
    with pytest.raises(ValidationFailed) as failed:
        compile_predicate(kind, needle, header)
    assert failed.value.field == field


def test_needle_of_exactly_1024_characters_is_accepted() -> None:
    compile_predicate("key_contains", "x" * 1024)


# --- truncation --------------------------------------------------------------------------------


def test_truncate_keeps_short_data_and_cuts_long_data() -> None:
    assert truncate_bytes(b"abc", 4) == b"abc"
    assert truncate_bytes(b"abcdef", 4) == b"abcd"


def test_truncate_never_cuts_inside_a_utf8_sequence() -> None:
    raw = "aé€😀".encode()  # 1 + 2 + 3 + 4 bytes
    for limit in range(len(raw)):
        cut = truncate_bytes(raw, limit)
        assert len(cut) <= limit
        cut.decode("utf-8")  # raises on a split sequence


def test_truncate_backs_off_at_most_three_bytes_on_binary_data() -> None:
    raw = b"\x80" * 100  # no UTF-8 boundary anywhere
    assert truncate_bytes(raw, 10) == raw[:10]
    assert truncate_bytes(b"a" * 9 + "😀".encode() + b"z", 11) == b"a" * 9  # 2 bytes back


def test_a_queued_match_holds_only_the_cut_fields() -> None:
    big = b"v" * (1024 * 1024)
    scan = Scan(request(), [FakeMessage(offset=0, key=b"k", value=b"hit" + big)], marks={0: (0, 1)})

    [queued] = [scan.worker.matches.get_nowait()]
    view, truncated = match_view(queued)

    assert len(queued.value() or b"") == FIELD_MAX_BYTES
    assert truncated == {"value": 3 + len(big)}
    assert (queued.partition(), queued.offset()) == (0, 0)
    assert view.value.data is not None and len(view.value.data) == FIELD_MAX_BYTES


def test_build_match_truncates_every_field_and_reports_original_lengths() -> None:
    big = "é" * FIELD_MAX_BYTES  # twice the limit in bytes
    msg = FakeMessage(
        key=b"k",
        value=big.encode(),
        headers=[("small", b"s"), ("large", big.encode())],
    )

    view, truncated = build_match(msg)

    assert truncated == {"value": 2 * FIELD_MAX_BYTES, "headers": {"1": 2 * FIELD_MAX_BYTES}}
    assert view.key.data == "k"
    assert view.value.encoding == "utf-8"
    assert view.value.data is not None and len(view.value.data.encode()) == FIELD_MAX_BYTES
    assert view.headers[0].value.data == "s"
    assert view.headers[1].value.data is not None
    assert len(view.headers[1].value.data.encode()) == FIELD_MAX_BYTES


def test_build_match_reports_nothing_when_nothing_was_cut() -> None:
    view, truncated = build_match(FakeMessage(key=b"k", value=b"v" * FIELD_MAX_BYTES))
    assert truncated is None
    assert view.value.data is not None and len(view.value.data) == FIELD_MAX_BYTES


# --- worker ------------------------------------------------------------------------------------


def request(**fields: Any) -> SearchRequest:
    fields.setdefault("predicate", {"kind": "value_contains", "needle": "hit"})
    return SearchRequest.model_validate(fields)


class Scan:
    """A worker over a `FakeConsumer`, run to completion on the calling thread."""

    def __init__(
        self,
        params: SearchRequest,
        script: list[Any],
        *,
        marks: dict[int, tuple[int, int]],
        times: dict[int, int] | None = None,
        consumer_cls: type[FakeConsumer] = FakeConsumer,
        stop: threading.Event | None = None,
    ):
        self.clock = FakeClock()
        self.admin = FakeOffsetsAdmin(marks)
        self.consumers: list[FakeConsumer] = []
        self.stop = stop or threading.Event()

        def factory(conf: dict[str, Any]) -> FakeConsumer:
            consumer = consumer_cls(
                conf, clock=self.clock, marks=marks, script=script, times=times, tick=0.001
            )
            self.consumers.append(consumer)
            return consumer

        predicate = compile_predicate(
            params.predicate.kind, params.predicate.needle, params.predicate.header
        )
        self.worker = SearchWorker(
            {"bootstrap.servers": "b1:9092"},
            self.admin,  # type: ignore[arg-type]
            "orders",
            params,
            predicate,
            self.stop,
            consumer_factory=factory,
            clock=self.clock,
        )
        self.worker.run()

    @property
    def consumer(self) -> FakeConsumer:
        return self.consumers[0]

    @property
    def found(self) -> list[tuple[int, int]]:
        out = []
        while not self.worker.matches.empty():
            msg = self.worker.matches.get_nowait()
            out.append((msg.partition(), msg.offset()))
        return out


def messages(count: int, *, partition: int = 0, hit: set[int] = frozenset()) -> list[Any]:  # type: ignore[assignment]
    return [
        FakeMessage(partition=partition, offset=i, value=b"hit" if i in hit else b"miss")
        for i in range(count)
    ]


def test_scans_to_the_end_of_the_range_and_reports_the_matches() -> None:
    scan = Scan(request(), messages(5, hit={1, 3}), marks={0: (0, 5)})

    assert scan.worker.error is None
    assert scan.worker.reason == "end_of_range"
    assert (scan.worker.progress.scanned, scan.worker.progress.matched) == (5, 2)
    assert scan.found == [(0, 1), (0, 3)]
    assert scan.consumer.assigned == [(0, 0)]
    assert scan.consumer.closed


def test_the_consumer_is_a_throwaway_group_that_never_commits() -> None:
    scan = Scan(request(), messages(2), marks={0: (0, 2)})

    conf = scan.consumer.conf
    assert conf["group.id"].startswith("kafka-web-")
    assert conf["enable.auto.commit"] == "false"
    assert conf["queued.max.messages.kbytes"] == "32768"
    assert "subscribe" not in scan.consumer.calls and "commit" not in scan.consumer.calls


def test_eof_advances_a_partition_past_offsets_that_are_never_delivered() -> None:
    # offsets 2-4 are transaction markers / compaction gaps: only the EOF event reveals the end
    script = [*messages(2, hit={0}), eof(0, 5)]
    scan = Scan(request(), script, marks={0: (0, 5)})

    assert scan.worker.reason == "end_of_range"
    assert scan.worker.progress.scanned == 2
    assert scan.worker.progress.positions == {0: 5}


def test_an_empty_topic_ends_at_once_without_assigning() -> None:
    scan = Scan(request(), [], marks={0: (0, 0), 1: (3, 3)})

    assert scan.worker.reason == "end_of_range"
    assert scan.consumer.assigned is None
    assert scan.worker.progress.partitions() == []


def test_stops_at_max_scanned_without_overshooting() -> None:
    scan = Scan(request(max_scanned=4), messages(10, hit={0, 9}), marks={0: (0, 100)})

    assert scan.worker.reason == "max_scanned"
    assert scan.worker.progress.scanned == 4
    assert scan.found == [(0, 0)]
    assert max(scan.consumer.batch_sizes) <= 3  # poll() took one; consume() the rest of the cap


def test_stops_at_max_matches() -> None:
    scan = Scan(request(max_matches=2), messages(10, hit=set(range(10))), marks={0: (0, 10)})

    assert scan.worker.reason == "max_matches"
    assert scan.worker.progress.matched == 2
    assert scan.found == [(0, 0), (0, 1)]


def test_stops_at_max_seconds_on_the_injected_clock() -> None:
    scan = Scan(request(max_seconds=2), [], marks={0: (0, 100)})  # idle polls of 0.5 s each

    assert scan.worker.reason == "max_seconds"
    assert scan.worker.progress.elapsed() == pytest.approx(2.0)
    assert scan.consumer.closed


class StoppingConsumer(FakeConsumer):
    """Sets the stop event during its second poll, as a client's Cancel would."""

    stop: threading.Event

    def poll(self, timeout: float | None = None):
        if len(self.poll_timeouts) == 1:
            self.stop.set()
        return super().poll(timeout)


def test_stops_when_told_to() -> None:
    stop = threading.Event()
    StoppingConsumer.stop = stop
    scan = Scan(
        request(), messages(50), marks={0: (0, 100)}, consumer_cls=StoppingConsumer, stop=stop
    )

    assert scan.worker.reason == "cancelled"
    assert scan.worker.error is None
    assert scan.consumer.closed


def test_a_stop_before_setup_finishes_never_assigns() -> None:
    stop = threading.Event()
    stop.set()
    scan = Scan(request(), messages(5), marks={0: (0, 5)}, stop=stop)

    assert scan.worker.reason == "cancelled"
    assert scan.consumer.assigned is None
    assert scan.consumer.closed


def test_end_timestamp_resolves_to_an_exclusive_end_offset_per_partition() -> None:
    # partition 0: first message at/after the end time is offset 6; partition 1 has none (-1)
    script = [*messages(8, partition=0, hit={5, 6, 7}), *messages(10, partition=1, hit={9})]
    scan = Scan(
        request(end_timestamp=5_000),
        script,
        marks={0: (0, 8), 1: (0, 10)},
        times={0: 6},
    )

    assert scan.worker.reason == "end_of_range"
    assert scan.worker.progress.ends == {0: 6, 1: 10}
    assert scan.found == [(0, 5), (1, 9)]  # offsets 6 and 7 of partition 0 are past the range
    assert scan.worker.progress.scanned == 6 + 10
    assert scan.consumer.times_timeouts  # offsets_for_times was asked


def test_end_timestamp_never_extends_past_the_captured_high_watermark() -> None:
    scan = Scan(request(end_timestamp=5_000), messages(3), marks={0: (0, 3)}, times={0: 99})

    assert scan.worker.progress.ends == {0: 3}
    assert scan.worker.reason == "end_of_range"


def test_a_partition_whose_end_is_before_its_start_is_dropped() -> None:
    scan = Scan(
        request(start="timestamp", timestamp=9_000, end_timestamp=10_000),
        messages(3),
        marks={0: (0, 3)},
        times={0: 2},  # start and end both resolve to offset 2
    )

    assert scan.worker.reason == "end_of_range"
    assert scan.consumer.assigned is None


def test_start_timestamp_begins_at_the_resolved_offsets() -> None:
    script = [FakeMessage(offset=i, value=b"hit") for i in range(2, 5)]
    scan = Scan(
        request(start="timestamp", timestamp=1_000), script, marks={0: (0, 5)}, times={0: 2}
    )

    assert scan.consumer.assigned == [(0, 2)]
    assert scan.worker.progress.scanned == 3


def test_start_offset_reads_one_partition_from_that_offset() -> None:
    script = [FakeMessage(partition=1, offset=i, value=b"hit") for i in range(3, 6)]
    scan = Scan(
        request(start="offset", partition=1, offset=3), script, marks={0: (0, 5), 1: (0, 6)}
    )

    assert scan.consumer.assigned == [(1, 3)]
    assert scan.worker.progress.partitions() == [{"partition": 1, "position": 6, "end": 6}]
    assert scan.worker.reason == "end_of_range"


def test_a_missing_topic_is_an_error_not_an_end() -> None:
    scan = Scan(request(), [], marks={0: (0, 5)})  # topic exists...
    assert scan.worker.error is None

    clock = FakeClock()
    worker = SearchWorker(
        {},
        FakeOffsetsAdmin({0: (0, 5)}),  # type: ignore[arg-type]
        "other",
        request(),
        compile_predicate("value_contains", "hit"),
        threading.Event(),
        consumer_factory=lambda conf: FakeConsumer(conf, clock=clock, marks={0: (0, 5)}),
        clock=clock,
    )
    worker.run()

    assert isinstance(worker.error, NotFound)
    assert worker.reason is None


def _worker(factory: Any, clock: FakeClock) -> SearchWorker:
    return SearchWorker(
        {},
        FakeOffsetsAdmin({0: (0, 5)}),  # type: ignore[arg-type]
        "orders",
        request(),
        compile_predicate("value_contains", "hit"),
        threading.Event(),
        consumer_factory=factory,
        clock=clock,
    )


def test_a_consumer_that_cannot_be_created_is_an_error_not_an_end() -> None:
    def refuse(conf: dict[str, Any]) -> Any:
        raise BrokerError("no brokers")

    worker = _worker(refuse, FakeClock())
    worker.run()

    assert isinstance(worker.error, BrokerError)
    assert worker.reason is None


def test_a_stop_during_setup_ends_cancelled_and_never_assigns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = FakeClock()
    consumers: list[FakeConsumer] = []

    def factory(conf: dict[str, Any]) -> FakeConsumer:
        consumers.append(FakeConsumer(conf, clock=clock, marks={0: (0, 5)}))
        return consumers[0]

    worker = _worker(factory, clock)
    plan_start_offsets = search_service.plan_start_offsets

    def stop_then_plan(*args: Any, **kwargs: Any) -> dict[int, int]:
        worker.stop_event.set()  # the stop arrives between two setup calls
        return plan_start_offsets(*args, **kwargs)

    monkeypatch.setattr(search_service, "plan_start_offsets", stop_then_plan)
    worker.run()

    assert worker.reason == "cancelled"
    assert consumers[0].assigned is None
    assert consumers[0].closed


def test_elapsed_is_zero_before_the_scan_starts() -> None:
    assert SearchProgress(FakeClock()).elapsed() == 0.0
