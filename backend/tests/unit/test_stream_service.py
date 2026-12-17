import threading
import time
from collections.abc import Callable
from typing import Any

import pytest
from confluent_kafka import OFFSET_END, IsolationLevel, KafkaError, KafkaException
from pydantic import ValidationError

from kafka_web.api.schemas import StreamRequest
from kafka_web.errors import BrokerError, NotFound, ValidationFailed
from kafka_web.kafka import timeouts
from kafka_web.kafka.consumer import validate_start
from kafka_web.services import stream as stream_service
from kafka_web.services.stream import BoundedDropQueue, StreamWorker
from tests.fakes import (
    ErrorEvent,
    FakeMessage,
    FakeOffsetsAdmin,
    LiveConsumers,
    LiveFakeConsumer,
    eof,
)

CONF = {"bootstrap.servers": "b1:9092"}
POLL_S = 0.1


def view(offset: int) -> FakeMessage:
    return FakeMessage(offset=offset, value=f"v{offset}".encode())


# --- StreamRequest -----------------------------------------------------------------------------


def test_params_default_to_latest() -> None:
    assert StreamRequest() == StreamRequest(start="latest")


@pytest.mark.parametrize("bad", [{"start": "earliest"}, {"start": "middle"}, {"timestamp": -1}])
def test_params_reject_unknown_start_and_negative_timestamp(bad: dict) -> None:
    with pytest.raises(ValidationError):
        StreamRequest.model_validate(bad)


@pytest.mark.parametrize(
    ("params", "field"),
    [
        (StreamRequest(start="offset", offset=3), "partition"),
        (StreamRequest(start="offset", partition=0), "offset"),
        (StreamRequest(start="timestamp"), "timestamp"),
    ],
)
def test_params_cross_field_rules_match_snapshot(params: StreamRequest, field: str) -> None:
    with pytest.raises(ValidationFailed) as caught:
        validate_start(params)
    assert caught.value.field == field


# --- BoundedDropQueue -------------------------------------------------------------------------


def test_queue_drops_oldest_when_full_and_counts_drops() -> None:
    queue = BoundedDropQueue(maxsize=3)
    for i in range(5):
        queue.put(view(i))

    items, dropped = queue.drain()

    assert [m.offset() for m in items] == [2, 3, 4]
    assert dropped == 2


def test_queue_drop_counter_resets_per_drain() -> None:
    queue = BoundedDropQueue(maxsize=1)
    queue.put(view(0))
    queue.put(view(1))
    assert queue.drain()[1] == 1

    assert queue.drain() == ([], 0)
    last = view(2)
    queue.put(last)
    assert queue.drain() == ([last], 0)


def test_queue_drain_takes_at_most_max_items_in_order() -> None:
    queue = BoundedDropQueue(maxsize=10)
    for i in range(5):
        queue.put(view(i))

    first, _ = queue.drain(max_items=2)
    rest, _ = queue.drain(max_items=100)

    assert [m.offset() for m in first] == [0, 1]
    assert [m.offset() for m in rest] == [2, 3, 4]


def test_queue_default_capacity_is_1000() -> None:
    queue = BoundedDropQueue()
    message = view(0)
    for _ in range(1001):
        queue.put(message)

    items, dropped = queue.drain(max_items=5000)
    assert (len(items), dropped) == (1000, 1)


def test_queue_drops_oldest_when_the_byte_bound_is_hit_first() -> None:
    queue: BoundedDropQueue[FakeMessage] = BoundedDropQueue(maxsize=100, max_bytes=10)
    for i in range(5):
        queue.put(FakeMessage(offset=i, key=b"k", value=b"1234"))  # 5 bytes each: two fit

    items, dropped = queue.drain()

    assert [m.offset() for m in items] == [3, 4]
    assert dropped == 3


def test_queue_byte_bound_frees_room_when_drained() -> None:
    queue: BoundedDropQueue[FakeMessage] = BoundedDropQueue(max_bytes=10)
    queue.put(FakeMessage(offset=0, value=b"x" * 6))
    assert queue.drain()[0]
    queue.put(FakeMessage(offset=1, value=b"x" * 6))

    items, dropped = queue.drain()

    assert ([m.offset() for m in items], dropped) == ([1], 0)


def test_queue_keeps_a_single_oversized_message_alone() -> None:
    queue: BoundedDropQueue[FakeMessage] = BoundedDropQueue(max_bytes=10)
    queue.put(FakeMessage(offset=0, value=b"x"))
    queue.put(FakeMessage(offset=1, value=b"x" * 50))

    items, dropped = queue.drain()

    assert [m.offset() for m in items] == [1]
    assert dropped == 1


def test_message_size_counts_key_value_and_headers() -> None:
    msg = FakeMessage(key=b"kk", value=b"vvv", headers=[("h1", b"xxxx"), ("h2", None)])
    assert stream_service.message_size(msg) == 2 + 3 + (2 + 4) + (2 + 0)
    assert stream_service.message_size(FakeMessage()) == 0


def test_queue_is_thread_safe_under_concurrent_puts_and_drains() -> None:
    queue = BoundedDropQueue(maxsize=1000)
    message = view(0)
    producers_done = threading.Event()
    kept = dropped = 0

    def produce() -> None:
        for _ in range(5000):
            queue.put(message)

    def consume() -> None:
        nonlocal kept, dropped
        while not producers_done.is_set():
            items, lost = queue.drain(100)
            kept, dropped = kept + len(items), dropped + lost

    producers = [threading.Thread(target=produce) for _ in range(2)]
    drainer = threading.Thread(target=consume)
    drainer.start()
    for thread in producers:
        thread.start()
    for thread in producers:
        thread.join()
    producers_done.set()
    drainer.join()
    items, lost = queue.drain(max_items=10_000)

    assert kept + len(items) + dropped + lost == 10_000


def test_try_put_refuses_instead_of_dropping_at_either_bound() -> None:
    queue = BoundedDropQueue(maxsize=3, max_bytes=100, size_of=lambda item: item)
    assert queue.try_put(10) and queue.try_put(10) and queue.try_put(10)
    assert not queue.try_put(1)  # the count bound

    items, dropped = queue.drain(max_items=3)
    assert items == [10, 10, 10] and dropped == 0

    assert queue.try_put(60)
    assert not queue.try_put(50)  # the byte bound: 110 of 100
    assert queue.try_put(40)
    items, dropped = queue.drain()
    assert items == [60, 40] and dropped == 0


def test_try_put_takes_a_single_item_over_the_byte_bound_into_an_empty_queue() -> None:
    queue = BoundedDropQueue(maxsize=3, max_bytes=100, size_of=lambda item: item)

    assert queue.try_put(500)
    assert not queue.try_put(1)
    assert queue.drain() == ([500], 0)


# --- StreamWorker -----------------------------------------------------------------------------


def start_worker(
    consumers: LiveConsumers,
    params: StreamRequest | None = None,
    topic: str = "orders",
    conf: dict[str, str] | None = None,
    queue: BoundedDropQueue | None = None,
) -> tuple[StreamWorker, BoundedDropQueue, threading.Event]:
    queue, stop = queue or BoundedDropQueue(), threading.Event()
    worker = StreamWorker(
        conf or CONF,
        consumers.admin,
        topic,
        params or StreamRequest(),
        queue,
        stop,
        consumer_factory=consumers,
        poll_interval=POLL_S,
    )
    worker.start()
    return worker, queue, stop


def started(consumers: LiveConsumers) -> LiveFakeConsumer:
    consumer = consumers.wait_for_consumer()
    assert consumer.assigned_event.wait(2), "the worker never assigned partitions"
    return consumer


def wait_for(queue: BoundedDropQueue, count: int, timeout: float = 2.0) -> list[Any]:
    collected: list[Any] = []
    deadline = time.monotonic() + timeout
    while len(collected) < count and time.monotonic() < deadline:
        collected += queue.drain()[0]
        time.sleep(0.01)
    return collected


def stopped(worker: StreamWorker, stop: threading.Event) -> None:
    stop.set()
    worker.join(timeout=2)
    assert not worker.is_alive()


def test_worker_is_a_daemon_thread() -> None:
    worker = StreamWorker(
        CONF, FakeOffsetsAdmin(), "orders", StreamRequest(), BoundedDropQueue(), threading.Event()
    )
    assert worker.daemon


def test_latest_assigns_offset_end_on_every_partition() -> None:
    consumers = LiveConsumers(marks={0: (0, 5), 1: (2, 9), 2: (0, 0)})
    worker, _, stop = start_worker(consumers)

    consumer = started(consumers)
    stopped(worker, stop)

    assert consumer.assigned == [(0, OFFSET_END), (1, OFFSET_END), (2, OFFSET_END)]
    assert worker.error is None


def test_latest_with_partition_assigns_only_that_partition() -> None:
    consumers = LiveConsumers(marks={0: (0, 5), 1: (2, 9)})
    worker, _, stop = start_worker(consumers, StreamRequest(partition=1))

    consumer = started(consumers)
    stopped(worker, stop)

    assert consumer.assigned == [(1, OFFSET_END)]


def test_offset_start_is_clamped_to_the_watermarks() -> None:
    for offset, expected in [(20, 20), (3, 10), (100, 50)]:
        consumers = LiveConsumers(marks={0: (0, 0), 2: (10, 50)})
        worker, _, stop = start_worker(
            consumers, StreamRequest(start="offset", offset=offset, partition=2)
        )
        consumer = started(consumers)
        stopped(worker, stop)

        assert consumer.assigned == [(2, expected)], offset


@pytest.mark.parametrize(
    ("extra", "expected"),
    [
        ({}, IsolationLevel.READ_COMMITTED),
        ({"isolation.level": "read_uncommitted"}, IsolationLevel.READ_UNCOMMITTED),
    ],
)
def test_the_high_watermark_is_looked_up_at_the_consumers_isolation_level(
    extra: dict[str, str], expected: IsolationLevel
) -> None:
    consumers = LiveConsumers(marks={0: (0, 10)})
    worker, _, stop = start_worker(
        consumers, StreamRequest(start="offset", offset=0, partition=0), conf={**CONF, **extra}
    )

    started(consumers)
    stopped(worker, stop)

    assert consumers.admin.isolation_levels == [None, expected]  # earliest, then latest


def test_timestamp_start_waits_at_the_end_of_partitions_without_newer_messages() -> None:
    consumers = LiveConsumers(marks={0: (0, 10), 1: (0, 7)}, times={0: 4, 1: -1})
    worker, _, stop = start_worker(consumers, StreamRequest(start="timestamp", timestamp=1234))

    consumer = started(consumers)
    stopped(worker, stop)

    # Partition 1 has nothing at/after the timestamp yet: it follows from its high watermark.
    assert consumer.assigned == [(0, 4), (1, 7)]


def test_consumer_has_no_group_footprint_and_no_eof_events() -> None:
    consumers = LiveConsumers()
    worker, _, stop = start_worker(consumers)

    consumer = started(consumers)
    stopped(worker, stop)

    assert consumer.conf["bootstrap.servers"] == "b1:9092"
    assert consumer.conf["group.id"].startswith("kafka-web-")
    assert consumer.conf["enable.auto.commit"] == "false"
    assert consumer.conf["enable.partition.eof"] == "false"
    assert all(t is not None for t in consumer.metadata_timeouts)


def test_polled_messages_are_queued_raw_without_decoding() -> None:
    """Decoding happens when the bridge drains: messages dropped on overflow are never decoded."""
    consumers = LiveConsumers()
    worker, queue, stop = start_worker(consumers)
    consumer = started(consumers)
    first, second = FakeMessage(offset=7, value=b'{"a": 1}'), FakeMessage(offset=8)

    consumer.feed(first, eof(0), second)
    messages = wait_for(queue, 2)
    stopped(worker, stop)

    assert messages[0] is first
    assert messages[1] is second
    assert worker.error is None


def test_polls_use_the_poll_interval() -> None:
    consumers = LiveConsumers()
    worker, _, stop = start_worker(consumers)
    consumer = started(consumers)
    assert wait_until(lambda: len(consumer.poll_timeouts) >= 4)  # the pre-assign poll, then 3
    stopped(worker, stop)

    assert consumer.poll_timeouts
    # One poll(0) before assign serves the errors queued during setup; the rest use the interval.
    assert consumer.poll_timeouts[0] == 0
    assert set(consumer.poll_timeouts[1:]) == {POLL_S}
    assert consumer.calls.index("poll") < consumer.calls.index("assign")


def test_stop_event_ends_the_loop_within_one_poll_interval_and_closes_consumer() -> None:
    consumers = LiveConsumers()
    worker, _, stop = start_worker(consumers)
    consumer = started(consumers)

    polls_before = len(consumer.poll_timeouts)
    stop.set()
    worker.join(timeout=10)

    assert not worker.is_alive()
    # At most the poll that was already in flight, plus one begun before the flag was seen: the
    # loop checks the flag before every poll, so it ends within one poll interval.
    assert len(consumer.poll_timeouts) - polls_before <= 1
    assert consumer.closed
    assert consumer.calls[-1] == "close"
    assert worker.error is None


def test_stop_set_before_start_never_assigns() -> None:
    consumers = LiveConsumers()
    queue, stop = BoundedDropQueue(), threading.Event()
    stop.set()
    worker = StreamWorker(
        CONF,
        consumers.admin,
        "orders",
        StreamRequest(),
        queue,
        stop,
        consumer_factory=consumers,
    )

    worker.start()
    worker.join(timeout=2)

    assert not worker.is_alive()
    [consumer] = consumers.created
    assert consumer.assigned is None
    assert consumer.closed


def test_poll_exception_is_mapped_and_closes_the_consumer() -> None:
    consumers = LiveConsumers()
    worker, _, _ = start_worker(consumers)
    consumer = started(consumers)

    consumer.feed(KafkaException(KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART)))
    worker.join(timeout=2)

    assert not worker.is_alive()
    assert isinstance(worker.error, NotFound)
    assert worker.error.code == "topic_not_found"
    assert consumer.closed


def test_unexpected_exception_becomes_a_broker_error() -> None:
    consumers = LiveConsumers()
    worker, _, _ = start_worker(consumers)
    consumer = started(consumers)

    consumer.feed(RuntimeError("boom"))
    worker.join(timeout=2)

    assert isinstance(worker.error, BrokerError)
    assert consumer.closed


def test_error_event_ends_the_stream_with_the_mapped_error() -> None:
    consumers = LiveConsumers()
    worker, _, _ = start_worker(consumers)
    consumer = started(consumers)

    consumer.feed(FakeMessage(error=KafkaError(KafkaError.TOPIC_AUTHORIZATION_FAILED)))
    worker.join(timeout=2)

    assert worker.error is not None
    assert worker.error.code == "authorization_failed"
    assert consumer.closed


def test_consumer_reports_client_errors_through_an_error_cb() -> None:
    consumers = LiveConsumers()
    worker, _, stop = start_worker(consumers)
    consumer = started(consumers)
    stopped(worker, stop)

    assert callable(consumer.conf["error_cb"])


def test_transport_blip_does_not_end_the_stream() -> None:
    consumers = LiveConsumers()
    worker, queue, stop = start_worker(consumers)
    consumer = started(consumers)

    consumer.feed(ErrorEvent(KafkaError(KafkaError._TRANSPORT)), FakeMessage(offset=3))
    messages = wait_for(queue, 1)

    assert worker.is_alive()
    stopped(worker, stop)
    assert [m.offset() for m in messages] == [3]
    assert worker.error is None


@pytest.mark.parametrize(
    ("err", "status", "code"),
    [
        (KafkaError(KafkaError.SASL_AUTHENTICATION_FAILED), 401, "authentication_failed"),
        (KafkaError(KafkaError._AUTHENTICATION), 401, "authentication_failed"),
        (KafkaError(KafkaError.TOPIC_AUTHORIZATION_FAILED), 403, "authorization_failed"),
        (KafkaError(KafkaError.CLUSTER_AUTHORIZATION_FAILED), 403, "authorization_failed"),
        (KafkaError(KafkaError._FATAL, fatal=True), 502, "broker_error"),
    ],
    ids=["sasl", "authentication", "topic-acl", "cluster-acl", "fatal"],
)
def test_fatal_client_errors_end_the_stream(err: KafkaError, status: int, code: str) -> None:
    consumers = LiveConsumers()
    worker, _, _ = start_worker(consumers)
    consumer = started(consumers)

    consumer.feed(ErrorEvent(err))
    worker.join(timeout=2)

    assert not worker.is_alive()
    assert worker.error is not None
    assert (worker.error.status, worker.error.code) == (status, code)
    assert consumer.closed


def test_all_brokers_down_ends_the_stream_when_the_brokers_stay_unreachable() -> None:
    consumers = LiveConsumers()
    worker, _, _ = start_worker(consumers)
    consumer = started(consumers)

    setup_probes = len(consumer.metadata_timeouts)
    consumer.failing_metadata_calls = 1000  # the outage is real: the probe cannot get metadata
    consumer.feed(ErrorEvent(KafkaError(KafkaError._ALL_BROKERS_DOWN)))
    worker.join(timeout=2)

    assert consumer.metadata_timeouts[setup_probes:] == [stream_service.PROBE_TIMEOUT_S]

    assert not worker.is_alive()
    assert worker.error is not None
    assert (worker.error.status, worker.error.code) == (502, "broker_unreachable")
    assert consumer.closed


def test_transient_all_brokers_down_does_not_end_the_stream() -> None:
    """librdkafka reports ALL_BROKERS_DOWN while it is still working through a bootstrap
    server's addresses (e.g. `localhost` = ::1 refused, then 127.0.0.1 connecting over TLS), and
    the brokers are fine a moment later: a probe that succeeds keeps the stream live."""
    consumers = LiveConsumers()
    worker, queue, stop = start_worker(consumers)
    consumer = started(consumers)

    setup_probes = len(consumer.metadata_timeouts)
    consumer.feed(ErrorEvent(KafkaError(KafkaError._ALL_BROKERS_DOWN)), FakeMessage(offset=7))
    messages = wait_for(queue, 1)

    assert consumer.metadata_timeouts[setup_probes:] == [stream_service.PROBE_TIMEOUT_S]

    assert worker.is_alive()
    stopped(worker, stop)
    assert [m.offset() for m in messages] == [7]
    assert worker.error is None


def test_client_error_reported_during_setup_does_not_end_a_stream_whose_setup_succeeded() -> None:
    """A fatal-looking error_cb report during the setup calls is stale once setup went through."""

    # Queued during the setup calls, served only by a poll, as librdkafka does.
    consumers = LiveConsumers(setup_errors=[KafkaError(KafkaError.SASL_AUTHENTICATION_FAILED)])
    worker, queue, stop = start_worker(consumers)
    consumer = started(consumers)
    consumer.feed(FakeMessage(offset=5))
    messages = wait_for(queue, 1)

    assert worker.is_alive()
    stopped(worker, stop)
    assert [m.offset() for m in messages] == [5]
    assert worker.error is None


def test_a_consumer_error_returned_by_the_pre_assign_poll_ends_the_stream() -> None:
    """The poll that serves stale setup errors does not swallow a consumer-level error message."""
    error = FakeMessage(error=KafkaError(KafkaError.GROUP_AUTHORIZATION_FAILED))
    consumers = LiveConsumers(unassigned_poll_message=error)
    worker, _, _ = start_worker(consumers)
    worker.join(timeout=2)

    assert not worker.is_alive()
    assert worker.error is not None
    assert worker.error.code == "authorization_failed"
    assert consumers.created[0].assigned is None
    assert consumers.created[0].closed


def test_confirming_a_client_error_after_a_stop_does_not_probe() -> None:
    consumer = LiveFakeConsumer(CONF)
    stop = threading.Event()
    worker = StreamWorker(
        CONF, FakeOffsetsAdmin(), "orders", StreamRequest(), BoundedDropQueue(), stop
    )
    worker._client_error = KafkaError(KafkaError._ALL_BROKERS_DOWN)
    stop.set()

    worker._confirm_client_error(consumer)

    assert consumer.metadata_timeouts == []
    assert worker.error is None


def test_unknown_topic_fails_setup_without_assigning() -> None:
    consumers = LiveConsumers()
    worker, _, _ = start_worker(consumers, topic="missing")
    worker.join(timeout=2)

    [consumer] = consumers.created
    assert worker.error is not None
    assert worker.error.code == "topic_not_found"
    assert consumer.assigned is None
    assert consumer.closed


def test_unknown_partition_fails_setup() -> None:
    consumers = LiveConsumers(marks={0: (0, 1)})
    worker, _, _ = start_worker(consumers, StreamRequest(partition=4))
    worker.join(timeout=2)

    assert isinstance(worker.error, ValidationFailed)
    assert worker.error.field == "partition"


def test_consumer_creation_failure_is_reported() -> None:
    consumers = LiveConsumers()
    consumers.error = KafkaException(KafkaError(KafkaError._INVALID_ARG, "bad config"))
    worker, _, _ = start_worker(consumers)
    worker.join(timeout=2)

    assert not worker.is_alive()
    assert isinstance(worker.error, BrokerError)


# --- setup honours stop -----------------------------------------------------------------------


def wait_for_metadata_call(consumers: LiveConsumers) -> LiveFakeConsumer:
    consumer = consumers.wait_for_consumer()
    deadline = time.monotonic() + 2
    while not consumer.metadata_call_times:
        assert time.monotonic() < deadline, "setup never asked for metadata"
        time.sleep(0.01)
    return consumer


def test_stop_during_a_hanging_setup_ends_the_worker_within_about_a_second() -> None:
    consumers = LiveConsumers(hanging_metadata_calls=1000)  # a paused broker
    worker, _, stop = start_worker(consumers)
    consumer = wait_for_metadata_call(consumers)

    stop.set()
    worker.join(timeout=10)  # a hang guard: the slice in flight is 1 s

    assert not worker.is_alive()
    # The slice in flight is waited out, then the stop is seen: no second attempt starts (the
    # 10 s setup budget would allow many).
    assert len(consumer.metadata_call_times) == 1
    assert consumer.closed
    assert consumer.assigned is None
    assert worker.error is None  # stopping is not a failure
    assert all(
        t is not None and t <= stream_service.SETUP_SLICE_S for t in consumer.metadata_timeouts
    )


def test_setup_retries_timed_out_slices_within_its_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(stream_service, "SETUP_SLICE_S", 0.1)
    consumers = LiveConsumers(hanging_metadata_calls=3)
    worker, _, stop = start_worker(consumers)

    consumer = started(consumers)
    stopped(worker, stop)

    assert len(consumer.metadata_timeouts) == 4
    assert all(t == pytest.approx(0.1) for t in consumer.metadata_timeouts)
    assert consumer.assigned == [(0, OFFSET_END)]


def test_setup_gives_up_when_its_budget_is_spent(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(stream_service, "SETUP_SLICE_S", 0.1)
    monkeypatch.setattr(timeouts, "CONSUMER_SETUP_BUDGET_S", 0.35)
    consumers = LiveConsumers(hanging_metadata_calls=1000)
    worker, _, _ = start_worker(consumers)

    worker.join(timeout=2)

    assert not worker.is_alive()
    assert worker.error is not None
    assert worker.error.code == "kafka_timeout"
    assert consumers.created[0].closed


def test_instantly_failing_setup_calls_do_not_spin(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(stream_service, "SETUP_SLICE_S", 0.1)
    monkeypatch.setattr(timeouts, "CONSUMER_SETUP_BUDGET_S", 0.35)
    consumers = LiveConsumers(failing_metadata_calls=1000)  # brokers refuse connections
    worker, _, _ = start_worker(consumers)

    worker.join(timeout=2)

    consumer = consumers.created[0]
    assert len(consumer.metadata_call_times) <= 5  # about one attempt per slice
    assert worker.error is not None
    assert worker.error.code == "broker_unreachable"


def test_setup_errors_that_retrying_cannot_fix_are_not_retried() -> None:
    consumers = LiveConsumers()
    worker, _, _ = start_worker(consumers, topic="missing")
    worker.join(timeout=2)

    assert worker.error is not None
    assert worker.error.code == "topic_not_found"
    assert len(consumers.created[0].metadata_call_times) == 1


def test_stream_consumer_never_auto_creates_topics_whatever_the_client_config() -> None:
    consumers = LiveConsumers()
    stop = threading.Event()
    stop.set()
    conf = {**CONF, "allow.auto.create.topics": "true"}
    worker = StreamWorker(
        conf,
        consumers.admin,
        "orders",
        StreamRequest(),
        BoundedDropQueue(),
        stop,
        consumer_factory=consumers,
    )

    worker.start()
    worker.join(timeout=2)

    [consumer] = consumers.created
    assert consumer.conf["allow.auto.create.topics"] == "false"


# --- Backpressure -------------------------------------------------------------------------------


class SizeTrackingQueue(BoundedDropQueue):
    """Remembers the most items and bytes it ever held."""

    def __init__(self, **kwargs: Any):
        super().__init__(**kwargs)
        self.peak = 0
        self.peak_bytes = 0

    def _note(self) -> None:
        self.peak = max(self.peak, len(self._items))
        self.peak_bytes = max(self.peak_bytes, self._bytes)

    def put(self, item: Any) -> None:
        super().put(item)
        self._note()

    def try_put(self, item: Any) -> bool:
        queued = super().try_put(item)
        self._note()
        return queued


def drain_slowly(
    queue: BoundedDropQueue, count: int, timeout: float = 10.0
) -> tuple[list[Any], int]:
    """A browser slower than the producer: 100 messages per 5 ms, until `count` arrived."""
    received: list[Any] = []
    dropped = 0
    deadline = time.monotonic() + timeout
    while len(received) < count and time.monotonic() < deadline:
        items, lost = queue.drain(100)
        received += items
        dropped += lost
        time.sleep(0.005)
    return received, dropped


def wait_until(condition: Callable[[], bool], timeout: float = 2.0) -> bool:
    deadline = time.monotonic() + timeout
    while not condition() and time.monotonic() < deadline:
        time.sleep(0.01)
    return condition()


@pytest.mark.parametrize(
    "params",
    [StreamRequest(start="timestamp", timestamp=0), StreamRequest(start="offset", offset=0)],
)
def test_a_replay_delivers_every_message_in_order_and_never_exceeds_the_bound(
    params: StreamRequest,
) -> None:
    consumers = LiveConsumers(marks={0: (0, 5000)}, times={0: 0})
    queue = SizeTrackingQueue()
    worker, _, stop = start_worker(consumers, params, queue=queue)
    consumer = started(consumers)
    consumer.feed(*[view(i) for i in range(5000)])

    received, dropped = drain_slowly(queue, 5000)
    stopped(worker, stop)

    assert [m.offset() for m in received] == list(range(5000))
    assert dropped == 0
    assert queue.peak == stream_service.QUEUE_SIZE  # reached, and never more
    assert worker.error is None


def start_full_replay(queue: BoundedDropQueue):
    """Start a replay of 100 messages into `queue`; returns (worker, stop, consumer)."""
    consumers = LiveConsumers(marks={0: (0, 100)}, times={0: 0})
    worker, _, stop = start_worker(
        consumers, StreamRequest(start="timestamp", timestamp=0), queue=queue
    )
    consumer = started(consumers)
    consumer.feed(*[view(i) for i in range(100)])
    return worker, stop, consumer


def test_a_replay_with_a_full_queue_stops_polling_and_holds_one_message() -> None:
    queue = BoundedDropQueue(maxsize=10)
    worker, stop, consumer = start_full_replay(queue)

    assert wait_until(lambda: consumer.polled == 11)  # a full queue, and the one held
    time.sleep(0.2)
    assert consumer.polled == 11  # nothing more is read while the browser does not drain

    received, dropped = drain_slowly(queue, 100)
    stopped(worker, stop)

    assert [m.offset() for m in received] == list(range(100))
    assert dropped == 0


def test_a_replay_holds_a_message_that_would_pass_the_byte_bound() -> None:
    consumers = LiveConsumers(marks={0: (0, 100)}, times={0: 0})
    queue = SizeTrackingQueue(maxsize=1000, max_bytes=500)
    worker, _, stop = start_worker(
        consumers, StreamRequest(start="timestamp", timestamp=0), queue=queue
    )
    consumer = started(consumers)
    consumer.feed(*[FakeMessage(offset=i, value=b"x" * 100) for i in range(40)])

    assert wait_until(lambda: consumer.polled == 6)  # 5 x ~100 bytes fit, the 6th is held
    time.sleep(0.2)
    assert consumer.polled == 6
    received, dropped = drain_slowly(queue, 40)
    stopped(worker, stop)

    assert [m.offset() for m in received] == list(range(40))
    assert dropped == 0
    assert queue.peak_bytes <= 500


def test_a_latest_tail_keeps_polling_and_drops_the_oldest() -> None:
    consumers = LiveConsumers()
    queue = BoundedDropQueue(maxsize=50)
    worker, _, stop = start_worker(consumers, queue=queue)
    consumer = started(consumers)
    consumer.feed(*[view(i) for i in range(500)])

    assert wait_until(lambda: consumer.polled == 500)
    items, dropped = queue.drain(1000)
    stopped(worker, stop)

    assert dropped == 450
    assert [m.offset() for m in items] == list(range(450, 500))


def test_a_stop_while_a_message_is_held_ends_promptly_and_closes_the_consumer() -> None:
    queue = BoundedDropQueue(maxsize=10)
    worker, stop, consumer = start_full_replay(queue)
    assert wait_until(lambda: consumer.polled == 11)

    polls_before = len(consumer.poll_timeouts)
    stop.set()
    worker.join(timeout=10)

    # Ended by the stop, not by the browser catching up: the queue is still full and the held
    # message was never polled past, and no further poll began.
    assert not worker.is_alive()
    assert len(consumer.poll_timeouts) == polls_before
    assert consumer.polled == 11
    assert consumer.closed
    assert worker.error is None


def test_an_error_queued_while_a_message_is_held_ends_the_stream_once_polling_resumes() -> None:
    queue = BoundedDropQueue(maxsize=10)
    worker, _, consumer = start_full_replay(queue)
    assert wait_until(lambda: consumer.polled == 11)

    consumer.queue_error(KafkaError(KafkaError.SASL_AUTHENTICATION_FAILED))  # served by a poll
    time.sleep(0.2)
    assert worker.is_alive()  # not polling, so not seen yet
    queue.drain(100)  # the browser catches up: the held message goes in, polling resumes
    worker.join(timeout=2)

    assert not worker.is_alive()
    assert worker.error is not None
    assert worker.error.code == "authentication_failed"
    assert consumer.closed
