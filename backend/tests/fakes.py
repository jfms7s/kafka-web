"""Recording fakes for confluent-kafka clients, injected through ConnectionRegistry factories."""

import queue
import threading
import time
from concurrent.futures import Future
from types import SimpleNamespace
from typing import Any


class FakeAdmin:
    def __init__(self, conf: dict[str, Any], fakes: "Fakes"):
        self.conf = conf
        self._fakes = fakes
        self.list_topics_timeouts: list[float | None] = []
        self.list_topics_names: list[str | None] = []

    def list_topics(self, topic: str | None = None, timeout: float | None = None):
        self.list_topics_names.append(topic)
        self.list_topics_timeouts.append(timeout)
        return self._fakes.on_list_topics(self)

    def poll(self, timeout: float | None = None) -> int:
        return 0

    def list_offsets(self, specs: dict, **kwargs: Any):
        return offsets_answer(self._fakes.marks, specs)


class FakeProducer:
    def __init__(self, conf: dict[str, Any]):
        self.conf = conf
        self.flush_timeouts: list[float | None] = []

    def flush(self, timeout: float | None = None) -> int:
        self.flush_timeouts.append(timeout)
        return 0


class Fakes:
    """Factories that record every client created; `list_topics` behaviour is swappable."""

    def __init__(self):
        self.admins: list[FakeAdmin] = []
        self.producers: list[FakeProducer] = []
        self._lock = threading.Lock()
        self.on_list_topics = lambda admin: object()
        # partition -> (low, high): what `list_offsets` answers (the live stream's start lookup)
        self.marks: dict[int, tuple[int, int]] = {0: (0, 0)}

    def admin(self, conf: dict[str, Any]) -> FakeAdmin:
        admin = FakeAdmin(conf, self)
        with self._lock:
            self.admins.append(admin)
        return admin

    def producer(self, conf: dict[str, Any]) -> FakeProducer:
        producer = FakeProducer(conf)
        with self._lock:
            self.producers.append(producer)
        return producer


def offsets_answer(marks: dict[int, tuple[int, int]], specs: dict) -> dict:
    """What `AdminClient.list_offsets` returns for `marks`: earliest = low, latest = high."""
    from confluent_kafka.admin import ListOffsetsResultInfo

    out = {}
    for tp, spec in specs.items():
        low, high = marks[tp.partition]
        future: Future = Future()
        offset = low if type(spec).__name__ == "EarliestSpec" else high
        future.set_result(ListOffsetsResultInfo(offset, -1, -1))
        out[tp] = future
    return out


class FakeOffsetsAdmin:
    """Admin double that answers `list_offsets` from canned low/high watermarks.

    Each request advances `clock` by `call_cost` (like a real wait would) and is recorded in
    `requests` as (request_timeout, spec kind, partitions); `error` is raised by every request.
    """

    def __init__(
        self,
        marks: dict[int, tuple[int, int]] | None = None,
        *,
        clock: Any = None,
        call_cost: float = 0.0,
        error: Exception | None = None,
    ):
        self.marks = marks if marks is not None else {0: (0, 0)}
        self.clock = clock
        self.call_cost = call_cost
        self.error = error
        self.requests: list[tuple[float | None, str, list[int]]] = []
        self.isolation_levels: list[Any] = []  # per request; None when not passed

    def list_offsets(self, specs: dict, request_timeout: float | None = None, **kwargs: Any):
        kinds = {type(spec).__name__ for spec in specs.values()}
        self.isolation_levels.append(kwargs.get("isolation_level"))
        self.requests.append(
            (request_timeout, "+".join(sorted(kinds)), [t.partition for t in specs])
        )
        # The earliest and latest requests are sent together, so the pair costs one wait.
        if self.clock is not None and "EarliestSpec" in kinds:
            self.clock.now += self.call_cost
        if self.error is not None:
            raise self.error
        return offsets_answer(self.marks, specs)

    @property
    def timeouts(self) -> list[float | None]:
        """`request_timeout` of every request, one per spec kind (earliest, then latest)."""
        return [timeout for timeout, _, _ in self.requests]


def partition(pid: int, leader: int, replicas: list[int], isrs: list[int], error=None):
    from confluent_kafka.admin import PartitionMetadata

    meta = PartitionMetadata()
    meta.id, meta.leader, meta.replicas, meta.isrs = pid, leader, replicas, isrs
    meta.error = error
    return meta


def topic_meta(name: str, partitions: list | None = None, error=None):
    from confluent_kafka.admin import TopicMetadata

    meta = TopicMetadata()
    meta.topic, meta.error = name, error
    meta.partitions = {p.id: p for p in partitions or []}
    return meta


def config_entry(name: str, value: str | None, *, default: bool = False, sensitive: bool = False):
    from confluent_kafka.admin import ConfigEntry, ConfigSource

    source = ConfigSource.DEFAULT_CONFIG if default else ConfigSource.DYNAMIC_TOPIC_CONFIG
    return ConfigEntry(name, value, source=source, is_default=default, is_sensitive=sensitive)


NEVER = object()  # a `configs` value whose describe_configs future never resolves


class FakeTopicAdmin:
    """Admin double for the topic service: canned cluster metadata and topic configs."""

    def __init__(self, topics: dict | None = None, configs: dict | None = None):
        self.topics = topics or {}
        self.configs = configs or {}
        self.list_topics_calls: list[dict[str, Any]] = []

    def list_topics(self, topic: str | None = None, timeout: float | None = None):
        from confluent_kafka.admin import ClusterMetadata

        self.list_topics_calls.append({"topic": topic, "timeout": timeout})
        meta = ClusterMetadata()
        meta.topics = {n: t for n, t in self.topics.items() if topic is None or n == topic}
        return meta

    def poll(self, timeout: float | None = None) -> int:
        return 0

    def describe_configs(self, resources):
        from concurrent.futures import Future

        out = {}
        for resource in resources:
            future: Future = Future()
            if self.configs.get(resource.name) is not NEVER:
                future.set_result(self.configs.get(resource.name, {}))
            out[resource] = future
        return out


class FakeMessage:
    """A `confluent_kafka.Message` stand-in; `error` makes it a per-message error event."""

    def __init__(
        self,
        *,
        partition: int = 0,
        offset: int = 0,
        timestamp: tuple[int, int] | None = None,
        key: bytes | None = None,
        value: bytes | None = None,
        headers: list[tuple[str, bytes | None]] | None = None,
        error=None,
    ):
        from confluent_kafka import TIMESTAMP_CREATE_TIME

        self._p, self._o, self._k, self._v, self._h = partition, offset, key, value, headers
        self._ts = (
            timestamp if timestamp is not None else (TIMESTAMP_CREATE_TIME, 1_700_000_000_000)
        )
        self._error = error

    def partition(self) -> int:
        return self._p

    def offset(self) -> int:
        return self._o

    def timestamp(self) -> tuple[int, int]:
        return self._ts

    def key(self) -> bytes | None:
        return self._k

    def value(self) -> bytes | None:
        return self._v

    def headers(self) -> list[tuple[str, bytes | None]] | None:
        return self._h

    def error(self):
        return self._error


def eof(partition: int, offset: int = 0) -> FakeMessage:
    from confluent_kafka import KafkaError

    return FakeMessage(
        partition=partition, offset=offset, error=KafkaError(KafkaError._PARTITION_EOF)
    )


class FakeClock:
    """A monotonic clock that only moves when told to (the fake consumer's polls move it)."""

    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class FakeConsumer:
    """Consumer double: scripted `poll` results, canned metadata (`marks` fixes its partitions).

    `script` items are returned one per `poll`: a message (or error event), `None` for an idle
    poll, or an exception instance, which is raised. An exhausted script keeps idling. Every poll
    advances `clock` by `tick` (messages) or by the poll timeout (idle), like a real wait would.
    """

    def __init__(
        self,
        conf: dict[str, Any],
        *,
        clock: FakeClock,
        topic: str = "orders",
        marks: dict[int, tuple[int, int]] | None = None,
        script: list[Any] | None = None,
        times: dict[int, int] | None = None,
        tick: float = 0.01,
        topic_error=None,
        time_errors: dict[int, Any] | None = None,
        call_cost: float = 0.0,
    ):
        self.conf = conf
        self.clock = clock
        self.topic = topic
        self.marks = marks if marks is not None else {0: (0, 0)}
        self.script = list(script or [])
        self.times = times or {}
        self.tick = tick
        self.assigned: list[tuple[int, int]] | None = None
        self.poll_timeouts: list[float] = []
        self.consume_timeouts: list[float] = []
        self.batch_sizes: list[int] = []
        self.metadata_timeouts: list[float | None] = []
        self.closed = False
        self.calls: list[str] = []
        self.topic_error = topic_error
        self.time_errors = time_errors or {}
        self.call_cost = call_cost  # clock time each metadata/times call "takes"
        self.times_timeouts: list[float | None] = []

    def list_topics(self, topic: str | None = None, timeout: float | None = None):
        from confluent_kafka.admin import ClusterMetadata

        self.metadata_timeouts.append(timeout)
        self.clock.now += self.call_cost
        meta = ClusterMetadata()
        if topic == self.topic:
            parts = [partition(p, 1, [1], [1]) for p in sorted(self.marks)]
            meta.topics = {topic: topic_meta(topic, parts, error=self.topic_error)}
        else:
            meta.topics = {}
        return meta

    def get_watermark_offsets(self, *args: Any, **kwargs: Any):
        raise AssertionError("watermarks come from one batched admin list_offsets request")

    def offsets_for_times(self, tps, timeout: float | None = None):
        from types import SimpleNamespace

        self.times_timeouts.append(timeout)
        self.clock.now += self.call_cost
        return [
            SimpleNamespace(
                topic=tp.topic,
                partition=tp.partition,
                offset=self.times.get(tp.partition, -1),
                error=self.time_errors.get(tp.partition),
            )
            for tp in tps
        ]

    def assign(self, tps) -> None:
        self.calls.append("assign")
        self.assigned = [(tp.partition, tp.offset) for tp in tps]

    def poll(self, timeout: float | None = None):
        self.calls.append("poll")
        assert timeout is not None
        self.poll_timeouts.append(timeout)
        item = self.script.pop(0) if self.script else None
        if isinstance(item, BaseException):
            raise item
        self.clock.now += timeout if item is None else self.tick
        return item

    def _take_messages(self, num_messages: int) -> tuple[list[Any], bool]:
        """Pop scripted messages up to `num_messages` or the first idle marker. An exception item
        raises when first, else ends the batch (second value True) and stays queued."""
        batch: list[Any] = []
        while len(batch) < num_messages and self.script and self.script[0] is not None:
            if isinstance(self.script[0], BaseException):
                if batch:
                    return batch, True
                raise self.script.pop(0)
            batch.append(self.script.pop(0))
        return batch, False

    def consume(self, num_messages: int = 1, timeout: float = -1):
        """A batch of up to `num_messages` scripted items, like librdkafka's `consume`.

        Like librdkafka, it returns early only when the batch is full: a short batch (the script
        idles, `None` or exhausted) costs the whole `timeout`, EOF events included. An exception
        item is raised only when it is first in the batch; otherwise the messages before it are
        returned at once and it is raised by the next call. `timeout=0` never waits.
        """
        self.calls.append("consume")
        self.consume_timeouts.append(timeout)
        self.batch_sizes.append(num_messages)
        batch, cut_short_by_error = self._take_messages(num_messages)
        waited = 0.0 if len(batch) >= num_messages or cut_short_by_error else max(timeout, 0.0)
        if not batch and self.script and timeout > 0:  # an idle marker: one wait with no event
            self.script.pop(0)
        self.clock.now += max(self.tick * len(batch), waited)
        return batch

    def subscribe(self, *args: Any, **kwargs: Any) -> None:
        raise AssertionError("a browsing consumer must never subscribe")

    def commit(self, *args: Any, **kwargs: Any) -> None:
        raise AssertionError("a browsing consumer must never commit")

    def close(self) -> None:
        self.calls.append("close")
        self.closed = True


class ErrorEvent:
    """A client-level error (broker connection, authentication): librdkafka hands these to the
    `error_cb` while serving `poll()`, never as a polled message."""

    def __init__(self, err: Any):
        self.err = err


class LiveFakeConsumer(FakeConsumer):
    """FakeConsumer for a consumer thread: `poll` really waits, so an idle loop does not spin.

    `feed(...)` hands items to the next polls: messages, per-message error events, exceptions to
    raise, or `ErrorEvent`s, which are passed to the configured `error_cb` (the poll returns None).
    Like librdkafka, errors are only ever delivered from inside `poll`: `queue_error` (or the
    `setup_errors` option, queued by the first metadata call) holds one until the next poll, and
    a poll before `assign` serves those and returns None (no partition, so no message).
    `assigned_event` / `closed_event` let a test wait for the worker instead of sleeping.
    """

    def __init__(
        self,
        conf: dict[str, Any],
        *,
        hanging_metadata_calls: int = 0,
        failing_metadata_calls: int = 0,
        setup_errors: list[Any] | None = None,
        unassigned_poll_message: Any = None,
        **kwargs: Any,
    ):
        super().__init__(conf, clock=FakeClock(), **kwargs)
        self._pending_errors: list[Any] = []
        self._setup_errors = list(setup_errors or [])  # queued by the first metadata call
        # Returned once by a poll before `assign`: librdkafka can hand back a consumer-level
        # error message (no partition) even when nothing is assigned.
        self._unassigned_poll_message = unassigned_poll_message
        # A paused broker: these many metadata calls block for their whole timeout, then time out.
        self.hanging_metadata_calls = hanging_metadata_calls
        # An unreachable one: these many metadata calls fail at once.
        self.failing_metadata_calls = failing_metadata_calls
        self.metadata_call_times: list[float] = []
        self._inbox: queue.Queue[Any] = queue.Queue()
        # Messages `poll` has handed out. A real consumer only fetches what its application
        # leaves room for, so a test can tell "stopped polling" from "kept reading" by this.
        self.polled = 0
        self.assigned_event = threading.Event()
        self.closed_event = threading.Event()

    def queue_error(self, err: Any) -> None:
        """Queue a client error for the next `poll` to hand to `error_cb`, as librdkafka does."""
        self._pending_errors.append(err)

    def feed(self, *items: Any) -> None:
        for item in items:
            self._inbox.put(item)

    def list_topics(self, topic: str | None = None, timeout: float | None = None):
        from confluent_kafka import KafkaError, KafkaException

        self.metadata_call_times.append(time.monotonic())
        for err in self._setup_errors:
            self.queue_error(err)
        self._setup_errors = []
        if self.hanging_metadata_calls > 0:
            self.hanging_metadata_calls -= 1
            self.metadata_timeouts.append(timeout)
            threading.Event().wait(timeout)
            raise KafkaException(KafkaError(KafkaError._TIMED_OUT))
        if self.failing_metadata_calls > 0:
            self.failing_metadata_calls -= 1
            self.metadata_timeouts.append(timeout)
            raise KafkaException(KafkaError(KafkaError._TRANSPORT))
        return super().list_topics(topic, timeout)

    def assign(self, tps) -> None:
        super().assign(tps)
        self.assigned_event.set()

    def pause(self, tps) -> None:
        raise AssertionError(
            "the live stream applies backpressure by not polling, never by pause()"
        )

    def poll(self, timeout: float | None = None):
        self.calls.append("poll")
        assert timeout is not None
        self.poll_timeouts.append(timeout)
        while self._pending_errors:
            self.conf["error_cb"](self._pending_errors.pop(0))
        if self.assigned is None:  # nothing assigned: no message can arrive yet
            msg, self._unassigned_poll_message = self._unassigned_poll_message, None
            return msg
        try:
            item = self._inbox.get(timeout=timeout)
        except queue.Empty:
            return None
        if isinstance(item, BaseException):
            raise item
        if isinstance(item, ErrorEvent):
            self.conf["error_cb"](item.err)
            return None
        self.polled += 1
        return item

    def close(self) -> None:
        super().close()
        self.closed_event.set()


class LiveConsumers:
    """A consumer factory recording every `LiveFakeConsumer` it creates."""

    def __init__(self, **consumer_kwargs: Any):
        self.created: list[LiveFakeConsumer] = []
        self.consumer_kwargs = consumer_kwargs
        self.error: Exception | None = None  # raised by the factory instead of creating one
        self.marks = consumer_kwargs.get("marks")
        self.admin = FakeOffsetsAdmin(self.marks)  # answers the watermark lookup

    def __call__(self, conf: dict[str, Any]) -> LiveFakeConsumer:
        if self.error is not None:
            raise self.error
        consumer = LiveFakeConsumer(conf, **self.consumer_kwargs)
        self.created.append(consumer)
        return consumer

    def wait_for_consumer(self, timeout: float = 2.0) -> LiveFakeConsumer:
        deadline = time.monotonic() + timeout
        while not self.created:
            assert time.monotonic() < deadline, "no consumer was created"
            time.sleep(0.01)
        return self.created[-1]


class DeliveringProducer:
    """Producer double for publishing: `produce` queues, `poll`/`flush` deliver in order.

    Scripts, all keyed by the 0-based index of the *accepted* `produce` call: `fail` makes the
    delivery report an error, `silent` never reports (undelivered); `buffer_errors` makes the
    first N `produce` attempts raise `BufferError`; `produce_errors` makes the Nth *attempt*
    raise the given exception. With `deliver_on_flush=False`, `flush` reports nothing and returns
    the queue length (a broker that never answers); `late` is delivered by the first `poll` after
    the first `flush` (a report served by another thread's poll).
    """

    def __init__(
        self,
        *,
        fail: dict[int, Any] | None = None,
        silent: set[int] | None = None,
        buffer_errors: int = 0,
        produce_errors: dict[int, Exception] | None = None,
        late: set[int] | None = None,
        deliver_on_flush: bool = True,
    ):
        self.fail = fail or {}
        self.silent = silent or set()
        self.late = late or set()
        self.buffer_errors = buffer_errors
        self.produce_errors = produce_errors or {}
        self.deliver_on_flush = deliver_on_flush
        self.attempts = 0
        self.produced: list[dict[str, Any]] = []
        self.poll_timeouts: list[float | None] = []
        self.flush_timeouts: list[float | None] = []
        self._queue: list[tuple[int, dict[str, Any]]] = []
        self._offsets: dict[int, int] = {}
        self._flushed = False

    def produce(self, topic: str, **kwargs: Any) -> None:
        attempt = self.attempts
        self.attempts += 1
        if attempt in self.produce_errors:
            raise self.produce_errors[attempt]
        if self.buffer_errors > 0:
            self.buffer_errors -= 1
            raise BufferError("Local: Queue full")
        record = {"topic": topic, **kwargs}
        self._queue.append((len(self.produced), record))
        self.produced.append(record)

    def _report(self, index: int, record: dict[str, Any]) -> None:
        callback = record["on_delivery"]
        if index in self.fail:
            callback(self.fail[index], FakeMessage(partition=-1, offset=-1))
            return
        partition = record.get("partition", index % 2)
        offset = self._offsets.get(partition, 100)
        self._offsets[partition] = offset + 1
        callback(None, FakeMessage(partition=partition, offset=offset))

    def _deliver(self, *, include_late: bool) -> None:
        kept = []
        for index, record in self._queue:
            if index in self.silent or (index in self.late and not include_late):
                kept.append((index, record))
            else:
                self._report(index, record)
        self._queue = kept

    def poll(self, timeout: float | None = None) -> int:
        self.poll_timeouts.append(timeout)
        self._deliver(include_late=self._flushed)
        return 0

    def flush(self, timeout: float | None = None) -> int:
        self.flush_timeouts.append(timeout)
        self._flushed = True
        if self.deliver_on_flush:
            self._deliver(include_late=False)
        return len([1 for index, _ in self._queue if index not in self.late])


class _RecordingFuture(Future):
    """A future that appends the timeout of every `result` call to `seen`."""

    def __init__(self, seen: list[float | None]):
        super().__init__()
        self._seen = seen

    def result(self, timeout: float | None = None):
        self._seen.append(timeout)
        return super().result(timeout)


def _done(
    result: Any = None,
    error: BaseException | None = None,
    *,
    seen: list[float | None] | None = None,
):
    future: Future = Future() if seen is None else _RecordingFuture(seen)
    if error is not None:
        future.set_exception(error)
    else:
        future.set_result(result)
    return future


def kafka_exc(code: int, text: str = "broker said no"):
    from confluent_kafka import KafkaError, KafkaException

    return KafkaException(KafkaError(code, text))


def member(member_id: str, client_id: str, host: str, assigned: list[tuple[str, int]] | None):
    from confluent_kafka import TopicPartition
    from confluent_kafka.admin import MemberAssignment, MemberDescription

    tps = None if assigned is None else [TopicPartition(t, p) for t, p in assigned]
    return MemberDescription(member_id, client_id, host, MemberAssignment(tps))


def group_description(
    group_id: str,
    state: str = "EMPTY",
    *,
    members: list | None = None,
    type: str = "CLASSIC",
):
    from confluent_kafka import ConsumerGroupState, ConsumerGroupType
    from confluent_kafka.admin import ConsumerGroupDescription

    return ConsumerGroupDescription(
        group_id,
        False,
        members or [],
        "range",
        ConsumerGroupState[state],
        None,  # type: ignore[arg-type]
        type=ConsumerGroupType[type],
    )


def group_listing(group_id: str, state: str | None = "EMPTY", type: str | None = "CLASSIC"):
    from confluent_kafka import ConsumerGroupState, ConsumerGroupType
    from confluent_kafka.admin import ConsumerGroupListing

    return ConsumerGroupListing(
        group_id,
        False,
        None if state is None else ConsumerGroupState[state],
        None if type is None else ConsumerGroupType[type],
    )


class FakeGroupAdmin:
    """Admin double for the group service: canned groups, offsets and metadata; records writes.

    `descriptions` maps group → ConsumerGroupDescription (or an exception to fail with);
    `committed` maps group → {(topic, partition): offset}; `latest` / `earliest` / `by_time` map
    (topic, partition) → offset. `by_time` answers whatever timestamp is asked; `spec_calls`
    records each lookup as (topic, partition, spec kind, timestamp or None) so tests can check it.
    A group missing from `descriptions` describes as DEAD, like a classic broker answers.
    """

    def __init__(
        self,
        *,
        listings: list | None = None,
        list_errors: list | None = None,
        descriptions: dict | None = None,
        committed: dict | None = None,
        topics: dict[str, int] | None = None,
        latest: dict[tuple[str, int], int] | None = None,
        earliest: dict[tuple[str, int], int] | None = None,
        by_time: dict[tuple[str, int], int] | None = None,
    ):
        self.listings = listings or []
        self.list_errors = list_errors or []
        self.descriptions = descriptions or {}
        self.committed = committed or {}
        self.topics = topics or {}
        self.latest = latest or {}
        self.earliest = earliest or {}
        self.by_time = by_time or {}
        self.alter_error: BaseException | None = None  # whole-call failure
        self.alter_partition_error: Any = None  # a KafkaError set on every altered partition
        self.delete_error: BaseException | None = None
        # Failures handed out one per call before the canned behaviour takes over.
        self.describe_failures: list[BaseException] = []
        self.list_offset_failures: list[BaseException] = []
        self.alter_failures: list[BaseException] = []
        self.describe_calls = 0
        self.list_offsets_errors: dict[tuple[str, int], BaseException] = {}
        self.list_offsets_calls = 0
        # Per-group failure of the committed-offsets request (the lag overview's fan-out).
        self.committed_errors: dict[str, BaseException] = {}
        # With a delay, committed-offsets futures stay pending that long (a timer thread completes
        # them), so `max_in_flight` can show how many were outstanding at once.
        self.offsets_delay: float | None = None
        self.in_flight = 0
        self.max_in_flight = 0
        self._lock = threading.Lock()
        self.alter_calls: list[tuple[str, list[tuple[str, int, int]]]] = []
        self.delete_calls: list[list[str]] = []
        self.spec_calls: list[tuple[str, int, str, int | None]] = []
        self.kwargs_seen: list[dict[str, Any]] = []
        self.list_topics_calls: list[dict[str, Any]] = []
        self.result_timeouts: list[float | None] = []  # every `future.result(timeout=...)`

    def _future(self, result: Any = None, error: BaseException | None = None):
        return _done(result, error, seen=self.result_timeouts)

    def poll(self, timeout: float | None = None) -> int:
        return 0

    def list_topics(self, topic: str | None = None, timeout: float | None = None):
        from confluent_kafka.admin import ClusterMetadata

        self.list_topics_calls.append({"topic": topic, "timeout": timeout})
        meta = ClusterMetadata()
        meta.topics = {
            name: topic_meta(name, [partition(i, 1, [1], [1]) for i in range(count)])
            for name, count in self.topics.items()
            if topic is None or name == topic
        }
        return meta

    def list_consumer_groups(self, **kwargs: Any):
        from confluent_kafka.admin import ListConsumerGroupsResult

        self.kwargs_seen.append(kwargs)
        return self._future(ListConsumerGroupsResult(self.listings, self.list_errors))

    def describe_consumer_groups(self, group_ids: list[str], **kwargs: Any):
        self.kwargs_seen.append(kwargs)
        self.describe_calls += 1
        if self.describe_failures:
            return {g: self._future(error=self.describe_failures.pop(0)) for g in group_ids}
        out = {}
        for group in group_ids:
            found = self.descriptions.get(group)
            if isinstance(found, BaseException):
                out[group] = self._future(error=found)
            else:
                out[group] = self._future(found or group_description(group, "DEAD"))
        return out

    def list_consumer_group_offsets(self, requests: list, **kwargs: Any):
        from confluent_kafka import ConsumerGroupTopicPartitions, TopicPartition

        self.kwargs_seen.append(kwargs)
        if self.list_offset_failures:
            failure = self.list_offset_failures.pop(0)
            return {r.group_id: self._future(error=failure) for r in requests}
        out = {}
        for request in requests:
            committed = self.committed.get(request.group_id, {})
            tps = [TopicPartition(t, p, o) for (t, p), o in sorted(committed.items())]
            failure = self.committed_errors.get(request.group_id)
            result = ConsumerGroupTopicPartitions(request.group_id, tps)
            if self.offsets_delay is None:
                out[request.group_id] = self._future(result, failure)
            else:
                out[request.group_id] = self._delayed(result, failure)
        return out

    def _delayed(self, result: Any, error: BaseException | None) -> Future:
        future: Future = Future()
        with self._lock:
            self.in_flight += 1
            self.max_in_flight = max(self.max_in_flight, self.in_flight)

        def complete() -> None:
            with self._lock:
                self.in_flight -= 1
            if error is not None:
                future.set_exception(error)
            else:
                future.set_result(result)

        timer = threading.Timer(self.offsets_delay or 0.0, complete)
        timer.daemon = True
        timer.start()
        return future

    def alter_consumer_group_offsets(self, requests: list, **kwargs: Any):
        self.kwargs_seen.append(kwargs)
        out = {}
        for request in requests:
            self.alter_calls.append(
                (
                    request.group_id,
                    [(tp.topic, tp.partition, tp.offset) for tp in request.topic_partitions],
                )
            )
            if self.alter_failures:
                out[request.group_id] = self._future(error=self.alter_failures.pop(0))
                continue
            if self.alter_error is not None:
                out[request.group_id] = self._future(error=self.alter_error)
                continue
            tps = [
                SimpleNamespace(
                    topic=tp.topic,
                    partition=tp.partition,
                    offset=tp.offset,
                    error=self.alter_partition_error,
                )
                for tp in request.topic_partitions
            ]
            if self.alter_partition_error is None:
                for tp in tps:
                    self.committed.setdefault(request.group_id, {})[(tp.topic, tp.partition)] = (
                        tp.offset
                    )
                self.descriptions.setdefault(request.group_id, group_description(request.group_id))
            out[request.group_id] = self._future(
                SimpleNamespace(group_id=request.group_id, topic_partitions=tps)
            )
        return out

    def delete_consumer_groups(self, group_ids: list[str], **kwargs: Any):
        self.kwargs_seen.append(kwargs)
        self.delete_calls.append(list(group_ids))
        if self.delete_error is not None:
            return {g: self._future(error=self.delete_error) for g in group_ids}
        return {g: self._future(None) for g in group_ids}

    def list_offsets(self, specs: dict, **kwargs: Any):
        from confluent_kafka.admin import ListOffsetsResultInfo

        self.kwargs_seen.append(kwargs)
        self.list_offsets_calls += 1
        out = {}
        for tp, spec in specs.items():
            key = (tp.topic, tp.partition)
            kind = type(spec).__name__
            self.spec_calls.append((tp.topic, tp.partition, kind, getattr(spec, "timestamp", None)))
            if key in self.list_offsets_errors:
                out[tp] = self._future(error=self.list_offsets_errors[key])
                continue
            table = {
                "LatestSpec": self.latest,
                "EarliestSpec": self.earliest,
                "TimestampSpec": self.by_time,
            }[kind]
            out[tp] = self._future(ListOffsetsResultInfo(table.get(key, -1), -1, -1))
        return out
