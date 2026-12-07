"""Live streaming (spec §4): a consumer thread feeding a bounded queue.

A `latest` tail drops the oldest messages under pressure; a replay (`offset`, `timestamp`) pauses
the consumer instead, so it delivers every message at the rate the browser takes them.

The worker owns a throwaway-group consumer (same footprint rules as snapshot reads: `assign()`
only, never subscribe or commit) and polls until its stop event is set, queueing raw messages.
The WebSocket bridge (`api/stream.py`) drains, decodes and serialises them in a worker thread;
it never touches the consumer, so no librdkafka call or bulk decoding runs on the event loop.
"""

import contextlib
import logging
import threading
import time
from collections import deque
from collections.abc import Callable
from typing import Any, Literal

from confluent_kafka import (
    OFFSET_END,
    Consumer,
    KafkaError,
    KafkaException,
    Message,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient
from pydantic import BaseModel, Field

from kafka_web.errors import AppError
from kafka_web.kafka.client_config import consumer_config, consumer_isolation_level
from kafka_web.kafka.consumer import (
    SETUP_BUDGET_S,
    Budget,
    fetch_watermarks,
    lookup_timestamp_offsets,
    partition_ids,
)
from kafka_web.kafka.errors import map_kafka_exception, mapped_kafka_call
from kafka_web.services.offsets import INT32_MAX, INT64_MAX, plan_start_offsets

QUEUE_SIZE = 1000
# The queue also holds at most this many payload bytes (keys, values, headers). The count bound
# alone allowed ~1.4 GB of raw messages on a topic of large records; 64 MiB keeps a stream's raw
# backlog small next to the ~4 GB a workstation may have free, and still holds 1000 messages
# of up to ~64 KiB, so ordinary topics never hit it.
QUEUE_MAX_BYTES = 64 * 1024 * 1024
POLL_INTERVAL_S = 0.5
# While a replay is paused, polling keeps serving callbacks and the stop event but also notices
# the drainer catching up, so it must not wait a whole POLL_INTERVAL_S per check.
PAUSED_POLL_S = 0.05
# A replay pauses when the queue reaches its bounds and resumes below half of both. Messages
# librdkafka had already fetched can still come out of `poll()` while paused: they are kept (not
# evicting) up to this multiple of the bounds, and only beyond that does the oldest get dropped.
PAUSED_OVERSHOOT = 2
# Setup calls (metadata, watermarks, offsets-for-times) share SETUP_BUDGET_S, but each attempt
# waits at most SETUP_SLICE_S and timed-out attempts are retried: between slices the stop event
# is checked, so a client leaving during a slow setup is honoured within about a second.
SETUP_SLICE_S = 1.0
PROBE_TIMEOUT_S = 2.0  # how long an _ALL_BROKERS_DOWN report is double-checked with a metadata call
# How long a stop can take to be honoured once the worker is in its loop: a poll in flight, then
# a probe that cannot be interrupted (the poll that reported the error has already returned).
# The WebSocket bridge derives its join timeout from this.
WORST_CASE_STOP_S = POLL_INTERVAL_S + PROBE_TIMEOUT_S
_RETRYABLE_SETUP_CODES = {"kafka_timeout", "broker_unreachable"}
# Client-level errors (broker connections, authentication) never come out of `poll()`: librdkafka
# hands them to the `error_cb`, which it calls while serving `poll()` on the worker thread. These
# end the stream; anything else (e.g. one `_TRANSPORT` disconnect, which librdkafka retries by
# itself) is only logged. A dead cluster thus surfaces as an error frame instead of a stream
# that silently stays "live".
#
# `_ALL_BROKERS_DOWN` is the exception: librdkafka also raises it while it is still working through
# a bootstrap server's addresses (`localhost` resolving to ::1, refused, before 127.0.0.1 connects
# over TLS), so it is only believed when a metadata probe fails as well.
_FATAL_CLIENT_ERRORS = {
    KafkaError._ALL_BROKERS_DOWN,
    KafkaError.SASL_AUTHENTICATION_FAILED,
    KafkaError._AUTHENTICATION,
    KafkaError.TOPIC_AUTHORIZATION_FAILED,
    KafkaError.GROUP_AUTHORIZATION_FAILED,
    KafkaError.CLUSTER_AUTHORIZATION_FAILED,
}

logger = logging.getLogger(__name__)


class StreamParams(BaseModel):
    start: Literal["latest", "offset", "timestamp"] = "latest"  # latest = new messages only
    # start == "offset": required, and so is `partition`
    offset: int | None = Field(None, le=INT64_MAX)
    # start == "timestamp": required (epoch ms)
    timestamp: int | None = Field(None, ge=0, le=INT64_MAX)
    partition: int | None = Field(None, le=INT32_MAX)


class _Stopped(Exception):
    """The stop event was set during setup: not a failure."""


class _SlicedBudget(Budget):
    """The setup budget, handed out in slices of at most SETUP_SLICE_S; stops when told to."""

    def __init__(self, stop: threading.Event):
        super().__init__(SETUP_BUDGET_S, time.monotonic)
        self._stop = stop

    def call_timeout(self) -> float:
        if self._stop.is_set():
            raise _Stopped
        return min(SETUP_SLICE_S, super().call_timeout())


def message_size(msg: Message) -> int:
    """The payload bytes a queued message holds: key, value and headers."""
    size = len(msg.key() or b"") + len(msg.value() or b"")
    for name, value in msg.headers() or []:
        size += len(name) + len(value or b"")
    return size


class BoundedDropQueue[T]:
    """Thread-safe FIFO bounded by item count (`maxsize`) and by size (`max_bytes`, summing
    `size_of` over the items); when either bound would be exceeded, `put` drops the oldest.
    A single item over `max_bytes` is still kept, alone: the newest item is never dropped.

    The worker queues raw consumer messages: decoding is left to whoever drains, so the messages
    dropped on overflow (most of a `latest` tail's backlog under pressure) are never decoded.
    """

    def __init__(
        self,
        maxsize: int = QUEUE_SIZE,
        max_bytes: int = QUEUE_MAX_BYTES,
        size_of: Callable[[T], int] = message_size,
    ):
        self._items: deque[tuple[T, int]] = deque()
        self._maxsize = maxsize
        self._max_bytes = max_bytes
        self._size_of = size_of
        self._bytes = 0
        self._dropped = 0
        self._lock = threading.Lock()

    def put(self, item: T, overshoot: int = 1) -> None:
        """Queue `item`, dropping the oldest while a bound times `overshoot` would be exceeded."""
        size = self._size_of(item)
        with self._lock:
            while self._items and (
                len(self._items) >= self._maxsize * overshoot
                or self._bytes + size > self._max_bytes * overshoot
            ):
                self._bytes -= self._items.popleft()[1]
                self._dropped += 1
            self._items.append((item, size))
            self._bytes += size

    def at_bound(self) -> bool:
        """Whether the queue holds as many items or bytes as it is bounded to."""
        with self._lock:
            return len(self._items) >= self._maxsize or self._bytes >= self._max_bytes

    def below_half(self) -> bool:
        """Whether both the item count and the bytes are under half of their bounds."""
        with self._lock:
            return len(self._items) * 2 < self._maxsize and self._bytes * 2 < self._max_bytes

    def drain(self, max_items: int = 100) -> tuple[list[T], int]:
        """Up to `max_items` oldest items, and how many were dropped since the last drain."""
        with self._lock:
            count = min(max_items, len(self._items))
            taken = [self._items.popleft() for _ in range(count)]
            self._bytes -= sum(size for _, size in taken)
            items = [item for item, _ in taken]
            dropped, self._dropped = self._dropped, 0
        return items, dropped


class StreamWorker(threading.Thread):
    """Polls one topic until `stop` is set; `error` holds the mapped failure if it died."""

    def __init__(
        self,
        client_config: dict[str, str],
        admin: AdminClient,
        topic: str,
        params: StreamParams,
        queue: BoundedDropQueue[Message],
        stop: threading.Event,
        consumer_factory: Callable[[dict[str, Any]], Consumer] = Consumer,
        poll_interval: float = POLL_INTERVAL_S,
    ):
        super().__init__(name=f"kafka-web-stream-{topic}", daemon=True)
        self._client_config = client_config
        self._admin = admin
        self._topic = topic
        self._params = params
        self.queue = queue
        self.stop_event = stop
        self._consumer_factory = consumer_factory
        self._poll_interval = poll_interval
        self.error: AppError | None = None
        self._client_error: KafkaError | None = None  # first fatal error_cb report
        self._assignment: list[TopicPartition] = []
        self._paused = False

    def run(self) -> None:
        try:
            consumer = mapped_kafka_call(lambda: self._consumer_factory(self._config()))
        except AppError as exc:
            self.error = exc
            return
        try:
            if self._assign(consumer):
                self._poll(consumer)
        except _Stopped:
            pass
        except Exception as exc:
            self.error = map_kafka_exception(exc)
        finally:
            with contextlib.suppress(Exception):  # a failing close must not mask the outcome
                consumer.close()

    def _config(self) -> dict[str, Any]:
        # No EOF events: a live stream sits at the end of the log most of the time.
        return consumer_config(
            self._client_config, partition_eof=False, error_cb=self._on_client_error
        )

    def _on_client_error(self, err: KafkaError) -> None:
        if err.fatal() or err.code() in _FATAL_CLIENT_ERRORS:
            if self._client_error is None:
                self._client_error = err
        else:
            logger.info("Live stream on %r: client error %s", self._topic, err.name())

    def _assign(self, consumer: Consumer) -> bool:
        """Assign the start positions; False (or `_Stopped`) when stopped during setup."""
        budget = _SlicedBudget(self.stop_event)
        params, topic = self._params, self._topic
        isolation = consumer_isolation_level(self._config())
        partitions = self._retrying(
            lambda b: partition_ids(consumer, topic, params.partition, b), budget
        )
        if params.start == "latest":
            starts = dict.fromkeys(partitions, OFFSET_END)
        else:
            marks = self._retrying(
                lambda b: fetch_watermarks(self._admin, topic, partitions, b, isolation), budget
            )
            lookup = None
            if params.start == "timestamp":
                timestamp = params.timestamp
                assert timestamp is not None  # validate_start
                lookup = self._retrying(
                    lambda b: lookup_timestamp_offsets(consumer, topic, partitions, timestamp, b),
                    budget,
                )
            plan = plan_start_offsets(
                params.start, marks, 0, offset=params.offset, timestamp_offsets=lookup
            )
            # The plan omits partitions with nothing to read yet; a live stream still follows
            # them, from the high watermark captured above (not OFFSET_END: that could skip
            # messages produced since).
            starts = {p: plan.get(p, high) for p, (_, high) in marks.items()}
        if self.stop_event.is_set():
            return False
        tps = [TopicPartition(topic, p, offset) for p, offset in starts.items()]
        # librdkafka only calls `error_cb` while serving `poll`, never inside the setup calls
        # above, so an error from a hiccup during setup is still queued. Serve it now and drop
        # it: setup reached the brokers, so it is stale (a real failure reports again during
        # the real polls). Nothing is assigned yet, so this poll cannot return a message, but
        # librdkafka can return a consumer-level error message (for example a group
        # authorization failure) that it may not repeat: that one ends the stream, as in
        # `_poll`. Errors queued during or after `assign()` are not covered: they surface on
        # the first real poll and go through `_confirm_client_error` like any other.
        msg = mapped_kafka_call(lambda: consumer.poll(0))
        err = msg.error() if msg is not None else None
        if err is not None and err.code() != KafkaError._PARTITION_EOF:
            raise map_kafka_exception(err)
        self._client_error = None
        mapped_kafka_call(lambda: consumer.assign(tps))
        self._assignment = tps
        return True

    def _retrying[T](self, call: Callable[[Budget], T], budget: _SlicedBudget) -> T:
        """Run one setup step, retrying timeouts / unreachable brokers until the budget is spent.

        Raises `_Stopped` as soon as a stop is noticed (between slices, at most about a slice).
        """
        while True:
            began = time.monotonic()
            try:
                return call(budget)
            except AppError as exc:
                if exc.code not in _RETRYABLE_SETUP_CODES:
                    raise
                failure = exc
            # Sit out the rest of the slice, so an instantly failing call does not spin; a stop
            # ends the wait at once.
            if self.stop_event.wait(max(0.0, SETUP_SLICE_S - (time.monotonic() - began))):
                raise _Stopped
            if budget.remaining() <= 0:
                raise failure  # the last real cause, not just "out of time"

    def _confirm_client_error(self, consumer: Consumer) -> None:
        """Raise the reported client error, unless it was a transient all-brokers-down."""
        error = self._client_error
        assert error is not None
        if self.stop_event.is_set():
            return  # leaving anyway: do not start a probe that cannot be interrupted
        if error.code() == KafkaError._ALL_BROKERS_DOWN:
            try:
                consumer.list_topics(self._topic, timeout=PROBE_TIMEOUT_S)
            except KafkaException:
                pass  # the brokers really are unreachable
            else:
                self._client_error = None
                return
        raise map_kafka_exception(error)

    def _poll(self, consumer: Consumer) -> None:
        replay = self._params.start != "latest"
        while not self.stop_event.is_set():
            wait = min(self._poll_interval, PAUSED_POLL_S) if self._paused else self._poll_interval
            msg = mapped_kafka_call(lambda wait=wait: consumer.poll(wait))
            if self._client_error is not None:  # reported to the error_cb during that poll
                self._confirm_client_error(consumer)
            if msg is not None:
                err = msg.error()  # a per-partition consumer error (unknown topic, ACL, ...)
                if err is None:
                    # A replay never evicts at the bound (it pauses instead); it only does so
                    # at the overshoot cap, for what a paused consumer still hands out.
                    self.queue.put(msg, PAUSED_OVERSHOOT if replay else 1)
                elif err.code() != KafkaError._PARTITION_EOF:
                    raise map_kafka_exception(err)
            if replay:
                self._apply_backpressure(consumer)

    def _apply_backpressure(self, consumer: Consumer) -> None:
        """Pause the fetch while the queue is at its bound; resume once it is below half.

        Only ever called on the worker thread, which owns the consumer.
        """
        if not self._paused and self.queue.at_bound():
            mapped_kafka_call(lambda: consumer.pause(self._assignment))
            self._paused = True
        elif self._paused and self.queue.below_half():
            mapped_kafka_call(lambda: consumer.resume(self._assignment))
            self._paused = False
