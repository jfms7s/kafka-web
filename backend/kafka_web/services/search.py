"""Server-side message search: scan a topic for messages matching one predicate.

A `SearchWorker` thread owns a throwaway-group consumer (`assign()` only: never subscribes, never
commits, so a search leaves no consumer group behind) and reads the requested range in batches
(`kafka/consumer.receive_batch`). The predicate runs on the raw bytes of each message; only the
matches are truncated (when queued) and decoded (`to_message_view`, by whoever drains `matches`).
The range is fixed when the search starts (high watermarks, or the offsets `end_timestamp`
resolves to), so a search always ends: it never follows new messages. Search terms are never logged.
"""

import contextlib
import logging
import queue
import threading
import time
from collections.abc import Callable
from typing import Any

from confluent_kafka import Consumer, Message, TopicPartition
from confluent_kafka.admin import AdminClient

from kafka_web.api.schemas.messages import MessageView
from kafka_web.api.schemas.search import NEEDLE_MAX_CHARS, EndReason, SearchRequest
from kafka_web.errors import AppError, ValidationFailed
from kafka_web.kafka.client_config import consumer_isolation_level, search_consumer_config
from kafka_web.kafka.consumer import (
    fetch_watermarks,
    lookup_timestamp_offsets,
    partition_ids,
    receive_batch,
    track,
)
from kafka_web.kafka.errors import map_kafka_exception, mapped_kafka_call
from kafka_web.services.decode import to_message_view
from kafka_web.services.offsets import is_done, plan_start_offsets
from kafka_web.services.stream import SlicedBudget, Stopped, retry_setup

POLL_SLICE_S = 0.5  # longest single wait: keeps the stop and deadline checks responsive
BATCH_SIZE = 500  # most messages one loop turn takes
FIELD_MAX_BYTES = 64 * 1024  # key, value and each header value are cut to this in match frames
MAX_CONCURRENT_SEARCHES = 2

logger = logging.getLogger(__name__)

Predicate = Callable[[Message], bool]


# --- predicate ---------------------------------------------------------------------------------


def _raw(data: bytes | str | None) -> bytes | None:
    """The bytes of a key/value/header value (confluent-kafka hands back `str` only for odd,
    non-bytes payloads)."""
    if isinstance(data, str):
        return data.encode()
    return data


def _needle_bytes(needle: str) -> bytes:
    """The needle's UTF-8 bytes; `ValidationFailed` when it is empty, over-long or not text."""
    if not needle:
        raise ValidationFailed("predicate.needle: must not be empty", field="predicate.needle")
    if len(needle) > NEEDLE_MAX_CHARS:
        raise ValidationFailed(
            f"predicate.needle: at most {NEEDLE_MAX_CHARS} characters", field="predicate.needle"
        )
    try:
        return needle.encode()
    except UnicodeEncodeError:
        raise ValidationFailed(
            "predicate.needle: not valid text", field="predicate.needle"
        ) from None


def _header_equals(wanted: bytes, header: str | None) -> Predicate:
    if not header:
        raise ValidationFailed(
            "predicate.header: required for header_equals", field="predicate.header"
        )
    return lambda msg: any(
        name == header and _raw(value) == wanted for name, value in msg.headers() or []
    )


_PREDICATES: dict[str, Callable[[bytes, str | None], Predicate]] = {
    "key_equals": lambda wanted, _header: lambda msg: _raw(msg.key()) == wanted,
    "key_contains": lambda wanted, _header: lambda msg: wanted in (_raw(msg.key()) or b""),
    "value_contains": lambda wanted, _header: lambda msg: wanted in (_raw(msg.value()) or b""),
    "header_equals": _header_equals,
}


def compile_predicate(kind: str, needle: str, header: str | None = None) -> Predicate:
    """A function from a message to match / no match, working on raw bytes, case-sensitive.

    `ValidationFailed` (field `predicate.<name>`) for an unknown kind, an empty or over-long
    needle, a missing header name or a needle that has no UTF-8 encoding.
    """
    wanted = _needle_bytes(needle)
    build = _PREDICATES.get(kind)
    if build is None:
        raise ValidationFailed(f"predicate.kind: unknown kind {kind!r}", field="predicate.kind")
    return build(wanted, header)


# --- truncation --------------------------------------------------------------------------------


def truncate_bytes(raw: bytes, limit: int = FIELD_MAX_BYTES) -> bytes:
    """`raw` cut to at most `limit` bytes, never inside a UTF-8 sequence."""
    if len(raw) <= limit:
        return raw
    for back in range(4):  # a UTF-8 sequence is at most 4 bytes: look back no further
        cut = limit - back
        if cut <= 0 or (raw[cut] & 0xC0) != 0x80:  # raw[cut] would start a character
            return raw[:cut]
    return raw[:limit]  # not text (no boundary within reach): cut at the limit


class TruncatedMessage:
    """A message whose key, value and header values are cut to `FIELD_MAX_BYTES`; records the
    original lengths of what it cut in `truncated`. Holds no reference to the original message,
    so a queued match costs at most 64 KiB per field."""

    def __init__(self, msg: Message):
        self._partition = msg.partition()
        self._offset = msg.offset()
        self._timestamp = msg.timestamp()
        self.truncated: dict[str, Any] = {}
        self._key = self._cut(msg.key(), "key")
        self._value = self._cut(msg.value(), "value")
        self._headers: list[tuple[str, bytes | None]] = []
        cut_headers: dict[str, int] = {}
        for index, (name, value) in enumerate(msg.headers() or []):
            raw = _raw(value)
            if raw is not None and len(raw) > FIELD_MAX_BYTES:
                cut_headers[str(index)] = len(raw)
                raw = truncate_bytes(raw)
            self._headers.append((name, raw))
        if cut_headers:
            self.truncated["headers"] = cut_headers

    def _cut(self, data: bytes | str | None, field: str) -> bytes | None:
        raw = _raw(data)
        if raw is not None and len(raw) > FIELD_MAX_BYTES:
            self.truncated[field] = len(raw)
            return truncate_bytes(raw)
        return raw

    def partition(self) -> int | None:
        return self._partition

    def offset(self) -> int | None:
        return self._offset

    def timestamp(self) -> tuple[int, int]:
        return self._timestamp

    def key(self) -> bytes | None:
        return self._key

    def value(self) -> bytes | None:
        return self._value

    def headers(self) -> list[tuple[str, bytes | None]]:
        return self._headers


def truncate_match(msg: Message) -> TruncatedMessage:
    """`msg` with its fields cut to 64 KiB (what the worker queues for a match)."""
    return TruncatedMessage(msg)


def match_view(cut: TruncatedMessage) -> tuple[MessageView, dict[str, Any] | None]:
    """The decoded view of a queued match, and the original byte lengths of the fields that were
    cut (None when nothing was)."""
    return to_message_view(cut), cut.truncated or None


def build_match(msg: Message) -> tuple[MessageView, dict[str, Any] | None]:
    """The decoded view of a matching message with its fields cut to 64 KiB, and the original
    byte lengths of the fields that were cut (None when nothing was)."""
    return match_view(truncate_match(msg))


# --- worker ------------------------------------------------------------------------------------


class SearchProgress:
    """What the worker has done so far, read by the WebSocket bridge every second.

    The worker is the only writer; plain attribute reads and writes are atomic, and the position
    dict never changes its keys, so a reader needs no lock.
    """

    def __init__(self, clock: Callable[[], float]):
        self._clock = clock
        self.scanned = 0
        self.matched = 0
        self.positions: dict[int, int] = {}  # partition -> next offset to read
        self.ends: dict[int, int] = {}  # partition -> exclusive end
        self._started: float | None = None
        self._ended: float | None = None

    def start(self) -> None:
        self._started = self._clock()

    def finish(self) -> None:
        self._ended = self._clock()

    def elapsed(self) -> float:
        if self._started is None:
            return 0.0
        return (self._ended if self._ended is not None else self._clock()) - self._started

    def partitions(self) -> list[dict[str, int]]:
        return [
            {"partition": p, "position": self.positions.get(p, end), "end": end}
            for p, end in sorted(self.ends.items())
        ]


class SearchWorker(threading.Thread):
    """Scans one topic range; afterwards `reason` says why it stopped, or `error` why it died.

    Matches are put on `matches` as they are found, already cut to 64 KiB per field.
    """

    def __init__(
        self,
        client_config: dict[str, str],
        admin: AdminClient,
        topic: str,
        params: SearchRequest,
        predicate: Predicate,
        stop: threading.Event,
        consumer_factory: Callable[[dict[str, Any]], Consumer] = Consumer,
        clock: Callable[[], float] = time.monotonic,
        on_exit: Callable[[], None] | None = None,
    ):
        super().__init__(name=f"kafka-web-search-{topic}", daemon=True)
        self._on_exit = on_exit  # called on this thread as the last thing `run` does
        self._client_config = client_config
        self._admin = admin
        self._topic = topic
        self._params = params
        self._predicate = predicate
        self.stop_event = stop
        self._consumer_factory = consumer_factory
        self.clock = clock
        self.matches: queue.SimpleQueue[TruncatedMessage] = queue.SimpleQueue()
        self.progress = SearchProgress(clock)
        self.reason: EndReason | None = None
        self.error: AppError | None = None

    def run(self) -> None:
        try:
            self._work()
        finally:
            if self._on_exit is not None:
                with contextlib.suppress(Exception):
                    self._on_exit()

    def _work(self) -> None:
        conf = search_consumer_config(self._client_config)
        try:
            consumer = mapped_kafka_call(lambda: self._consumer_factory(conf))
        except AppError as exc:
            self.error = exc
            return
        try:
            if self._assign(consumer, conf):
                self.reason = self._scan(consumer)
            else:
                self.reason = "cancelled"
        except Stopped:
            self.reason = "cancelled"
        except Exception as exc:
            self.error = map_kafka_exception(exc)
        finally:
            self.progress.finish()
            with contextlib.suppress(Exception):  # a failing close must not mask the outcome
                consumer.close()

    def _assign(self, consumer: Consumer, conf: dict[str, Any]) -> bool:
        """Fix the range and assign the start positions; False when stopped during setup."""
        budget = SlicedBudget(self.stop_event)
        params, topic = self._params, self._topic
        isolation = consumer_isolation_level(conf)
        partitions = retry_setup(
            lambda b: partition_ids(consumer, topic, params.partition, b), budget, self.stop_event
        )
        marks = retry_setup(
            lambda b: fetch_watermarks(self._admin, topic, partitions, b, isolation),
            budget,
            self.stop_event,
        )
        plan = self._start_plan(consumer, partitions, marks, budget)
        ends = self._range_ends(consumer, partitions, marks, budget)
        plan = {p: start for p, start in plan.items() if start < ends[p]}
        if self.stop_event.is_set():
            return False
        self.progress.positions = dict(plan)
        self.progress.ends = {p: ends[p] for p in plan}
        if plan:
            mapped_kafka_call(
                lambda: consumer.assign([TopicPartition(topic, p, o) for p, o in plan.items()])
            )
        return True

    def _start_plan(
        self,
        consumer: Consumer,
        partitions: list[int],
        marks: dict[int, tuple[int, int]],
        budget: SlicedBudget,
    ) -> dict[int, int]:
        """The offset each partition starts at."""
        params = self._params
        lookup = None
        if params.start == "timestamp":
            lookup = self._lookup(consumer, partitions, params.timestamp, budget)
        return plan_start_offsets(
            params.start, marks, 0, offset=params.offset, timestamp_offsets=lookup
        )

    def _range_ends(
        self,
        consumer: Consumer,
        partitions: list[int],
        marks: dict[int, tuple[int, int]],
        budget: SlicedBudget,
    ) -> dict[int, int]:
        """The exclusive end per partition: the high watermark, or where `end_timestamp` cuts."""
        ends = {p: high for p, (_, high) in marks.items()}
        if self._params.end_timestamp is None:
            return ends
        resolved = self._lookup(consumer, partitions, self._params.end_timestamp, budget)
        # -1: no message at/after the end time, so the whole partition is inside the range
        return {p: high if resolved[p] < 0 else min(resolved[p], high) for p, high in ends.items()}

    def _lookup(
        self,
        consumer: Consumer,
        partitions: list[int],
        timestamp: int | None,
        budget: SlicedBudget,
    ) -> dict[int, int]:
        """The offsets the timestamp resolves to, per partition."""
        assert timestamp is not None  # validate_start / the caller's None check
        topic = self._topic
        return retry_setup(
            lambda b: lookup_timestamp_offsets(consumer, topic, partitions, timestamp, b),
            budget,
            self.stop_event,
        )

    def _scan(self, consumer: Consumer) -> EndReason:
        params, progress = self._params, self.progress
        progress.start()
        deadline = self.clock() + params.max_seconds
        while True:
            remaining = deadline - self.clock()
            reason = self._limit_reached(remaining)
            if reason is not None:
                return reason
            # Never ask for more than the cap still allows (EOF events don't count as scanned).
            batch = min(BATCH_SIZE, params.max_scanned - progress.scanned)
            for msg in receive_batch(consumer, min(POLL_SLICE_S, remaining), batch):
                if self._take(msg):
                    return "max_matches"

    def _limit_reached(self, remaining: float) -> EndReason | None:
        """Why the scan must end before the next batch, or None to go on."""
        progress = self.progress
        if self.stop_event.is_set():
            return "cancelled"
        if is_done(progress.positions, progress.ends):
            return "end_of_range"
        if remaining <= 0:
            return "max_seconds"
        if progress.scanned >= self._params.max_scanned:
            return "max_scanned"
        return None

    def _take(self, msg: Message) -> bool:
        """Count one message and queue it when it matches; True when that was the last match."""
        progress = self.progress
        if not track(msg, progress.positions, progress.ends):
            return False
        progress.scanned += 1
        if not self._predicate(msg):
            return False
        progress.matched += 1
        self.matches.put(truncate_match(msg))
        return progress.matched >= self._params.max_matches
