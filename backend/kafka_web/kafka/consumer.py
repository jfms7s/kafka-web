"""The throwaway assign-only consumer toolkit shared by snapshot reads and the live stream.

Snapshot (`services/consume.py`) and live stream (`services/stream.py`) each own a short-lived
consumer that uses `assign()` only: it never subscribes, never commits and never joins a group.
This module holds what both need to set one up: the start-position rules, the setup deadline and
the metadata, watermark (through the admin client) and offsets-for-times calls.
"""

from collections.abc import Callable
from typing import Protocol

from confluent_kafka import Consumer, IsolationLevel, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec

from kafka_web.errors import AppError, KafkaTimeout, NotFound, ValidationFailed
from kafka_web.kafka.errors import map_kafka_exception, mapped_kafka_call
from kafka_web.kafka.list_offsets import request_offsets, resolve_offsets
from kafka_web.kafka.timeouts import CONSUMER_CALL_S, CONSUMER_SETUP_BUDGET_S

# Setup calls share SETUP_BUDGET_S; the collection window (`params.timeout`) starts afterwards, so
# worst case is about SETUP_BUDGET_S + timeout.
# Module-level copies that tests monkeypatch: patching `timeouts.CONSUMER_CALL_S` would not
# reach code that reads these.
CALL_TIMEOUT_S = CONSUMER_CALL_S
SETUP_BUDGET_S = CONSUMER_SETUP_BUDGET_S


class StartParams(Protocol):
    """The start-position fields shared by snapshot and live-stream parameters."""

    @property
    def start(self) -> str: ...
    @property
    def offset(self) -> int | None: ...
    @property
    def timestamp(self) -> int | None: ...
    @property
    def partition(self) -> int | None: ...


def validate_start(params: StartParams) -> None:
    """Cross-field rules pydantic field constraints cannot express (422 with the field)."""
    if params.start == "offset":
        if params.partition is None:
            raise ValidationFailed("start=offset requires a partition", field="partition")
        if params.offset is None:
            raise ValidationFailed("start=offset requires an offset", field="offset")
    if params.start == "timestamp" and params.timestamp is None:
        raise ValidationFailed("start=timestamp requires a timestamp", field="timestamp")


class Budget:
    """A deadline that several blocking calls draw from."""

    def __init__(self, duration: float, clock: Callable[[], float]):
        self._clock = clock
        self.deadline = clock() + duration

    def remaining(self) -> float:
        return self.deadline - self._clock()

    def call_timeout(self) -> float:
        """Timeout for one blocking call: its own cap, or what is left if that is less."""
        remaining = self.remaining()
        if remaining <= 0:
            raise KafkaTimeout("Kafka did not answer the setup calls in time")
        return min(CALL_TIMEOUT_S, remaining)


def partition_ids(consumer: Consumer, topic: str, wanted: int | None, budget: Budget) -> list[int]:
    """Sorted partition ids of `topic`, or just `wanted`; 404 `topic_not_found`, 422 on `partition`.

    Asks the brokers about the topic by name (as does the live stream's broker probe in
    `services/stream.py` and `kafka/topic_lookup.find_topic`). A full listing from the consumer
    would fetch metadata for every topic on every snapshot and stream start. Asking by name is
    safe only because `consumer_config` forces `allow.auto.create.topics=false`
    (`FORCED` in `kafka/client_config.py`), so the consumer can never create the topic it asks
    about; drop that key and this call must change too.
    """
    wait = budget.call_timeout()
    metadata = mapped_kafka_call(lambda: consumer.list_topics(topic, timeout=wait))
    found = metadata.topics.get(topic)
    if found is not None and found.error is not None:
        raise map_kafka_exception(found.error)
    if found is None or not found.partitions:
        raise NotFound(f"Topic {topic!r} does not exist", code="topic_not_found")
    if wanted is None:
        return sorted(found.partitions)
    if wanted not in found.partitions:
        raise ValidationFailed(f"Topic {topic!r} has no partition {wanted}", field="partition")
    return [wanted]


def fetch_watermarks(
    admin: AdminClient,
    topic: str,
    partitions: list[int],
    budget: Budget,
    isolation_level: IsolationLevel,
) -> dict[int, tuple[int, int]]:
    """`{partition: (low, high)}` from two batched `list_offsets` requests, sent together.

    One round trip for all partitions, where the consumer's `get_watermark_offsets` costs one per
    partition. `earliest` is the log start offset. `latest` is looked up at `isolation_level`, which
    must be the one the reading consumer runs at (`consumer_isolation_level` of its config): the
    high watermark for read_uncommitted, the last stable offset for read_committed, which is
    where such a consumer's reads end. A bound past the LSO would never be reached while a
    transaction is open.
    """
    wait = budget.call_timeout()
    lows = request_offsets(admin, {(topic, p): OffsetSpec.earliest() for p in partitions}, wait)
    highs = request_offsets(
        admin,
        {(topic, p): OffsetSpec.latest() for p in partitions},
        wait,
        isolation_level=isolation_level,
    )
    low_of, high_of = resolve_offsets(lows, wait), resolve_offsets(highs, wait)
    marks: dict[int, tuple[int, int]] = {}
    for p in partitions:
        low, high = low_of[(topic, p)], high_of[(topic, p)]
        for answer in (low, high):
            if isinstance(answer, AppError):
                raise answer
        marks[p] = (low, high)
    return marks


def lookup_timestamp_offsets(
    consumer: Consumer, topic: str, partitions: list[int], timestamp: int, budget: Budget
) -> dict[int, int]:
    """Earliest offset at/after `timestamp` per partition (-1: none).

    A partition the broker could not answer for fails the request: skipping it would silently
    return partial results.
    """
    asked = [TopicPartition(topic, p, timestamp) for p in partitions]
    wait = budget.call_timeout()
    answered = mapped_kafka_call(lambda: consumer.offsets_for_times(asked, timeout=wait))
    for tp in answered:
        if tp.error is not None:
            raise map_kafka_exception(tp.error)
    return {tp.partition: tp.offset for tp in answered}
