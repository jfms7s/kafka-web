"""The throwaway assign-only consumer toolkit shared by snapshot reads and the live stream.

Snapshot (`services/consume.py`) and live stream (`services/stream.py`) each own a short-lived
consumer that uses `assign()` only: it never subscribes, never commits and never joins a group.
This module holds what both need to set one up: the start-position rules, the setup deadline and
the metadata, watermark and offsets-for-times calls.
"""

from collections.abc import Callable
from typing import Protocol

from confluent_kafka import Consumer, TopicPartition

from kafka_web.errors import KafkaTimeout, NotFound, ValidationFailed
from kafka_web.kafka.errors import map_kafka_exception, mapped_kafka_call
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
    `services/stream.py`), an exception to the rule in `kafka/topic_lookup.py`. A full listing from
    the consumer would fetch metadata for every topic on every snapshot and stream start. Asking
    by name is safe only because `consumer_config` forces `allow.auto.create.topics=false`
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
    consumer: Consumer, topic: str, partitions: list[int], budget: Budget
) -> dict[int, tuple[int, int]]:
    marks = {}
    for p in partitions:
        wait = budget.call_timeout()
        marks[p] = mapped_kafka_call(
            lambda p=p, wait=wait: consumer.get_watermark_offsets(
                TopicPartition(topic, p), timeout=wait
            )
        )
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
