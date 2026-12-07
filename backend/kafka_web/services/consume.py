"""Snapshot consumption (spec §3): read a bounded batch of messages from a topic and return it.

Each call owns a short-lived consumer that uses `assign()` only: it never subscribes, never
commits and never joins a group, so browsing leaves no consumer group behind. The setup helpers it
shares with the live stream live in `kafka/consumer.py`.
"""

import contextlib
import logging
import time
from collections.abc import Callable
from typing import Any

from confluent_kafka import Consumer, KafkaError, TopicPartition
from confluent_kafka.admin import AdminClient
from pydantic import BaseModel, Field

from kafka_web.kafka.client_config import consumer_isolation_level, snapshot_consumer_config
from kafka_web.kafka.consumer import (
    SETUP_BUDGET_S,
    Budget,
    fetch_watermarks,
    lookup_timestamp_offsets,
    partition_ids,
    validate_start,
)
from kafka_web.kafka.errors import map_kafka_exception, mapped_kafka_call
from kafka_web.services.decode import MessageView, to_message_view
from kafka_web.services.offsets import (
    INT32_MAX,
    INT64_MAX,
    StartMode,
    end_offsets,
    is_done,
    plan_start_offsets,
)

POLL_SLICE_S = 0.5  # longest single wait: keeps the deadline check responsive
BATCH_SIZE = 500  # most messages one loop turn takes (one `poll()`, then one `consume()` drain)

logger = logging.getLogger(__name__)


class SnapshotParams(BaseModel):
    count: int = Field(100, ge=1, le=10_000)
    timeout: float = Field(10, ge=1, le=60)
    start: StartMode = "latest"
    # start == "offset": required, and so is `partition`
    offset: int | None = Field(None, le=INT64_MAX)
    # start == "timestamp": required (epoch ms). Negative values are ListOffsets sentinels
    # (-1 latest, -2 earliest, -3 max timestamp), not times.
    timestamp: int | None = Field(None, ge=0, le=INT64_MAX)
    partition: int | None = Field(None, le=INT32_MAX)


def _poll_until_done(
    consumer: Consumer,
    start_offsets: dict[int, int],
    ends: dict[int, int],
    *,
    limit: int | None,
    budget: Budget,
) -> list[MessageView]:
    """Consume batches until `limit`, the deadline, or every planned partition is at its end."""
    positions = dict(start_offsets)  # partition -> next offset to be read
    collected: list[MessageView] = []
    while (limit is None or len(collected) < limit) and not is_done(positions, ends):
        remaining = budget.remaining()
        if remaining <= 0:
            break
        wait = min(POLL_SLICE_S, remaining)
        # Never ask for more than the cap still allows, so a batch can't overshoot `limit`.
        batch = BATCH_SIZE if limit is None else min(limit - len(collected), BATCH_SIZE)
        # `consume()` returns only when the batch is full or its timeout expires, never on a
        # partition EOF, so a read that ends short of `batch` would wait out the whole slice.
        # Block with `poll()` (which returns on the first event, EOF included), then take what
        # is already queued without waiting.
        first = mapped_kafka_call(lambda wait=wait: consumer.poll(wait))
        if first is None:
            continue
        received = [first]
        if batch > 1:
            received += mapped_kafka_call(
                lambda batch=batch: consumer.consume(num_messages=batch - 1, timeout=0)
            )
        for msg in received:
            partition = msg.partition()
            err = msg.error()
            if err is not None:
                if err.code() != KafkaError._PARTITION_EOF:
                    raise map_kafka_exception(err)
                # EOF: the partition's log is fully read. Offsets that are never delivered as
                # messages (transaction markers, compaction gaps) would otherwise stall us.
                if partition in ends:
                    positions[partition] = max(positions[partition], ends[partition])
                continue
            offset = msg.offset()
            if partition not in ends:
                continue
            positions[partition] = max(positions[partition], offset + 1)
            if offset < ends[partition]:
                collected.append(to_message_view(msg))
    return collected


def consume_snapshot(
    client_config: dict[str, str],
    admin: AdminClient,
    topic: str,
    params: SnapshotParams,
    consumer_factory: Callable[[dict[str, Any]], Consumer] = Consumer,
    clock: Callable[[], float] = time.monotonic,
) -> list[MessageView]:
    validate_start(params)
    conf = snapshot_consumer_config(client_config, count=params.count)
    consumer = mapped_kafka_call(lambda: consumer_factory(conf))
    try:
        return _snapshot(consumer, conf, admin, topic, params, clock)
    finally:
        with contextlib.suppress(Exception):  # a failing close must not mask the real outcome
            consumer.close()


def _snapshot(
    consumer: Consumer,
    consumer_conf: dict[str, Any],
    admin: AdminClient,
    topic: str,
    params: SnapshotParams,
    clock: Callable[[], float],
) -> list[MessageView]:
    setup = Budget(SETUP_BUDGET_S, clock)
    partitions = partition_ids(consumer, topic, params.partition, setup)
    isolation = consumer_isolation_level(consumer_conf)
    watermarks = fetch_watermarks(admin, topic, partitions, setup, isolation)
    lookup = None
    if params.start == "timestamp":
        assert params.timestamp is not None  # validate_start
        lookup = lookup_timestamp_offsets(consumer, topic, partitions, params.timestamp, setup)
    plan = plan_start_offsets(
        params.start,
        watermarks,
        params.count,
        offset=params.offset,
        timestamp_offsets=lookup,
    )
    if not plan:
        return []

    ends = {p: end for p, end in end_offsets(watermarks).items() if p in plan}
    mapped_kafka_call(
        lambda: consumer.assign([TopicPartition(topic, p, start) for p, start in plan.items()])
    )
    # `latest` reads every planned range completely (about `count` messages in all) and trims
    # afterwards: stopping at the first `count` arrivals could drop the newest of another partition.
    limit = None if params.start == "latest" else params.count
    messages = _poll_until_done(
        consumer, plan, ends, limit=limit, budget=Budget(params.timeout, clock)
    )
    messages.sort(key=lambda m: (m.timestamp or 0, m.partition, m.offset))
    return messages[-params.count :] if params.start == "latest" else messages
