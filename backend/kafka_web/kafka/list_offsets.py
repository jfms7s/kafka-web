"""Batched offset lookups over an admin client: one `list_offsets` request for many partitions."""

from concurrent.futures import Future
from typing import Any

from confluent_kafka import IsolationLevel, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec

from kafka_web.errors import AppError
from kafka_web.kafka.errors import mapped_kafka_call

OffsetKey = tuple[str, int]


def request_offsets(
    admin: AdminClient,
    specs: dict[OffsetKey, OffsetSpec],
    timeout: float,
    *,
    isolation_level: IsolationLevel | None = None,
) -> dict[TopicPartition, Future[Any]]:
    """Send one `list_offsets` request for every (topic, partition) in `specs`; no waiting.

    Without `isolation_level` the admin's default applies (read_uncommitted).
    """
    request = {TopicPartition(t, p): spec for (t, p), spec in specs.items()}
    extra = {} if isolation_level is None else {"isolation_level": isolation_level}
    return mapped_kafka_call(lambda: admin.list_offsets(request, request_timeout=timeout, **extra))


def resolve_offsets(
    futures: dict[TopicPartition, Future[Any]], timeout: float
) -> dict[OffsetKey, int | AppError]:
    """Partition -> resolved offset, or the (mapped) error for that partition."""
    out: dict[OffsetKey, int | AppError] = {}
    for tp, future in futures.items():
        try:
            out[(tp.topic, tp.partition)] = mapped_kafka_call(
                lambda future=future: future.result(timeout=timeout).offset
            )
        except AppError as exc:
            out[(tp.topic, tp.partition)] = exc
    return out


def list_offsets(
    admin: AdminClient, specs: dict[OffsetKey, OffsetSpec], timeout: float
) -> dict[OffsetKey, int | AppError]:
    """Partition -> resolved offset, or the (mapped) error for that partition."""
    if not specs:
        return {}
    return resolve_offsets(request_offsets(admin, specs, timeout), timeout)
