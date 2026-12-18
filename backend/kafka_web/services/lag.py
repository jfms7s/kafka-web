"""Cluster-wide lag overview: every group's committed offsets against one batch of end offsets.

Bounded work: one list, one batched describe (member counts), at most `MAX_IN_FLIGHT` committed-
offsets requests at a time (the admin client's own futures, no extra threads) and one batched
`list_offsets`. Everything runs under `DEADLINE_S`; groups still pending then carry a
`kafka_timeout` error. One failing group or partition never blanks the rest.
"""

import time
from collections.abc import Callable
from concurrent.futures import FIRST_COMPLETED, Future, wait
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from confluent_kafka import ConsumerGroupTopicPartitions, KafkaException
from confluent_kafka.admin import AdminClient, OffsetSpec

from kafka_web.errors import AppError, KafkaTimeout, ValidationFailed
from kafka_web.kafka.errors import kafka_error_of, map_kafka_exception, mapped_kafka_call
from kafka_web.kafka.list_offsets import list_offsets
from kafka_web.kafka.timeouts import ADMIN_CALL_S
from kafka_web.services.groups import (
    _COORDINATOR_FLUX_CODES,
    GroupSummary,
    Offset,
    list_groups,
    make_offset,
)

MAX_GROUPS = 500
MAX_IN_FLIGHT = 20
DEADLINE_S = 30.0
# A coordinator that is moving gets this many extra attempts per group (no sleep: the request's
# own round trip is the pause, and the deadline bounds the whole).
FLUX_RETRIES = 2
# The end offsets are read after the deadline may have passed; they still get at least this long.
MIN_END_OFFSETS_S = 1.0


@dataclass(frozen=True)
class LagError:
    code: str
    message: str


@dataclass(frozen=True)
class TopicLag:
    topic: str
    partitions: int  # partitions with a committed offset
    lag: int | None  # sum of the known partition lags; None when none is known
    unknown_partitions: int


@dataclass(frozen=True)
class GroupLag:
    group_id: str
    state: str
    members: int | None
    total_lag: int | None
    unknown_partitions: int
    error: LagError | None
    topics: list[TopicLag]
    offsets: list[Offset] = field(default_factory=list)  # per partition, sorted; for the CSV


@dataclass(frozen=True)
class LagOverview:
    captured_at: datetime
    total_groups: int
    included_groups: int
    truncated: bool
    groups: list[GroupLag]


def _lag_error(exc: BaseException) -> LagError:
    app = map_kafka_exception(exc)
    return LagError(app.code, app.message)


def _committed_of(future: Future[Any]) -> dict[tuple[str, int], int]:
    committed: dict[tuple[str, int], int] = {}
    for tp in future.result(timeout=0).topic_partitions or []:
        if tp.error is not None:
            raise KafkaException(tp.error)
        if tp.offset >= 0:  # -1: the partition has no commit
            committed[(tp.topic, tp.partition)] = tp.offset
    return committed


def _request_committed(admin: AdminClient, group_id: str, timeout: float) -> Future[Any]:
    request = ConsumerGroupTopicPartitions(group_id)
    return mapped_kafka_call(
        lambda: admin.list_consumer_group_offsets([request], request_timeout=timeout)[group_id]
    )


@dataclass
class _Fetch:
    """Mutable state of one `_fetch_committed` run."""

    queue: list[str]
    attempts: dict[str, int]
    in_flight: dict[Future[Any], str] = field(default_factory=dict)
    committed: dict[str, dict[tuple[str, int], int]] = field(default_factory=dict)
    errors: dict[str, LagError] = field(default_factory=dict)


def _launch(admin: AdminClient, state: _Fetch, left: float) -> None:
    """Start queued requests until `MAX_IN_FLIGHT` are outstanding."""
    while state.queue and len(state.in_flight) < MAX_IN_FLIGHT:
        group_id = state.queue.pop(0)
        state.attempts[group_id] += 1
        try:
            future = _request_committed(admin, group_id, min(ADMIN_CALL_S, left))
        except AppError as exc:
            state.errors[group_id] = LagError(exc.code, exc.message)
            continue
        state.in_flight[future] = group_id


def _settle(state: _Fetch, future: Future[Any]) -> None:
    """Record one finished request; a moving coordinator is retried up to `FLUX_RETRIES` times."""
    group_id = state.in_flight.pop(future)
    try:
        state.committed[group_id] = _committed_of(future)
    except Exception as exc:
        error = kafka_error_of(exc)
        flux = error is not None and error.code() in _COORDINATOR_FLUX_CODES
        if flux and state.attempts[group_id] <= FLUX_RETRIES:
            state.queue.append(group_id)
        else:
            state.errors[group_id] = _lag_error(exc)


def _abandon(state: _Fetch) -> None:
    """Out of time: whatever is still queued or in flight times out and is cancelled."""
    timed_out = LagError(KafkaTimeout.code, "The Kafka operation timed out")
    for group_id in [*state.queue, *state.in_flight.values()]:
        state.errors[group_id] = timed_out
    for future in state.in_flight:
        future.cancel()


def _fetch_committed(
    admin: AdminClient, group_ids: list[str], clock: Callable[[], float], deadline: float
) -> tuple[dict[str, dict[tuple[str, int], int]], dict[str, LagError]]:
    """Committed offsets per group, with at most `MAX_IN_FLIGHT` requests outstanding."""
    state = _Fetch(list(group_ids), dict.fromkeys(group_ids, 0))
    while state.queue or state.in_flight:
        left = deadline - clock()
        if left <= 0:
            break
        _launch(admin, state, left)
        if not state.in_flight:
            continue
        done, _ = wait(state.in_flight, timeout=left, return_when=FIRST_COMPLETED)
        for future in done:
            _settle(state, future)
    _abandon(state)
    return state.committed, state.errors


def _member_counts(
    admin: AdminClient, group_ids: list[str], timeout: float
) -> dict[str, int | None]:
    """One batched describe; a group whose description failed has no member count."""
    try:
        futures = admin.describe_consumer_groups(group_ids, request_timeout=timeout)
    except Exception:
        return dict.fromkeys(group_ids)
    counts: dict[str, int | None] = {}
    for group_id in group_ids:
        try:
            counts[group_id] = len(futures[group_id].result(timeout=timeout).members)
        except Exception:
            counts[group_id] = None
    return counts


def _topic_lags(offsets: list[Offset]) -> list[TopicLag]:
    by_topic: dict[str, list[Offset]] = {}
    for offset in offsets:
        by_topic.setdefault(offset.topic, []).append(offset)
    out = []
    for topic, rows in sorted(by_topic.items()):
        known = [o.lag for o in rows if o.lag is not None]
        out.append(
            TopicLag(topic, len(rows), sum(known) if known else None, len(rows) - len(known))
        )
    return out


def _group_lag(
    summary: GroupSummary,
    members: int | None,
    committed: dict[tuple[str, int], int] | None,
    error: LagError | None,
    ends: dict[tuple[str, int], int | AppError],
) -> GroupLag:
    if error is not None or committed is None:
        return GroupLag(summary.group_id, summary.state, members, None, 0, error, [])
    offsets = []
    for (topic, partition), offset in sorted(committed.items()):
        end = ends.get((topic, partition))
        offsets.append(
            make_offset(topic, partition, offset, None if isinstance(end, AppError) else end)
        )
    known = [o.lag for o in offsets if o.lag is not None]
    return GroupLag(
        summary.group_id,
        summary.state,
        members,
        sum(known) if known else None,
        len(offsets) - len(known),
        None,
        _topic_lags(offsets),
        offsets,
    )


def lag_overview(
    admin: AdminClient,
    filter: str | None = None,
    *,
    max_groups: int | None = None,
    refuse_over_cap: bool = False,
    clock: Callable[[], float] = time.monotonic,
    wall_clock: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> LagOverview:
    """Every (filtered) group's lag; the first `max_groups` by id, or a 422 if `refuse_over_cap`."""
    max_groups = MAX_GROUPS if max_groups is None else max_groups
    deadline = clock() + DEADLINE_S
    groups = list_groups(admin, filter, min(ADMIN_CALL_S, DEADLINE_S))
    if refuse_over_cap and len(groups) > max_groups:
        raise ValidationFailed(
            f"filter: {len(groups)} groups match, more than the {max_groups} one export can hold; "
            "narrow the filter",
            code="too_many_groups",
            field="filter",
        )
    included = groups[:max_groups]  # list_groups sorts by id
    ids = [g.group_id for g in included]
    members = _member_counts(admin, ids, min(ADMIN_CALL_S, max(deadline - clock(), 0.1)))
    committed, errors = _fetch_committed(admin, ids, clock, deadline)
    wanted = {key: OffsetSpec.latest() for offsets in committed.values() for key in offsets}
    ends = list_offsets(
        admin, wanted, max(min(ADMIN_CALL_S, deadline - clock()), MIN_END_OFFSETS_S)
    )
    captured_at = wall_clock()
    return LagOverview(
        captured_at=captured_at,
        total_groups=len(groups),
        included_groups=len(included),
        truncated=len(groups) > len(included),
        groups=[
            _group_lag(
                g, members.get(g.group_id), committed.get(g.group_id), errors.get(g.group_id), ends
            )
            for g in included
        ],
    )
