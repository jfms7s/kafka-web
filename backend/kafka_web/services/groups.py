"""Consumer group listing, lag, offset resets, creation and deletion (spec §6), over an admin.

Every admin future is resolved with an explicit timeout through the shared error mapping. Writes
(reset, create, delete) check the group's state first for a precise 409, but the broker has the
final say: a consumer can join between the check and the write, and the broker's rejection
(NON_EMPTY_GROUP, UNKNOWN_MEMBER_ID, ...) is surfaced as the same 409 `group_not_empty`.
"""

import time
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass
from typing import Any, Literal

from confluent_kafka import (
    ConsumerGroupState,
    ConsumerGroupTopicPartitions,
    KafkaError,
    KafkaException,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient, ConsumerGroupDescription, OffsetSpec

from kafka_web.errors import AppError, BrokerError, Conflict, NotFound, ValidationFailed
from kafka_web.kafka.errors import call_with_timeout, kafka_error_of, map_kafka_exception
from kafka_web.kafka.topic_lookup import topic_partition_ids

DEFAULT_TIMEOUT_S = 10.0

ResetStrategy = Literal["earliest", "latest", "timestamp", "to_offset", "shift_by"]
StartPosition = Literal["earliest", "latest"]

# What a broker answers to an offset write or a delete aimed at a group that has live members.
# Depending on the group protocol and on how far the join had got it is any of these.
_ACTIVE_GROUP_CODES = {
    KafkaError.NON_EMPTY_GROUP,
    KafkaError.UNKNOWN_MEMBER_ID,
    KafkaError.ILLEGAL_GENERATION,
    KafkaError.REBALANCE_IN_PROGRESS,
    KafkaError.GROUP_SUBSCRIBED_TO_TOPIC,
    KafkaError.FENCED_MEMBER_EPOCH,
    KafkaError.STALE_MEMBER_EPOCH,
}
# Group requests go to the group's coordinator, which is briefly unavailable right after the
# broker starts, when the offsets topic is first created, and while it moves.
_COORDINATOR_FLUX_CODES = {
    KafkaError.NOT_COORDINATOR,
    KafkaError.COORDINATOR_NOT_AVAILABLE,
    KafkaError.COORDINATOR_LOAD_IN_PROGRESS,
}
RETRY_DELAY_S = 0.25
# A retry is only worth starting with at least this many seconds of the timeout left.
MIN_ATTEMPT_S = 0.1


@dataclass(frozen=True)
class GroupSummary:
    group_id: str
    state: str
    type: str
    is_simple: bool


@dataclass(frozen=True)
class MemberView:
    member_id: str
    client_id: str
    host: str
    assignments: list[tuple[str, int]]


@dataclass(frozen=True)
class OffsetView:
    topic: str
    partition: int
    committed: int | None
    end: int | None
    lag: int | None


@dataclass(frozen=True)
class ResetTarget:
    """One partition of a planned reset: where the group is and where it would be moved."""

    topic: str
    partition: int
    current: int | None  # the committed offset, None if the group has none there
    target: int
    clamped: bool  # the requested offset lay outside [earliest, end] and was moved inside


@dataclass(frozen=True)
class GroupDetailView:
    group_id: str
    state: str
    type: str
    members: list[MemberView]
    offsets: list[OffsetView]


def _enum_name(obj: Any, attribute: str) -> str:
    """Lowercase enum name of `obj.<attribute>` (unset when the broker omitted it)."""
    value = getattr(obj, attribute, None)
    return "unknown" if value is None else value.name.lower()


def _as_app_error(failure: BaseException | KafkaError, *, write: bool = False) -> AppError:
    """Map a failure; for writes, "the group has live members" rejections become 409."""
    error = kafka_error_of(failure)
    if write and error is not None and error.code() in _ACTIVE_GROUP_CODES:
        return Conflict(
            "The group has active members; stop its consumers first", code="group_not_empty"
        )
    return map_kafka_exception(failure)


def _run_group_request[T](fn: Callable[[float], T], timeout: float, *, write: bool = False) -> T:
    """Run one coordinator-bound admin round trip (issue the call *and* wait for its result).

    Raw failures (`KafkaException`, a partition's `KafkaError` raised as one) are mapped here. The
    ones that mean "the coordinator is moving" are retried while time is left. All attempts share
    `timeout`: `fn` gets the seconds left (all of `timeout` on the first try) and must use them for
    both its request timeout and its wait, so the whole run stays within `timeout`.
    """
    deadline = time.monotonic() + timeout
    remaining = timeout
    while True:
        try:
            return fn(remaining)
        except Exception as exc:
            error = kafka_error_of(exc)
            flux = error is not None and error.code() in _COORDINATOR_FLUX_CODES
            if flux and deadline - time.monotonic() - RETRY_DELAY_S >= MIN_ATTEMPT_S:
                time.sleep(RETRY_DELAY_S)
                remaining = max(deadline - time.monotonic(), MIN_ATTEMPT_S)
                continue
            raise _as_app_error(exc, write=write) from None


def _raise_partition_error(tp: TopicPartition) -> None:
    if tp.error is not None:
        raise KafkaException(tp.error)


def _describe(admin: AdminClient, group_id: str, timeout: float) -> ConsumerGroupDescription:
    """The group's description; a group that does not exist (DEAD, GROUP_ID_NOT_FOUND) is a 404."""
    description = _run_group_request(
        lambda left: admin.describe_consumer_groups([group_id], request_timeout=left)[
            group_id
        ].result(timeout=left),
        timeout,
    )
    if description.state == ConsumerGroupState.DEAD:
        raise NotFound(f"Consumer group {group_id!r} does not exist", code="group_not_found")
    return description


def _require_empty(description: ConsumerGroupDescription, group_id: str) -> None:
    if description.state != ConsumerGroupState.EMPTY:
        raise Conflict(
            f"Consumer group {group_id!r} is {_enum_name(description, 'state')}; "
            "stop its consumers first",
            code="group_not_empty",
        )


def list_groups(
    admin: AdminClient, filter: str | None = None, timeout: float = DEFAULT_TIMEOUT_S
) -> list[GroupSummary]:
    result = call_with_timeout(
        lambda: admin.list_consumer_groups(request_timeout=timeout).result(timeout=timeout)
    )
    if result.errors:  # a partial list would silently hide groups
        raise _as_app_error(result.errors[0])
    needle = (filter or "").lower()
    groups = [
        GroupSummary(
            group_id=listing.group_id,
            state=_enum_name(listing, "state"),
            type=_enum_name(listing, "type"),
            is_simple=bool(listing.is_simple_consumer_group),
        )
        for listing in result.valid
        if needle in listing.group_id.lower()
    ]
    return sorted(groups, key=lambda g: g.group_id)


# --- offsets -----------------------------------------------------------------------------------


def _committed_offsets(
    admin: AdminClient, group_id: str, timeout: float
) -> dict[tuple[str, int], int]:
    request = ConsumerGroupTopicPartitions(group_id)

    def fetch(left: float) -> dict[tuple[str, int], int]:
        future = admin.list_consumer_group_offsets([request], request_timeout=left)[group_id]
        committed: dict[tuple[str, int], int] = {}
        for tp in future.result(timeout=left).topic_partitions or []:
            _raise_partition_error(tp)
            committed[(tp.topic, tp.partition)] = tp.offset
        return committed

    return _run_group_request(fetch, timeout)


def _list_offsets(
    admin: AdminClient, specs: dict[tuple[str, int], OffsetSpec], timeout: float
) -> dict[tuple[str, int], int | AppError]:
    """Partition → resolved offset, or the (mapped) error for that partition."""
    if not specs:
        return {}
    request = {TopicPartition(t, p): spec for (t, p), spec in specs.items()}
    futures = call_with_timeout(lambda: admin.list_offsets(request, request_timeout=timeout))
    out: dict[tuple[str, int], int | AppError] = {}
    for tp, future in futures.items():
        try:
            out[(tp.topic, tp.partition)] = call_with_timeout(
                lambda future=future: future.result(timeout=timeout).offset
            )
        except AppError as exc:
            out[(tp.topic, tp.partition)] = exc
    return out


def _offset_views(
    admin: AdminClient, committed: dict[tuple[str, int], int], timeout: float
) -> list[OffsetView]:
    """Committed offsets with the partitions' end offsets and the resulting lag."""
    ends = _list_offsets(admin, {key: OffsetSpec.latest() for key in committed}, timeout)
    views = []
    for (topic, partition), offset in sorted(committed.items()):
        end = ends[(topic, partition)]
        if isinstance(end, AppError):
            if end.code != "topic_not_found":  # a deleted topic just leaves its lag unknown
                raise end
            end = None
        known = offset if offset >= 0 else None
        end = end if end is not None and end >= 0 else None
        lag = None if known is None or end is None else max(0, end - known)
        views.append(OffsetView(topic, partition, known, end, lag))
    return views


def describe_group(
    admin: AdminClient, group_id: str, timeout: float = DEFAULT_TIMEOUT_S
) -> GroupDetailView:
    description = _describe(admin, group_id, timeout)
    committed = _committed_offsets(admin, group_id, timeout)
    members = [
        MemberView(
            member_id=m.member_id,
            client_id=m.client_id,
            host=m.host,
            assignments=[(tp.topic, tp.partition) for tp in (m.assignment.topic_partitions or [])],
        )
        for m in description.members
    ]
    return GroupDetailView(
        group_id=group_id,
        state=_enum_name(description, "state"),
        type=_enum_name(description, "type"),
        members=members,
        offsets=_offset_views(admin, committed, timeout),
    )


# --- writes ------------------------------------------------------------------------------------


def _topic_partitions(admin: AdminClient, topic: str, timeout: float) -> list[int]:
    return topic_partition_ids(admin, topic, timeout)


def _resolved(
    admin: AdminClient, topic: str, spec_by_partition: dict[int, OffsetSpec], timeout: float
) -> dict[int, int]:
    results = _list_offsets(
        admin, {(topic, p): spec for p, spec in spec_by_partition.items()}, timeout
    )
    offsets: dict[int, int] = {}
    for (_, partition), offset in results.items():
        if isinstance(offset, AppError):
            raise offset
        offsets[partition] = offset
    return offsets


def _strategy_offsets(
    admin: AdminClient,
    topic: str,
    partitions: list[int],
    strategy: Literal["earliest", "latest", "timestamp"],
    timestamp: int | None,
    timeout: float,
) -> dict[int, int]:
    """The offset `strategy` selects on each of `partitions`."""
    if strategy == "timestamp" and (timestamp is None or timestamp < 0):
        raise ValidationFailed(
            "timestamp: a non-negative epoch-milliseconds value is required", field="timestamp"
        )
    match strategy:
        case "earliest":
            offsets = _resolved(
                admin, topic, {p: OffsetSpec.earliest() for p in partitions}, timeout
            )
        case "latest":
            offsets = _resolved(admin, topic, {p: OffsetSpec.latest() for p in partitions}, timeout)
        case "timestamp":
            assert timestamp is not None
            offsets = _resolved(
                admin, topic, {p: OffsetSpec.for_timestamp(timestamp) for p in partitions}, timeout
            )
            past_the_end = [p for p, offset in offsets.items() if offset < 0]
            offsets.update(
                _resolved(admin, topic, {p: OffsetSpec.latest() for p in past_the_end}, timeout)
            )
    unresolved = [p for p in partitions if offsets.get(p, -1) < 0]
    if unresolved:
        raise BrokerError(f"Could not resolve the {strategy} offset of partitions {unresolved}")
    return offsets


def resolve_targets(
    admin: AdminClient,
    topic: str,
    strategy: Literal["earliest", "latest", "timestamp"],
    timestamp: int | None,
    timeout: float = DEFAULT_TIMEOUT_S,
) -> list[TopicPartition]:
    """Every partition of `topic` with the offset `strategy` selects."""
    partitions = _topic_partitions(admin, topic, timeout)
    offsets = _strategy_offsets(admin, topic, partitions, strategy, timestamp, timeout)
    return [TopicPartition(topic, p, offsets[p]) for p in partitions]


def _chosen_partitions(
    admin: AdminClient, topic: str, requested: Collection[int] | None, timeout: float
) -> list[int]:
    """`requested` (or every partition when None), sorted; ids the topic lacks are a 422."""
    existing = _topic_partitions(admin, topic, timeout)
    if requested is None:
        return sorted(existing)
    unknown = sorted(set(requested) - set(existing))
    if unknown:
        raise ValidationFailed(
            f"partitions: topic {topic!r} has no partition {', '.join(map(str, unknown))}",
            field="partitions",
        )
    return sorted(set(requested))


def _clamped_offsets(
    admin: AdminClient, topic: str, requested: dict[int, int], timeout: float
) -> dict[int, tuple[int, bool]]:
    """Each requested offset moved into its partition's [earliest, end], and whether it moved."""
    partitions = list(requested)
    low = _strategy_offsets(admin, topic, partitions, "earliest", None, timeout)
    high = _strategy_offsets(admin, topic, partitions, "latest", None, timeout)
    out: dict[int, tuple[int, bool]] = {}
    for p, offset in requested.items():
        target = min(max(offset, low[p]), high[p])
        out[p] = (target, target != offset)
    return out


def _plan_reset(
    admin: AdminClient,
    group_id: str,
    topic: str,
    strategy: ResetStrategy,
    timestamp: int | None,
    timeout: float,
    *,
    partitions: Collection[int] | None,
    offsets: Mapping[int, int] | None,
    shift: int | None,
) -> list[ResetTarget]:
    """Where a reset would move each chosen partition.

    Request errors (422) come before the group-state check (409), so a bad request is reported
    as such whatever state the group is in.
    """
    if strategy == "timestamp" and (timestamp is None or timestamp < 0):
        raise ValidationFailed(
            "timestamp: a non-negative epoch-milliseconds value is required", field="timestamp"
        )
    if strategy == "to_offset" and not offsets:
        raise ValidationFailed(
            "partitions: to_offset needs an offset for each partition", field="partitions"
        )
    if strategy == "shift_by" and shift is None:
        raise ValidationFailed("shift: required for shift_by", field="shift")
    requested = list(offsets) if strategy == "to_offset" and offsets else partitions
    chosen = _chosen_partitions(admin, topic, requested, timeout)
    _require_empty(_describe(admin, group_id, timeout), group_id)
    committed = {
        p: offset
        for (t, p), offset in _committed_offsets(admin, group_id, timeout).items()
        if t == topic and offset >= 0
    }
    if strategy == "to_offset":
        assert offsets is not None
        resolved = _clamped_offsets(admin, topic, {p: offsets[p] for p in chosen}, timeout)
    elif strategy == "shift_by":
        assert shift is not None
        missing = [p for p in chosen if p not in committed]
        if missing:
            raise ValidationFailed(
                f"partitions: partition {', '.join(map(str, missing))} of {topic!r} has no "
                "committed offset to shift from",
                field="partitions",
            )
        resolved = _clamped_offsets(
            admin, topic, {p: committed[p] + shift for p in chosen}, timeout
        )
    else:
        selected = _strategy_offsets(admin, topic, chosen, strategy, timestamp, timeout)
        resolved = {p: (selected[p], False) for p in chosen}
    return [ResetTarget(topic, p, committed.get(p), resolved[p][0], resolved[p][1]) for p in chosen]


def _alter(
    admin: AdminClient, group_id: str, targets: list[TopicPartition], timeout: float
) -> None:
    request = ConsumerGroupTopicPartitions(group_id, targets)

    def commit(left: float) -> None:
        future = admin.alter_consumer_group_offsets([request], request_timeout=left)[group_id]
        for tp in future.result(timeout=left).topic_partitions or []:
            _raise_partition_error(tp)

    _run_group_request(commit, timeout, write=True)


def preview_reset(
    admin: AdminClient,
    group_id: str,
    topic: str,
    strategy: ResetStrategy,
    timestamp: int | None,
    timeout: float = DEFAULT_TIMEOUT_S,
    *,
    partitions: Collection[int] | None = None,
    offsets: Mapping[int, int] | None = None,
    shift: int | None = None,
) -> list[ResetTarget]:
    """The targets `reset_offsets` would commit, without committing anything.

    `partitions` limits the reset (None: every partition); `to_offset` takes its partitions from
    `offsets`; `shift_by` moves each committed offset by `shift`. Targets outside a partition's
    [earliest, end] are clamped into it and flagged.
    """
    return _plan_reset(
        admin,
        group_id,
        topic,
        strategy,
        timestamp,
        timeout,
        partitions=partitions,
        offsets=offsets,
        shift=shift,
    )


def reset_offsets(
    admin: AdminClient,
    group_id: str,
    topic: str,
    strategy: ResetStrategy,
    timestamp: int | None,
    timeout: float = DEFAULT_TIMEOUT_S,
    *,
    partitions: Collection[int] | None = None,
    offsets: Mapping[int, int] | None = None,
    shift: int | None = None,
) -> list[OffsetView]:
    """Commit the planned targets (see `preview_reset`); partitions not chosen are untouched."""
    plan = _plan_reset(
        admin,
        group_id,
        topic,
        strategy,
        timestamp,
        timeout,
        partitions=partitions,
        offsets=offsets,
        shift=shift,
    )
    _alter(admin, group_id, [TopicPartition(t.topic, t.partition, t.target) for t in plan], timeout)
    committed = {(t.topic, t.partition): t.target for t in plan}
    try:
        return _offset_views(admin, committed, timeout)
    except AppError:
        # The offsets are committed; only reading the end offsets failed. Report the reset as
        # done with the lag unknown rather than as a failure.
        return [
            OffsetView(t, p, offset, None, None) for (t, p), offset in sorted(committed.items())
        ]


def _exists(admin: AdminClient, group_id: str, timeout: float) -> bool:
    try:
        _describe(admin, group_id, timeout)
        return True
    except NotFound as exc:
        if exc.code != "group_not_found":
            raise
    return bool(_committed_offsets(admin, group_id, timeout))


def create_group(
    admin: AdminClient,
    group_id: str,
    topic: str,
    start: StartPosition,
    timeout: float = DEFAULT_TIMEOUT_S,
) -> None:
    """Create a group by committing its initial offsets (there is no create-group request)."""
    if _exists(admin, group_id, timeout):
        raise Conflict(f"Consumer group {group_id!r} already exists", code="group_exists")
    targets = resolve_targets(admin, topic, start, None, timeout)
    _alter(admin, group_id, targets, timeout)


def delete_group(admin: AdminClient, group_id: str, timeout: float = DEFAULT_TIMEOUT_S) -> None:
    _require_empty(_describe(admin, group_id, timeout), group_id)
    _run_group_request(
        lambda left: admin.delete_consumer_groups([group_id], request_timeout=left)[
            group_id
        ].result(timeout=left),
        timeout,
        write=True,
    )
