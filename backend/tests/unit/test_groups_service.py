from concurrent.futures import Future
from itertools import pairwise
from types import SimpleNamespace
from typing import Any

import pytest
from confluent_kafka import KafkaError

from kafka_web.errors import (
    BrokerError,
    Conflict,
    Forbidden,
    KafkaTimeout,
    NotFound,
    ValidationFailed,
)
from kafka_web.services.groups import (
    GroupDetail,
    GroupSummary,
    Member,
    Offset,
    ResetTarget,
    create_group,
    delete_group,
    describe_group,
    list_groups,
    preview_reset,
    reset_offsets,
    resolve_targets,
)
from kafka_web.services.lag import MAX_IN_FLIGHT, GroupLag, TopicLag, lag_overview
from tests.fakes import (
    FakeClock,
    FakeGroupAdmin,
    group_description,
    group_listing,
    kafka_exc,
    member,
)


def committed_at(offset: int, partitions: int = 2, topic: str = "orders") -> dict:
    return {(topic, p): offset for p in range(partitions)}


# --- list --------------------------------------------------------------------------------------


def test_list_groups_sorted_with_lowercase_state_and_type() -> None:
    admin = FakeGroupAdmin(
        listings=[
            group_listing("zeta", "STABLE", "CONSUMER"),
            group_listing("Alpha", "EMPTY", "CLASSIC"),
            group_listing("mid", None, None),
        ]
    )

    assert list_groups(admin) == [
        GroupSummary("Alpha", "empty", "classic", False),
        GroupSummary("mid", "unknown", "unknown", False),
        GroupSummary("zeta", "stable", "consumer", False),
    ]


def test_list_groups_filter_is_a_case_insensitive_substring() -> None:
    admin = FakeGroupAdmin(
        listings=[group_listing("Billing-Service"), group_listing("orders"), group_listing("bill")]
    )

    assert [g.group_id for g in list_groups(admin, "BILL")] == ["Billing-Service", "bill"]
    assert list_groups(admin, "nope") == []


def test_list_groups_passes_the_timeout_to_broker_and_future() -> None:
    admin = FakeGroupAdmin(listings=[group_listing("g")])

    list_groups(admin, timeout=3.0)

    assert admin.kwargs_seen == [{"request_timeout": 3.0}]


def test_list_groups_surfaces_listing_errors_instead_of_a_partial_list() -> None:
    admin = FakeGroupAdmin(
        listings=[group_listing("g")], list_errors=[kafka_exc(KafkaError._TRANSPORT)]
    )

    with pytest.raises(BrokerError) as caught:
        list_groups(admin)
    assert caught.value.code == "broker_unreachable"


# --- describe ----------------------------------------------------------------------------------


def test_describe_computes_lag_per_partition() -> None:
    admin = FakeGroupAdmin(
        descriptions={
            "g": group_description(
                "g",
                "STABLE",
                members=[member("m1", "client-a", "/10.0.0.1", [("orders", 0), ("orders", 1)])],
            )
        },
        committed={"g": {("orders", 1): 4, ("orders", 0): 7}},
        latest={("orders", 0): 10, ("orders", 1): 4},
    )

    assert describe_group(admin, "g") == GroupDetail(
        group_id="g",
        state="stable",
        type="classic",
        members=[Member("m1", "client-a", "/10.0.0.1", [("orders", 0), ("orders", 1)])],
        offsets=[
            Offset("orders", 0, committed=7, end=10, lag=3),
            Offset("orders", 1, committed=4, end=4, lag=0),
        ],
    )


def test_describe_lag_is_floored_at_zero_when_committed_is_past_the_end() -> None:
    admin = FakeGroupAdmin(
        descriptions={"g": group_description("g")},
        committed={"g": {("orders", 0): 12}},
        latest={("orders", 0): 10},
    )

    assert describe_group(admin, "g").offsets == [Offset("orders", 0, 12, 10, 0)]


def test_describe_unknown_end_offset_leaves_lag_unknown() -> None:
    # The topic was deleted: the per-partition lookup fails with UNKNOWN_TOPIC_OR_PART.
    admin = FakeGroupAdmin(
        descriptions={"g": group_description("g")},
        committed={"g": {("gone", 0): 5, ("orders", 0): 1}},
        latest={("orders", 0): 2},
    )
    admin.list_offsets_errors[("gone", 0)] = kafka_exc(KafkaError.UNKNOWN_TOPIC_OR_PART)

    assert describe_group(admin, "g").offsets == [
        Offset("gone", 0, committed=5, end=None, lag=None),
        Offset("orders", 0, committed=1, end=2, lag=1),
    ]


def test_describe_uncommitted_partition_has_no_committed_offset_or_lag() -> None:
    admin = FakeGroupAdmin(
        descriptions={"g": group_description("g")},
        committed={"g": {("orders", 0): -1001}},
        latest={("orders", 0): 9},
    )

    assert describe_group(admin, "g").offsets == [Offset("orders", 0, None, 9, None)]


def test_describe_empty_partition_has_end_zero_and_lag_zero() -> None:
    admin = FakeGroupAdmin(
        descriptions={"g": group_description("g")},
        committed={"g": {("orders", 0): 0}},
        latest={("orders", 0): 0},
    )

    assert describe_group(admin, "g").offsets == [Offset("orders", 0, 0, end=0, lag=0)]


def test_describe_negative_end_offset_is_unknown() -> None:
    admin = FakeGroupAdmin(
        descriptions={"g": group_description("g")},
        committed={"g": {("orders", 0): 3}},  # no latest known → the broker answers -1
    )

    assert describe_group(admin, "g").offsets == [Offset("orders", 0, 3, end=None, lag=None)]


def test_describe_other_end_offset_failures_are_not_swallowed() -> None:
    admin = FakeGroupAdmin(
        descriptions={"g": group_description("g")},
        committed={"g": {("orders", 0): 1}},
    )
    admin.list_offsets_errors[("orders", 0)] = kafka_exc(KafkaError._TRANSPORT)

    with pytest.raises(BrokerError):
        describe_group(admin, "g")


def test_describe_member_without_an_assignment_and_consumer_protocol_groups() -> None:
    admin = FakeGroupAdmin(
        descriptions={
            "g": group_description(
                "g", "STABLE", type="CONSUMER", members=[member("m", "c", "h", None)]
            )
        }
    )

    detail = describe_group(admin, "g")

    assert detail.type == "consumer"
    assert detail.members == [Member("m", "c", "h", [])]
    assert detail.offsets == []


def test_describe_unknown_group_is_not_found_for_dead_state() -> None:
    with pytest.raises(NotFound) as caught:
        describe_group(FakeGroupAdmin(), "ghost")
    assert caught.value.code == "group_not_found"


def test_describe_unknown_group_is_not_found_for_group_id_not_found_error() -> None:
    admin = FakeGroupAdmin(descriptions={"ghost": kafka_exc(KafkaError.GROUP_ID_NOT_FOUND)})

    with pytest.raises(NotFound) as caught:
        describe_group(admin, "ghost")
    assert caught.value.code == "group_not_found"


def test_describe_timeout_is_a_504() -> None:
    admin = FakeGroupAdmin(descriptions={"g": TimeoutError()})

    with pytest.raises(KafkaTimeout):
        describe_group(admin, "g")


# --- resolve_targets ---------------------------------------------------------------------------


def test_resolve_targets_earliest_and_latest_cover_all_partitions() -> None:
    admin = FakeGroupAdmin(
        topics={"orders": 3},
        earliest={("orders", 0): 0, ("orders", 1): 5, ("orders", 2): 2},
        latest={("orders", 0): 10, ("orders", 1): 11, ("orders", 2): 12},
    )

    earliest = resolve_targets(admin, "orders", "earliest", None)
    latest = resolve_targets(admin, "orders", "latest", None)

    assert [(tp.partition, tp.offset) for tp in earliest] == [(0, 0), (1, 5), (2, 2)]
    assert [(tp.partition, tp.offset) for tp in latest] == [(0, 10), (1, 11), (2, 12)]
    assert {tp.topic for tp in earliest} == {"orders"}


def two_partition_admin(by_time: dict[tuple[str, int], int]) -> FakeGroupAdmin:
    return FakeGroupAdmin(
        topics={"orders": 2},
        by_time=by_time,
        latest={("orders", 0): 10, ("orders", 1): 8},
    )


def test_resolve_targets_timestamp_minus_one_falls_back_to_latest() -> None:
    admin = two_partition_admin(
        {("orders", 0): 3}
    )  # partition 1 has nothing at/after the timestamp → -1

    targets = resolve_targets(admin, "orders", "timestamp", 1_700_000_000_000)

    assert [(tp.partition, tp.offset) for tp in targets] == [(0, 3), (1, 8)]


def test_resolve_targets_asks_the_broker_for_the_requested_timestamp() -> None:
    admin = two_partition_admin(
        {("orders", 0): 3}
    )  # partition 1 falls back to latest, asked without a timestamp

    resolve_targets(admin, "orders", "timestamp", 1_700_000_000_000)

    assert admin.spec_calls == [
        ("orders", 0, "TimestampSpec", 1_700_000_000_000),
        ("orders", 1, "TimestampSpec", 1_700_000_000_000),
        ("orders", 1, "LatestSpec", None),
    ]


def test_resolve_targets_timestamp_before_the_first_message_resolves_to_offset_zero() -> None:
    # Offset 0 is a real answer (the timestamp is before the first message), not "past the end".
    admin = two_partition_admin({("orders", 0): 0, ("orders", 1): 4})

    targets = resolve_targets(admin, "orders", "timestamp", 1_700_000_000_000)

    assert [(tp.partition, tp.offset) for tp in targets] == [(0, 0), (1, 4)]


def test_resolve_targets_accepts_timestamp_zero() -> None:
    admin = FakeGroupAdmin(topics={"orders": 1}, by_time={("orders", 0): 0})

    targets = resolve_targets(admin, "orders", "timestamp", 0)

    assert [(tp.partition, tp.offset) for tp in targets] == [(0, 0)]


def test_resolve_targets_timestamp_requires_a_non_negative_timestamp() -> None:
    admin = FakeGroupAdmin(topics={"orders": 1})

    for bad in (None, -5):
        with pytest.raises(ValidationFailed) as caught:
            resolve_targets(admin, "orders", "timestamp", bad)
        assert caught.value.field == "timestamp"


def test_resolve_targets_unknown_topic_is_not_found() -> None:
    with pytest.raises(NotFound) as caught:
        resolve_targets(FakeGroupAdmin(), "ghost", "latest", None)
    assert caught.value.code == "topic_not_found"


def test_resolve_targets_looks_the_topic_up_by_name_not_in_the_full_listing() -> None:
    admin = FakeGroupAdmin(topics={"orders": 2})

    with pytest.raises(NotFound):
        resolve_targets(admin, "ghost", "latest", None)

    assert [call["topic"] for call in admin.list_topics_calls] == ["ghost"]


def test_resolve_targets_unresolvable_offset_is_an_error_not_a_bogus_reset() -> None:
    admin = FakeGroupAdmin(topics={"orders": 1})  # no latest known → broker answers -1

    with pytest.raises(BrokerError):
        resolve_targets(admin, "orders", "latest", None)


def test_resolve_targets_surfaces_a_per_partition_offset_failure() -> None:
    admin = FakeGroupAdmin(topics={"orders": 1}, latest={("orders", 0): 5})
    admin.list_offsets_errors[("orders", 0)] = kafka_exc(KafkaError._TRANSPORT)

    with pytest.raises(BrokerError):
        resolve_targets(admin, "orders", "latest", None)


# --- reset -------------------------------------------------------------------------------------


def empty_group_admin(**kwargs) -> FakeGroupAdmin:
    defaults = {
        "descriptions": {"g": group_description("g", "EMPTY")},
        "committed": {"g": committed_at(2)},
        "topics": {"orders": 2},
        "latest": {("orders", 0): 10, ("orders", 1): 6},
        "earliest": {("orders", 0): 0, ("orders", 1): 1},
    }
    return FakeGroupAdmin(**{**defaults, **kwargs})


def test_reset_to_latest_alters_and_returns_new_offsets_with_lag() -> None:
    admin = empty_group_admin()

    result = reset_offsets(admin, "g", "orders", "latest", None)

    assert admin.alter_calls == [("g", [("orders", 0, 10), ("orders", 1, 6)])]
    assert result == [
        Offset("orders", 0, committed=10, end=10, lag=0),
        Offset("orders", 1, committed=6, end=6, lag=0),
    ]


def test_reset_to_earliest_leaves_the_rest_as_lag() -> None:
    admin = empty_group_admin()

    result = reset_offsets(admin, "g", "orders", "earliest", None)

    assert admin.alter_calls == [("g", [("orders", 0, 0), ("orders", 1, 1)])]
    assert [v.lag for v in result] == [10, 5]


def test_reset_timestamp_minus_one_falls_back_to_latest() -> None:
    admin = empty_group_admin()

    reset_offsets(admin, "g", "orders", "timestamp", 5)

    assert admin.alter_calls == [("g", [("orders", 0, 10), ("orders", 1, 6)])]


@pytest.mark.parametrize("state", ["STABLE", "PREPARING_REBALANCING", "COMPLETING_REBALANCING"])
def test_reset_of_an_active_group_is_refused_before_anything_is_altered(state: str) -> None:
    admin = empty_group_admin(descriptions={"g": group_description("g", state)})

    with pytest.raises(Conflict) as caught:
        reset_offsets(admin, "g", "orders", "latest", None)

    assert caught.value.code == "group_not_empty"
    assert admin.alter_calls == []


def test_reset_of_an_unknown_group_is_not_found() -> None:
    admin = empty_group_admin(descriptions={})

    with pytest.raises(NotFound) as caught:
        reset_offsets(admin, "g", "orders", "latest", None)
    assert caught.value.code == "group_not_found"
    assert admin.alter_calls == []


@pytest.mark.parametrize(
    "code",
    [
        KafkaError.UNKNOWN_MEMBER_ID,
        KafkaError.NON_EMPTY_GROUP,
        KafkaError.ILLEGAL_GENERATION,
        KafkaError.REBALANCE_IN_PROGRESS,
        KafkaError.GROUP_SUBSCRIBED_TO_TOPIC,
    ],
)
def test_reset_broker_rejection_for_a_group_that_became_active_is_409(code: int) -> None:
    # The group was EMPTY when described but a consumer joined before the alter landed.
    admin = empty_group_admin()
    admin.alter_partition_error = KafkaError(code, "group is active")

    with pytest.raises(Conflict) as caught:
        reset_offsets(admin, "g", "orders", "latest", None)
    assert caught.value.code == "group_not_empty"


def test_reset_whole_call_rejection_is_409_too() -> None:
    admin = empty_group_admin()
    admin.alter_error = kafka_exc(KafkaError.UNKNOWN_MEMBER_ID)

    with pytest.raises(Conflict) as caught:
        reset_offsets(admin, "g", "orders", "latest", None)
    assert caught.value.code == "group_not_empty"


def test_reset_other_partition_errors_keep_their_mapping() -> None:
    admin = empty_group_admin()
    admin.alter_partition_error = KafkaError(KafkaError.TOPIC_AUTHORIZATION_FAILED, "denied")

    with pytest.raises(Exception) as caught:
        reset_offsets(admin, "g", "orders", "latest", None)
    assert caught.value.code == "authorization_failed"  # type: ignore[attr-defined]


def test_reset_timestamp_without_a_timestamp_is_422_and_alters_nothing() -> None:
    admin = empty_group_admin()

    with pytest.raises(ValidationFailed):
        reset_offsets(admin, "g", "orders", "timestamp", None)
    assert admin.alter_calls == []


def test_reset_reports_success_when_the_trailing_end_offset_read_fails() -> None:
    admin = empty_group_admin()
    admin.list_offsets_errors = {}
    calls = {"n": 0}
    original = admin.list_offsets

    def flaky(specs, **kwargs):
        calls["n"] += 1
        if calls["n"] > 1:  # the resolve succeeds; the read after the commit fails
            raise kafka_exc(KafkaError._TRANSPORT)
        return original(specs, **kwargs)

    admin.list_offsets = flaky  # type: ignore[method-assign]

    result = reset_offsets(admin, "g", "orders", "latest", None)

    assert admin.alter_calls == [("g", [("orders", 0, 10), ("orders", 1, 6)])]
    assert result == [
        Offset("orders", 0, committed=10, end=None, lag=None),
        Offset("orders", 1, committed=6, end=None, lag=None),
    ]


# --- precise resets ----------------------------------------------------------------------------


def precise_admin(**kwargs) -> FakeGroupAdmin:
    defaults = {
        "descriptions": {"g": group_description("g", "EMPTY")},
        "committed": {"g": {("orders", 0): 500, ("orders", 1): 40, ("orders", 2): 7}},
        "topics": {"orders": 3},
        "latest": {("orders", 0): 900, ("orders", 1): 50, ("orders", 2): 9},
        "earliest": {("orders", 0): 100, ("orders", 1): 0, ("orders", 2): 0},
    }
    return FakeGroupAdmin(**{**defaults, **kwargs})


def test_to_offset_on_one_partition_commits_only_that_partition() -> None:
    admin = precise_admin()

    result = reset_offsets(admin, "g", "orders", "to_offset", None, offsets={1: 45})

    assert admin.alter_calls == [("g", [("orders", 1, 45)])]
    assert result == [Offset("orders", 1, committed=45, end=50, lag=5)]


def test_to_offset_outside_the_log_is_clamped_and_flagged() -> None:
    admin = precise_admin()

    targets = preview_reset(admin, "g", "orders", "to_offset", None, offsets={0: 5, 1: 99, 2: 8})

    assert targets == [
        ResetTarget("orders", 0, current=500, target=100, clamped=True),
        ResetTarget("orders", 1, current=40, target=50, clamped=True),
        ResetTarget("orders", 2, current=7, target=8, clamped=False),
    ]
    assert admin.alter_calls == []


def test_shift_by_minus_1000_from_500_clamps_to_earliest() -> None:
    admin = precise_admin()

    reset_offsets(admin, "g", "orders", "shift_by", None, partitions=[0], shift=-1000)

    assert admin.alter_calls == [("g", [("orders", 0, 100)])]


def test_shift_by_every_partition_by_default() -> None:
    admin = precise_admin()

    targets = preview_reset(admin, "g", "orders", "shift_by", None, shift=1)

    assert [(t.partition, t.current, t.target, t.clamped) for t in targets] == [
        (0, 500, 501, False),
        (1, 40, 41, False),
        (2, 7, 8, False),
    ]


def test_shift_by_past_the_end_clamps_to_the_end() -> None:
    admin = precise_admin()

    reset_offsets(admin, "g", "orders", "shift_by", None, partitions=[1], shift=2**63 - 1)

    assert admin.alter_calls == [("g", [("orders", 1, 50)])]


def test_shift_by_on_a_partition_without_a_committed_offset_is_422_naming_it() -> None:
    admin = precise_admin(committed={"g": {("orders", 0): 500}})

    with pytest.raises(ValidationFailed) as caught:
        reset_offsets(admin, "g", "orders", "shift_by", None, partitions=[0, 2], shift=-1)

    assert caught.value.field == "partitions"
    assert "2" in caught.value.message
    assert admin.alter_calls == []


def test_unknown_partition_is_422_on_partitions() -> None:
    admin = precise_admin()

    with pytest.raises(ValidationFailed) as caught:
        reset_offsets(admin, "g", "orders", "to_offset", None, offsets={7: 1})

    assert caught.value.field == "partitions"
    assert "7" in caught.value.message
    assert admin.alter_calls == []


def test_simple_strategies_can_target_a_subset() -> None:
    admin = precise_admin()

    reset_offsets(admin, "g", "orders", "earliest", None, partitions=[2, 0])

    assert admin.alter_calls == [("g", [("orders", 0, 100), ("orders", 2, 0)])]


def test_shift_by_from_a_committed_offset_of_zero() -> None:
    admin = precise_admin(committed={"g": {("orders", 1): 0}})

    targets = preview_reset(admin, "g", "orders", "shift_by", None, partitions=[1], shift=1)

    assert targets == [ResetTarget("orders", 1, current=0, target=1, clamped=False)]


def test_shift_by_ignores_the_groups_commits_on_other_topics() -> None:
    # "payments" sorts after "orders", so a leaked commit would overwrite partition 0's.
    admin = precise_admin(committed={"g": {("orders", 0): 500, ("payments", 0): 3}})

    targets = preview_reset(admin, "g", "orders", "shift_by", None, partitions=[0], shift=1)

    assert targets == [ResetTarget("orders", 0, current=500, target=501, clamped=False)]


def test_offsets_only_choose_the_partitions_of_a_to_offset_reset() -> None:
    admin = precise_admin()

    targets = preview_reset(admin, "g", "orders", "earliest", None, partitions=[0], offsets={1: 45})

    assert targets == [ResetTarget("orders", 0, current=500, target=100, clamped=False)]


def test_reset_accepts_timestamp_zero() -> None:
    admin = precise_admin(by_time={("orders", 0): 0})

    targets = preview_reset(admin, "g", "orders", "timestamp", 0, partitions=[0])

    assert targets == [ResetTarget("orders", 0, current=500, target=0, clamped=False)]


def test_preview_of_an_active_group_is_409() -> None:
    admin = precise_admin(descriptions={"g": group_description("g", "STABLE")})

    with pytest.raises(Conflict) as caught:
        preview_reset(admin, "g", "orders", "latest", None)
    assert caught.value.code == "group_not_empty"


@pytest.mark.parametrize(
    ("strategy", "kwargs", "field"),
    [
        ("timestamp", {}, "timestamp"),
        ("to_offset", {"offsets": {7: 1}}, "partitions"),
        ("latest", {"partitions": [5]}, "partitions"),
        ("shift_by", {}, "shift"),
    ],
)
def test_request_errors_come_before_the_group_state_check(
    strategy: str, kwargs: dict, field: str
) -> None:
    admin = precise_admin(descriptions={"g": group_description("g", "STABLE")})

    with pytest.raises(ValidationFailed) as caught:
        preview_reset(admin, "g", "orders", strategy, None, **kwargs)  # type: ignore[arg-type]
    assert caught.value.field == field


@pytest.mark.parametrize("offsets", [None, {}])
def test_to_offset_without_offsets_is_422_before_the_group_state_check(offsets) -> None:
    admin = precise_admin(descriptions={"g": group_description("g", "STABLE")})

    with pytest.raises(ValidationFailed) as caught:
        preview_reset(admin, "g", "orders", "to_offset", None, offsets=offsets)
    assert caught.value.field == "partitions"
    assert "needs an offset" in caught.value.message
    assert admin.alter_calls == []


def test_shift_by_without_a_shift_is_422_with_its_message() -> None:
    admin = precise_admin()

    with pytest.raises(ValidationFailed) as caught:
        preview_reset(admin, "g", "orders", "shift_by", None)
    assert caught.value.field == "shift"
    assert caught.value.message == "shift: required for shift_by"


def test_preview_reports_uncommitted_partitions_as_current_none() -> None:
    admin = precise_admin(committed={"g": {}})

    targets = preview_reset(admin, "g", "orders", "latest", None, partitions=[1])

    assert targets == [ResetTarget("orders", 1, current=None, target=50, clamped=False)]


# --- create ------------------------------------------------------------------------------------


def test_create_commits_the_chosen_start_for_every_partition() -> None:
    admin = FakeGroupAdmin(
        topics={"orders": 2},
        earliest={("orders", 0): 0, ("orders", 1): 3},
        latest={("orders", 0): 10, ("orders", 1): 8},
    )

    create_group(admin, "fresh", "orders", "earliest")
    create_group(admin, "other", "orders", "latest")

    assert admin.alter_calls == [
        ("fresh", [("orders", 0, 0), ("orders", 1, 3)]),
        ("other", [("orders", 0, 10), ("orders", 1, 8)]),
    ]


@pytest.mark.parametrize("state", ["EMPTY", "STABLE", "PREPARING_REBALANCING"])
def test_create_on_an_existing_group_is_409(state: str) -> None:
    admin = FakeGroupAdmin(
        descriptions={"g": group_description("g", state)},
        topics={"orders": 1},
        latest={("orders", 0): 1},
    )

    with pytest.raises(Conflict) as caught:
        create_group(admin, "g", "orders", "latest")
    assert caught.value.code == "group_exists"
    assert admin.alter_calls == []


def test_create_with_committed_offsets_but_a_dead_state_is_409() -> None:
    admin = FakeGroupAdmin(
        committed={"g": committed_at(3, 1)}, topics={"orders": 1}, latest={("orders", 0): 9}
    )

    with pytest.raises(Conflict) as caught:
        create_group(admin, "g", "orders", "latest")
    assert caught.value.code == "group_exists"
    assert admin.alter_calls == []


def test_create_does_not_swallow_other_not_found_errors() -> None:
    admin = FakeGroupAdmin(
        descriptions={"g": kafka_exc(KafkaError.UNKNOWN_TOPIC_OR_PART)},
        topics={"orders": 1},
        latest={("orders", 0): 4},
    )

    with pytest.raises(NotFound) as caught:
        create_group(admin, "g", "orders", "latest")
    assert caught.value.code == "topic_not_found"
    assert admin.alter_calls == []


def test_create_treats_group_id_not_found_as_absent() -> None:
    admin = FakeGroupAdmin(
        descriptions={"g": kafka_exc(KafkaError.GROUP_ID_NOT_FOUND)},
        topics={"orders": 1},
        latest={("orders", 0): 4},
    )

    create_group(admin, "g", "orders", "latest")

    assert admin.alter_calls == [("g", [("orders", 0, 4)])]


def test_create_on_an_unknown_topic_is_404_and_alters_nothing() -> None:
    admin = FakeGroupAdmin()

    with pytest.raises(NotFound) as caught:
        create_group(admin, "g", "ghost", "latest")
    assert caught.value.code == "topic_not_found"
    assert admin.alter_calls == []


def test_create_losing_a_race_to_a_joining_consumer_is_409_group_not_empty() -> None:
    admin = FakeGroupAdmin(topics={"orders": 1}, latest={("orders", 0): 4})
    admin.alter_partition_error = KafkaError(KafkaError.UNKNOWN_MEMBER_ID, "active")

    with pytest.raises(Conflict) as caught:
        create_group(admin, "g", "orders", "latest")
    assert caught.value.code == "group_not_empty"


# --- delete ------------------------------------------------------------------------------------


def test_delete_an_empty_group() -> None:
    admin = FakeGroupAdmin(descriptions={"g": group_description("g", "EMPTY")})

    delete_group(admin, "g")

    assert admin.delete_calls == [["g"]]


@pytest.mark.parametrize("state", ["STABLE", "PREPARING_REBALANCING", "COMPLETING_REBALANCING"])
def test_delete_of_an_active_group_is_409_and_deletes_nothing(state: str) -> None:
    admin = FakeGroupAdmin(descriptions={"g": group_description("g", state)})

    with pytest.raises(Conflict) as caught:
        delete_group(admin, "g")
    assert caught.value.code == "group_not_empty"
    assert admin.delete_calls == []


def test_delete_of_an_unknown_group_is_404() -> None:
    admin = FakeGroupAdmin()

    with pytest.raises(NotFound):
        delete_group(admin, "ghost")
    assert admin.delete_calls == []


def test_delete_broker_rejection_for_a_group_that_became_active_is_409() -> None:
    for code in (KafkaError.NON_EMPTY_GROUP, KafkaError.UNKNOWN_MEMBER_ID):
        admin = FakeGroupAdmin(descriptions={"g": group_description("g", "EMPTY")})
        admin.delete_error = kafka_exc(code)

        with pytest.raises(Conflict) as caught:
            delete_group(admin, "g")
        assert caught.value.code == "group_not_empty"


def test_every_admin_call_carries_the_request_timeout() -> None:
    admin = empty_group_admin()

    reset_offsets(admin, "g", "orders", "latest", None)
    delete_group(admin, "g")

    assert admin.kwargs_seen
    assert all(kw == {"request_timeout": 10.0} for kw in admin.kwargs_seen)


@pytest.mark.parametrize(
    "call",
    [
        pytest.param(lambda admin: list_groups(admin, timeout=3.0), id="list_groups"),
        pytest.param(lambda admin: describe_group(admin, "g", timeout=3.0), id="describe_group"),
        pytest.param(
            lambda admin: preview_reset(admin, "g", "orders", "earliest", None, timeout=3.0),
            id="preview_reset-earliest",
        ),
        pytest.param(
            lambda admin: preview_reset(admin, "g", "orders", "timestamp", 5, timeout=3.0),
            id="preview_reset-timestamp",
        ),
        pytest.param(
            lambda admin: preview_reset(
                admin, "g", "orders", "to_offset", None, timeout=3.0, offsets={1: 45}
            ),
            id="preview_reset-to_offset",
        ),
        pytest.param(
            lambda admin: preview_reset(
                admin, "g", "orders", "shift_by", None, timeout=3.0, shift=1
            ),
            id="preview_reset-shift_by",
        ),
        pytest.param(
            lambda admin: reset_offsets(admin, "g", "orders", "latest", None, timeout=3.0),
            id="reset_offsets-latest",
        ),
        pytest.param(
            lambda admin: create_group(admin, "fresh", "orders", "earliest", timeout=3.0),
            id="create_group",
        ),
        pytest.param(lambda admin: delete_group(admin, "g", timeout=3.0), id="delete_group"),
    ],
)
def test_service_call_passes_the_callers_timeout_everywhere(call) -> None:
    # Without a timeout a dead broker would block the request thread instead of failing.
    admin = precise_admin(
        listings=[group_listing("g")],
        by_time={("orders", 0): 3},  # partition 1 falls back to latest
    )

    call(admin)

    assert admin.kwargs_seen and admin.result_timeouts
    assert all(kw == {"request_timeout": 3.0} for kw in admin.kwargs_seen)
    assert all(c["timeout"] == 3.0 for c in admin.list_topics_calls)
    assert all(timeout == 3.0 for timeout in admin.result_timeouts)


# --- coordinator flux --------------------------------------------------------------------------


@pytest.fixture
def fast_retries(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("kafka_web.services.groups.RETRY_DELAY_S", 0.0)


@pytest.mark.parametrize(
    "code",
    [
        KafkaError.NOT_COORDINATOR,
        KafkaError.COORDINATOR_NOT_AVAILABLE,
        KafkaError.COORDINATOR_LOAD_IN_PROGRESS,
    ],
)
@pytest.mark.usefixtures("fast_retries")
def test_describe_retries_while_the_group_coordinator_is_moving(code: int) -> None:
    admin = empty_group_admin()
    admin.describe_failures = [kafka_exc(code), kafka_exc(code)]

    assert describe_group(admin, "g").state == "empty"
    assert admin.describe_calls == 3


@pytest.mark.usefixtures("fast_retries")
def test_committed_offsets_and_alter_retry_too() -> None:
    admin = empty_group_admin()
    admin.list_offset_failures = [kafka_exc(KafkaError.NOT_COORDINATOR)]
    admin.alter_failures = [kafka_exc(KafkaError.COORDINATOR_NOT_AVAILABLE)]

    assert describe_group(admin, "g").offsets[0].committed == 2
    reset_offsets(admin, "g", "orders", "latest", None)

    assert len(admin.alter_calls) == 2  # the failed attempt and the one that landed


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> FakeClock:
    """The group service's clock; its retry sleeps move it instead of waiting."""
    clock = FakeClock()

    def sleep(seconds: float) -> None:
        clock.now += seconds

    monkeypatch.setattr(
        "kafka_web.services.groups.time", SimpleNamespace(monotonic=clock, sleep=sleep)
    )
    return clock


class SlowCoordinatorAdmin(FakeGroupAdmin):
    """Each describe spends `took` seconds of `clock`, at most its own timeout, then fails as a
    moving coordinator does."""

    def __init__(self, clock: FakeClock, took: float) -> None:
        super().__init__()
        self.clock = clock
        self.took = took

    def describe_consumer_groups(self, group_ids: list[str], **kwargs: Any):
        self.clock.now += min(self.took, kwargs["request_timeout"])
        self.describe_failures = [kafka_exc(KafkaError.NOT_COORDINATOR)]
        return super().describe_consumer_groups(group_ids, **kwargs)


def test_a_coordinator_that_never_settles_gives_up_within_the_timeout(clock: FakeClock) -> None:
    admin = empty_group_admin()
    admin.describe_failures = [kafka_exc(KafkaError.NOT_COORDINATOR)] * 1000
    started = clock.now

    with pytest.raises(BrokerError):
        describe_group(admin, "g", timeout=1.0)
    assert 1 < admin.describe_calls < 1000
    assert clock.now - started <= 1.0


@pytest.mark.parametrize("took", [4.0, 9.5])
def test_coordinator_retries_share_one_timeout(clock: FakeClock, took: float) -> None:
    # Each retry gets only the time left, so a slow coordinator can't stretch a 10 s call to 20 s.
    admin = SlowCoordinatorAdmin(clock, took)
    started = clock.now

    with pytest.raises(BrokerError):
        describe_group(admin, "g", timeout=10.0)

    assert clock.now - started <= 10.0
    timeouts = [kwargs["request_timeout"] for kwargs in admin.kwargs_seen]
    assert len(timeouts) > 1 and timeouts[0] == 10.0
    assert all(later < earlier for earlier, later in pairwise(timeouts))
    assert admin.result_timeouts == timeouts


@pytest.mark.usefixtures("fast_retries")
def test_other_failures_are_not_retried() -> None:
    admin = empty_group_admin()
    admin.describe_failures = [kafka_exc(KafkaError.GROUP_AUTHORIZATION_FAILED)]

    with pytest.raises(Forbidden):
        describe_group(admin, "g")
    assert admin.describe_calls == 1


# --- cluster-wide lag overview ----------------------------------------------------------------


def overview_admin(**extra: Any) -> FakeGroupAdmin:
    """billing and audit read orders and payments; idle commits nothing."""
    return FakeGroupAdmin(
        listings=[
            group_listing("billing", "STABLE", "CONSUMER"),
            group_listing("audit", "STABLE", "CONSUMER"),
            group_listing("idle", "EMPTY", "CLASSIC"),
        ],
        descriptions={
            "billing": group_description(
                "billing", "STABLE", members=[member("m1", "c", "/h", [("orders", 0)])]
            ),
            "audit": group_description("audit", "STABLE"),
            "idle": group_description("idle"),
        },
        committed={
            "billing": {("orders", 0): 3, ("orders", 1): 8, ("payments", 0): 0},
            "audit": {("orders", 0): 10},
        },
        latest={("orders", 0): 10, ("orders", 1): 6, ("payments", 0): 4},
        **extra,
    )


def test_overview_batches_one_describe_and_one_list_offsets() -> None:
    admin = overview_admin()

    result = lag_overview(admin)

    assert admin.describe_calls == 1
    assert admin.list_offsets_calls == 1
    assert sorted(admin.spec_calls) == [
        ("orders", 0, "LatestSpec", None),
        ("orders", 1, "LatestSpec", None),
        ("payments", 0, "LatestSpec", None),
    ]
    assert (result.total_groups, result.included_groups, result.truncated) == (3, 3, False)
    by_id = {g.group_id: g for g in result.groups}
    assert [g.group_id for g in result.groups] == ["audit", "billing", "idle"]
    billing = by_id["billing"]
    assert billing.state == "stable"
    assert billing.members == 1
    assert billing.total_lag == 7 + 4  # orders/1 is ahead of the end: clamped to 0
    assert billing.topics == [TopicLag("orders", 2, 7, 0), TopicLag("payments", 1, 4, 0)]
    assert by_id["audit"].total_lag == 0
    assert by_id["audit"].members == 0


def test_overview_captured_at_is_the_wall_clock_after_the_end_offsets() -> None:
    from datetime import UTC, datetime

    moment = datetime(2026, 12, 7, 10, 15, 2, tzinfo=UTC)

    assert lag_overview(overview_admin(), wall_clock=lambda: moment).captured_at == moment


def test_overview_empty_group_has_null_total_and_no_topics() -> None:
    idle = next(g for g in lag_overview(overview_admin()).groups if g.group_id == "idle")

    assert idle == GroupLag("idle", "empty", 0, None, 0, None, [], [])


def test_overview_failing_group_carries_error_while_others_complete() -> None:
    admin = overview_admin()
    admin.committed_errors["audit"] = kafka_exc(KafkaError.GROUP_AUTHORIZATION_FAILED, "denied")

    by_id = {g.group_id: g for g in lag_overview(admin).groups}

    assert by_id["audit"].error is not None
    assert by_id["audit"].error.code == "authorization_failed"
    assert (by_id["audit"].total_lag, by_id["audit"].topics) == (None, [])
    assert by_id["billing"].error is None
    assert by_id["billing"].total_lag == 11


def test_overview_retries_a_group_whose_coordinator_is_moving() -> None:
    admin = overview_admin()
    admin.list_offset_failures.append(kafka_exc(KafkaError.NOT_COORDINATOR))

    by_id = {g.group_id: g for g in lag_overview(admin).groups}

    assert all(g.error is None for g in by_id.values())
    assert by_id["billing"].total_lag == 11


def test_overview_deleted_topic_partitions_are_unknown() -> None:
    admin = overview_admin()
    admin.list_offsets_errors[("payments", 0)] = kafka_exc(KafkaError.UNKNOWN_TOPIC_OR_PART)
    del admin.latest[("orders", 1)]  # the broker answers -1: no end offset

    billing = next(g for g in lag_overview(admin).groups if g.group_id == "billing")

    assert billing.total_lag == 7
    assert billing.unknown_partitions == 2
    assert billing.topics == [TopicLag("orders", 2, 7, 1), TopicLag("payments", 1, None, 1)]


def test_overview_failed_describe_leaves_members_unknown() -> None:
    admin = overview_admin()
    admin.descriptions["billing"] = kafka_exc(KafkaError.GROUP_AUTHORIZATION_FAILED)

    by_id = {g.group_id: g for g in lag_overview(admin).groups}

    assert by_id["billing"].members is None
    assert by_id["billing"].total_lag == 11


def many_groups(count: int) -> FakeGroupAdmin:
    ids = [f"g{i:04d}" for i in range(count)]
    return FakeGroupAdmin(
        listings=[group_listing(g) for g in ids],
        descriptions={g: group_description(g) for g in ids},
        committed={g: {("t", 0): 1} for g in ids},
        latest={("t", 0): 5},
    )


def test_overview_caps_at_500_groups_by_sorted_id() -> None:
    admin = many_groups(501)

    result = lag_overview(admin)

    assert (result.total_groups, result.included_groups, result.truncated) == (501, 500, True)
    assert [g.group_id for g in result.groups] == [f"g{i:04d}" for i in range(500)]
    assert admin.describe_calls == 1


def test_overview_refuses_over_the_cap_when_asked() -> None:
    admin = many_groups(3)

    with pytest.raises(ValidationFailed) as error:
        lag_overview(admin, max_groups=2, refuse_over_cap=True)

    assert (error.value.code, error.value.field) == ("too_many_groups", "filter")
    assert admin.describe_calls == 0


def test_overview_filter_applies_before_the_cap() -> None:
    result = lag_overview(many_groups(30), "g002", max_groups=5)

    assert (result.total_groups, result.truncated) == (10, True)
    assert [g.group_id for g in result.groups][:2] == ["g0020", "g0021"]


def test_overview_never_has_more_than_20_offset_requests_in_flight() -> None:
    admin = many_groups(100)
    admin.offsets_delay = 0.005

    result = lag_overview(admin)

    assert all(g.error is None and g.total_lag == 4 for g in result.groups)
    assert 1 < admin.max_in_flight <= MAX_IN_FLIGHT


def test_overview_marks_groups_still_pending_at_the_deadline_as_timed_out() -> None:
    admin = many_groups(25)
    clock = FakeClock()
    original = admin.list_consumer_group_offsets
    issued: list[str] = []

    def issue(requests: list, **kwargs: Any):
        issued.extend(r.group_id for r in requests)
        if len(issued) == MAX_IN_FLIGHT:
            clock.now += 31  # past the 30 s deadline once the first wave is out
        return original(requests, **kwargs)

    admin.list_consumer_group_offsets = issue  # type: ignore[method-assign]

    result = lag_overview(admin, clock=clock)

    done, pending = result.groups[:MAX_IN_FLIGHT], result.groups[MAX_IN_FLIGHT:]
    assert all(g.error is None and g.total_lag == 4 for g in done)
    assert [g.error.code for g in pending if g.error] == ["kafka_timeout"] * 5
    assert all(g.total_lag is None for g in pending)


def test_overview_partition_level_commit_error_fails_only_that_group() -> None:
    admin = overview_admin()
    original = admin.list_consumer_group_offsets

    def with_partition_error(requests: list, **kwargs: Any):
        out = original(requests, **kwargs)
        for group_id, future in out.items():
            if group_id == "audit":
                for tp in future.result().topic_partitions:
                    tp.error = KafkaError(KafkaError.GROUP_AUTHORIZATION_FAILED)
        return out

    admin.list_consumer_group_offsets = with_partition_error  # type: ignore[method-assign]

    by_id = {g.group_id: g for g in lag_overview(admin).groups}

    assert by_id["audit"].error is not None
    assert by_id["audit"].total_lag is None
    assert by_id["billing"].total_lag == 11


def test_overview_request_that_cannot_be_sent_is_that_groups_error() -> None:
    admin = overview_admin()

    def refuse(requests: list, **kwargs: Any):
        raise kafka_exc(KafkaError.GROUP_AUTHORIZATION_FAILED, "denied")

    admin.list_consumer_group_offsets = refuse  # type: ignore[method-assign]

    result = lag_overview(admin)

    assert [g.error.code for g in result.groups if g.error] == ["authorization_failed"] * 3
    assert all(g.total_lag is None for g in result.groups)


def test_overview_cancels_requests_still_in_flight_at_the_deadline() -> None:
    admin = many_groups(3)
    clock = FakeClock()
    original = admin.list_consumer_group_offsets
    stuck: list[Future] = []

    def issue(requests: list, **kwargs: Any):
        out = original(requests, **kwargs)
        if out.keys() != {"g0000"}:  # g0000 answers; the others never do
            future: Future = Future()
            stuck.append(future)
            out = {group_id: future for group_id in out}
        clock.now += 31  # the deadline passes while the requests are outstanding
        return out

    admin.list_consumer_group_offsets = issue  # type: ignore[method-assign]

    result = lag_overview(admin, clock=clock)

    assert [g.group_id for g in result.groups if g.error] == ["g0001", "g0002"]
    assert all(g.error.code == "kafka_timeout" for g in result.groups if g.error)
    assert all(future.cancelled() for future in stuck)


def test_overview_failed_describe_call_leaves_every_member_count_unknown() -> None:
    admin = overview_admin()

    def refuse(group_ids: list[str], **kwargs: Any):
        raise kafka_exc(KafkaError.GROUP_AUTHORIZATION_FAILED)

    admin.describe_consumer_groups = refuse  # type: ignore[method-assign]

    result = lag_overview(admin)

    assert [g.members for g in result.groups] == [None, None, None]
    assert next(g for g in result.groups if g.group_id == "billing").total_lag == 11
