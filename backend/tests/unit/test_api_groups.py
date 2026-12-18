from collections.abc import Callable, Iterator
from typing import Any

import pytest
from confluent_kafka import KafkaError
from fastapi.testclient import TestClient

from kafka_web.api.app import create_app
from kafka_web.config.store import ClusterStore
from kafka_web.kafka.registry import ConnectionRegistry
from tests.fakes import (
    FakeGroupAdmin,
    Fakes,
    group_description,
    group_listing,
    kafka_exc,
    member,
)

LOCAL = "http://127.0.0.1:8000"
GROUPS = "/api/clusters/dev/groups"


class Harness:
    def __init__(self, client: TestClient, registry: ConnectionRegistry, admin: FakeGroupAdmin):
        self.client = client
        self.registry = registry
        self.admin = admin


@pytest.fixture
def harness(dev_prd_store: ClusterStore) -> Iterator[Harness]:
    store = dev_prd_store
    admin = FakeGroupAdmin(
        listings=[
            group_listing("billing", "STABLE", "CONSUMER"),
            group_listing("audit", "EMPTY", "CLASSIC"),
            group_listing("Billing-batch", "EMPTY", "CLASSIC"),
        ],
        descriptions={
            "billing": group_description(
                "billing",
                "STABLE",
                type="CONSUMER",
                members=[member("m1", "svc", "/10.1.1.1", [("orders", 0)])],
            ),
            "audit": group_description("audit", "EMPTY"),
        },
        committed={"billing": {("orders", 0): 3}, "audit": {("orders", 0): 1, ("orders", 1): 1}},
        topics={"orders": 2},
        latest={("orders", 0): 10, ("orders", 1): 6},
        earliest={("orders", 0): 0, ("orders", 1): 0},
    )
    registry = ConnectionRegistry(
        store, admin_factory=lambda conf: admin, producer_factory=Fakes().producer
    )
    with TestClient(create_app(store=store, registry=registry), base_url=LOCAL) as client:
        yield Harness(client, registry, admin)


# --- reads -------------------------------------------------------------------------------------


def test_list_groups_sorted_and_filtered(harness: Harness) -> None:
    everything = harness.client.get(GROUPS)
    filtered = harness.client.get(GROUPS, params={"filter": "BILLING"})

    assert everything.status_code == 200
    assert [g["group_id"] for g in everything.json()["groups"]] == [
        "Billing-batch",
        "audit",
        "billing",
    ]
    assert filtered.json()["groups"] == [
        {"group_id": "Billing-batch", "state": "empty", "type": "classic", "is_simple": False},
        {"group_id": "billing", "state": "stable", "type": "consumer", "is_simple": False},
    ]


def test_describe_group_with_members_and_lag(harness: Harness) -> None:
    response = harness.client.get(f"{GROUPS}/billing")

    assert response.status_code == 200
    assert response.json() == {
        "group_id": "billing",
        "state": "stable",
        "type": "consumer",
        "members": [
            {
                "member_id": "m1",
                "client_id": "svc",
                "host": "/10.1.1.1",
                "assignments": [{"topic": "orders", "partition": 0}],
            }
        ],
        "offsets": [{"topic": "orders", "partition": 0, "committed": 3, "end": 10, "lag": 7}],
    }


def test_describe_group_with_a_percent_encoded_id(harness: Harness) -> None:
    # Group ids can hold any character; the route gets the decoded id.
    harness.admin.descriptions["billing #1"] = group_description("billing #1", "EMPTY")

    response = harness.client.get(f"{GROUPS}/billing%20%231")

    assert response.status_code == 200
    assert response.json()["group_id"] == "billing #1"


def test_unknown_group_is_404(harness: Harness) -> None:
    response = harness.client.get(f"{GROUPS}/ghost")

    assert response.status_code == 404
    assert response.json()["code"] == "group_not_found"


def test_unknown_cluster_is_404(harness: Harness) -> None:
    for method, path in (
        ("GET", "/api/clusters/nope/groups"),
        ("GET", "/api/clusters/nope/groups/g"),
        ("POST", "/api/clusters/nope/groups"),
    ):
        response = harness.client.request(method, path, json={})
        assert response.status_code == 404
        assert response.json()["code"] == "cluster_not_found"


# --- create ------------------------------------------------------------------------------------


def create(harness: Harness, **body: Any):
    payload = {"group_id": "fresh", "topic": "orders", "start": "earliest", **body}
    return harness.client.post(GROUPS, json=payload)


def test_create_group_is_201_and_commits_the_start(harness: Harness) -> None:
    response = create(harness, start="latest")

    assert response.status_code == 201
    assert response.json() == {"group_id": "fresh"}
    assert harness.admin.alter_calls == [("fresh", [("orders", 0, 10), ("orders", 1, 6)])]


def test_create_existing_group_is_409(harness: Harness) -> None:
    response = create(harness, group_id="audit")

    assert response.status_code == 409
    assert response.json()["code"] == "group_exists"


def test_create_on_unknown_topic_is_404(harness: Harness) -> None:
    response = create(harness, topic="ghost")

    assert response.status_code == 404
    assert response.json()["code"] == "topic_not_found"


@pytest.mark.parametrize(
    "body",
    [
        {"group_id": ""},
        {"start": "timestamp"},
        {"topic": ""},
        {"unexpected": 1},
    ],
)
def test_create_validates_the_body(harness: Harness, body: dict[str, Any]) -> None:
    response = create(harness, **body)

    assert response.status_code == 422
    assert response.json()["code"] == "validation_failed"
    assert harness.admin.alter_calls == []


@pytest.mark.parametrize("group_id", ["a/b", "/", ".", ".."])
def test_create_refuses_a_group_id_the_routes_cannot_address(
    harness: Harness, group_id: str
) -> None:
    # The detail, reset and delete routes take the id as one path segment, so kafka-web could
    # never open or delete such a group again.
    response = create(harness, group_id=group_id)

    assert response.status_code == 422
    assert response.json()["field"] == "group_id"
    assert harness.admin.alter_calls == []


@pytest.mark.parametrize("group_id", ["   ", "\t", " x", "x ", "x\n"])
def test_create_refuses_blank_or_padded_group_ids(harness: Harness, group_id: str) -> None:
    # The UI trims and refuses blank ids; the API agrees instead of creating them.
    response = create(harness, group_id=group_id)

    assert response.status_code == 422
    assert response.json()["field"] == "group_id"
    assert harness.admin.alter_calls == []


@pytest.mark.parametrize("group_id", ["team-a.b_c", "...", ".hidden", "a..b", "billing #1"])
def test_create_accepts_dots_inside_a_group_id(harness: Harness, group_id: str) -> None:
    response = create(harness, group_id=group_id)

    assert response.status_code == 201
    assert harness.admin.alter_calls[0][0] == group_id


# --- reset -------------------------------------------------------------------------------------


def reset(harness: Harness, group: str = "audit", **body: Any):
    payload = {"topic": "orders", "strategy": "latest", "confirm": group, **body}
    return harness.client.post(f"{GROUPS}/{group}/reset", json=payload)


def test_reset_returns_the_new_offsets(harness: Harness) -> None:
    response = reset(harness)

    assert response.status_code == 200
    assert response.json() == {
        "offsets": [
            {"topic": "orders", "partition": 0, "committed": 10, "end": 10, "lag": 0},
            {"topic": "orders", "partition": 1, "committed": 6, "end": 6, "lag": 0},
        ]
    }
    assert harness.admin.alter_calls == [("audit", [("orders", 0, 10), ("orders", 1, 6)])]


def test_reset_to_a_timestamp(harness: Harness) -> None:
    harness.admin.by_time = {("orders", 0): 4}  # partition 1: nothing after → latest

    response = reset(harness, strategy="timestamp", timestamp=1_700_000_000_000)

    assert response.status_code == 200
    assert harness.admin.alter_calls == [("audit", [("orders", 0, 4), ("orders", 1, 6)])]


def test_reset_timestamp_strategy_needs_a_timestamp(harness: Harness) -> None:
    response = reset(harness, strategy="timestamp")

    assert response.status_code == 422
    assert response.json()["field"] == "timestamp"
    assert harness.admin.alter_calls == []


def test_reset_of_a_stable_group_is_409(harness: Harness) -> None:
    response = reset(harness, group="billing")

    assert response.status_code == 409
    assert response.json()["code"] == "group_not_empty"
    assert harness.admin.alter_calls == []


def test_reset_race_with_a_joining_consumer_is_409_not_502(harness: Harness) -> None:
    harness.admin.alter_partition_error = KafkaError(KafkaError.UNKNOWN_MEMBER_ID, "active")

    response = reset(harness)

    assert response.status_code == 409
    assert response.json()["code"] == "group_not_empty"


def test_reset_of_an_unknown_group_is_404(harness: Harness) -> None:
    response = reset(harness, group="ghost")

    assert response.status_code == 404
    assert response.json()["code"] == "group_not_found"


@pytest.mark.parametrize("confirm", ["wrong", "AUDIT", "", None])
def test_reset_needs_the_group_id_as_confirmation(harness: Harness, confirm: str | None) -> None:
    payload: dict[str, Any] = {"topic": "orders", "strategy": "latest"}
    if confirm is not None:
        payload["confirm"] = confirm

    response = harness.client.post(f"{GROUPS}/audit/reset", json=payload)

    assert response.status_code == 422
    assert response.json() == {
        "code": "confirmation_mismatch",
        "message": "confirm: type 'audit' to confirm this action",
        "field": "confirm",
    }
    assert harness.admin.alter_calls == []


def test_reset_to_offset_on_one_partition(harness: Harness) -> None:
    response = reset(harness, strategy="to_offset", partitions=[{"partition": 1, "offset": 4}])

    assert response.status_code == 200
    assert response.json() == {
        "offsets": [{"topic": "orders", "partition": 1, "committed": 4, "end": 6, "lag": 2}]
    }
    assert harness.admin.alter_calls == [("audit", [("orders", 1, 4)])]


def test_reset_shift_by(harness: Harness) -> None:
    response = reset(harness, strategy="shift_by", shift=2, partitions=[{"partition": 0}])

    assert response.status_code == 200
    assert harness.admin.alter_calls == [("audit", [("orders", 0, 3)])]


def test_preview_returns_resolved_targets_and_commits_nothing(harness: Harness) -> None:
    body = {
        "topic": "orders",
        "strategy": "to_offset",
        "partitions": [{"partition": 0, "offset": 99}, {"partition": 1, "offset": 5}],
    }

    response = harness.client.post(f"{GROUPS}/audit/reset/preview", json=body)

    assert response.status_code == 200
    assert response.json() == {
        "targets": [
            {"topic": "orders", "partition": 0, "current": 1, "target": 10, "clamped": True},
            {"topic": "orders", "partition": 1, "current": 1, "target": 5, "clamped": False},
        ]
    }
    assert harness.admin.alter_calls == []


def test_preview_of_a_stable_group_is_409(harness: Harness) -> None:
    response = harness.client.post(
        f"{GROUPS}/billing/reset/preview", json={"topic": "orders", "strategy": "latest"}
    )

    assert response.status_code == 409
    assert response.json()["code"] == "group_not_empty"


def test_reset_unknown_partition_is_422_on_partitions(harness: Harness) -> None:
    response = reset(harness, strategy="to_offset", partitions=[{"partition": 9, "offset": 1}])

    assert response.status_code == 422
    assert response.json()["field"] == "partitions"
    assert "9" in response.json()["message"]
    assert harness.admin.alter_calls == []


@pytest.mark.parametrize(
    ("body", "field"),
    [
        ({"strategy": "to_offset"}, "partitions"),
        ({"strategy": "to_offset", "partitions": [{"partition": 0}]}, "partitions"),
        ({"strategy": "latest", "partitions": [{"partition": 0, "offset": 1}]}, "partitions"),
        ({"strategy": "latest", "partitions": [{"partition": 0}, {"partition": 0}]}, "partitions"),
        ({"strategy": "latest", "partitions": []}, "partitions"),
        ({"strategy": "shift_by"}, "shift"),
        ({"strategy": "latest", "shift": 1}, "shift"),
        ({"strategy": "shift_by", "shift": 2**63}, "shift"),
        ({"strategy": "timestamp", "timestamp": 2**63}, "timestamp"),
        ({"strategy": "latest", "partitions": [{"partition": 2**31}]}, "partitions.0.partition"),
        ({"strategy": "latest", "partitions": [{"partition": -1}]}, "partitions.0.partition"),
        (
            {"strategy": "to_offset", "partitions": [{"partition": 0, "offset": 2**63}]},
            "partitions.0.offset",
        ),
    ],
)
def test_reset_body_shape_errors_name_the_field(
    harness: Harness, body: dict[str, Any], field: str
) -> None:
    response = reset(harness, **body)

    assert response.status_code == 422
    assert response.json()["field"] == field
    assert harness.admin.alter_calls == []


def test_reset_shift_by_without_committed_offset_is_422(harness: Harness) -> None:
    harness.admin.committed["audit"] = {("orders", 0): 1}

    response = reset(harness, strategy="shift_by", shift=-1)

    assert response.status_code == 422
    assert response.json()["field"] == "partitions"
    assert harness.admin.alter_calls == []


def test_precise_reset_still_needs_the_confirmation(harness: Harness) -> None:
    response = reset(
        harness, strategy="to_offset", partitions=[{"partition": 1, "offset": 4}], confirm="nope"
    )

    assert response.status_code == 422
    assert response.json()["code"] == "confirmation_mismatch"
    assert harness.admin.alter_calls == []


# --- delete ------------------------------------------------------------------------------------


def test_delete_an_empty_group_is_204(harness: Harness) -> None:
    response = harness.client.delete(f"{GROUPS}/audit", params={"confirm": "audit"})

    assert response.status_code == 204
    assert response.content == b""
    assert harness.admin.delete_calls == [["audit"]]


def test_delete_of_a_stable_group_is_409(harness: Harness) -> None:
    response = harness.client.delete(f"{GROUPS}/billing", params={"confirm": "billing"})

    assert response.status_code == 409
    assert response.json()["code"] == "group_not_empty"
    assert harness.admin.delete_calls == []


def test_delete_race_with_a_joining_consumer_is_409_not_502(harness: Harness) -> None:
    harness.admin.delete_error = kafka_exc(KafkaError.NON_EMPTY_GROUP)

    response = harness.client.delete(f"{GROUPS}/audit", params={"confirm": "audit"})

    assert response.status_code == 409
    assert response.json()["code"] == "group_not_empty"


def test_delete_of_an_unknown_group_is_404(harness: Harness) -> None:
    response = harness.client.delete(f"{GROUPS}/ghost", params={"confirm": "ghost"})

    assert response.status_code == 404


@pytest.mark.parametrize("params", [{"confirm": "nope"}, {}])
def test_delete_needs_the_group_id_as_confirmation(
    harness: Harness, params: dict[str, str]
) -> None:
    response = harness.client.delete(f"{GROUPS}/audit", params=params)

    assert response.status_code == 422
    assert response.json()["code"] == "confirmation_mismatch"
    assert harness.admin.delete_calls == []


# --- write guard -------------------------------------------------------------------------------


def test_read_only_cluster_refuses_every_write(harness: Harness) -> None:
    base = "/api/clusters/prd/groups"
    responses = [
        harness.client.post(base, json={"group_id": "g", "topic": "orders", "start": "latest"}),
        harness.client.post(
            f"{base}/audit/reset",
            json={"topic": "orders", "strategy": "latest", "confirm": "audit"},
        ),
        harness.client.post(
            f"{base}/audit/reset",
            json={
                "topic": "orders",
                "strategy": "to_offset",
                "partitions": [{"partition": 1, "offset": 3}],
                "confirm": "audit",
            },
        ),
        harness.client.post(
            f"{base}/audit/reset/preview", json={"topic": "orders", "strategy": "latest"}
        ),
        harness.client.delete(f"{base}/audit", params={"confirm": "audit"}),
    ]

    for response in responses:
        assert response.status_code == 403
        assert response.json()["code"] == "read_only_cluster"
    assert harness.admin.alter_calls == [] and harness.admin.delete_calls == []
    assert not harness.registry.is_connected("prd")  # the guard runs before connecting


def test_refused_writes_answer_422_without_connecting(harness: Harness) -> None:
    """Body and confirmation checks come before the connection (not an `AdminDep`)."""
    responses = [
        create(harness, start="sometime"),
        harness.client.post(f"{GROUPS}/audit/reset/preview", json={"topic": "orders"}),
        reset(harness, confirm="nope"),
        harness.client.delete(f"{GROUPS}/audit", params={"confirm": "nope"}),
    ]

    assert [response.status_code for response in responses] == [422] * 4
    assert not harness.registry.is_connected("dev")


def test_read_only_cluster_still_reads(harness: Harness) -> None:
    assert harness.client.get("/api/clusters/prd/groups").status_code == 200
    assert harness.client.get("/api/clusters/prd/groups/audit").status_code == 200


# --- broker failures and connection races ------------------------------------------------------


def test_broker_failure_uses_the_standard_error_body(harness: Harness) -> None:
    harness.admin.descriptions["audit"] = kafka_exc(KafkaError._ALL_BROKERS_DOWN, "down")

    response = harness.client.get(f"{GROUPS}/audit")

    assert response.status_code == 502
    assert response.json() == {"code": "broker_unreachable", "message": "down"}


def test_timeouts_are_504(harness: Harness) -> None:
    harness.admin.descriptions["audit"] = TimeoutError()

    response = harness.client.get(f"{GROUPS}/audit")

    assert response.status_code == 504
    assert response.json()["code"] == "kafka_timeout"


def test_a_connection_closed_by_a_race_is_fetched_again_once(
    harness: Harness, racing: Callable[[int], list[Any]]
) -> None:
    calls = racing(1)

    response = harness.client.get(GROUPS)

    assert response.status_code == 200
    assert len(calls) == 2 and calls[1].closed is False


def test_a_connection_closed_twice_is_409_cluster_changed_for_every_route(
    harness: Harness, racing: Callable[[int], list[Any]]
) -> None:
    racing(10)

    responses = [
        harness.client.get(GROUPS),
        harness.client.get(f"{GROUPS}/audit"),
        create(harness),
        reset(harness),
        harness.client.delete(f"{GROUPS}/audit", params={"confirm": "audit"}),
    ]

    for response in responses:
        assert response.status_code == 409
        assert response.json()["code"] == "cluster_changed"
    assert harness.admin.alter_calls == [] and harness.admin.delete_calls == []


# --- cluster-wide lag overview -----------------------------------------------------------------

LAG = "/api/clusters/dev/lag"
CSV_HEADER = "group,topic,partition,committed,end,lag,captured_at,error"


def csv_lines(response: Any) -> list[str]:
    return response.text.split("\r\n")[:-1]  # the last element is the empty tail after the CRLF


def test_lag_overview_json_shape(harness: Harness) -> None:
    response = harness.client.get(LAG)

    assert response.status_code == 200
    body = response.json()
    captured_at = body.pop("captured_at")
    assert captured_at.endswith("Z")
    assert body == {
        "total_groups": 3,
        "included_groups": 3,
        "truncated": False,
        "groups": [
            {
                "group_id": "Billing-batch",
                "state": "empty",
                "members": 0,
                "total_lag": None,
                "unknown_partitions": 0,
                "error": None,
                "topics": [],
            },
            {
                "group_id": "audit",
                "state": "empty",
                "members": 0,
                "total_lag": 14,
                "unknown_partitions": 0,
                "error": None,
                "topics": [
                    {"topic": "orders", "partitions": 2, "lag": 14, "unknown_partitions": 0}
                ],
            },
            {
                "group_id": "billing",
                "state": "stable",
                "members": 1,
                "total_lag": 7,
                "unknown_partitions": 0,
                "error": None,
                "topics": [{"topic": "orders", "partitions": 1, "lag": 7, "unknown_partitions": 0}],
            },
        ],
    }
    assert harness.admin.list_offsets_calls == 1


def test_lag_overview_applies_the_filter(harness: Harness) -> None:
    body = harness.client.get(LAG, params={"filter": "AUD"}).json()

    assert [g["group_id"] for g in body["groups"]] == ["audit"]
    assert body["total_groups"] == 1


def test_offsets_csv_has_one_row_per_committed_partition(harness: Harness) -> None:
    response = harness.client.get(f"{LAG}/offsets.csv")

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/csv")
    disposition = response.headers["content-disposition"]
    assert disposition.startswith('attachment; filename="dev-offsets-')
    assert disposition.endswith('Z.csv"')
    lines = csv_lines(response)
    assert lines[0] == CSV_HEADER
    rows = [line.split(",") for line in lines[1:]]
    assert [r[:6] for r in rows] == [
        ["audit", "orders", "0", "1", "10", "9"],
        ["audit", "orders", "1", "1", "6", "5"],
        ["billing", "orders", "0", "3", "10", "7"],
    ]
    assert len({r[6] for r in rows}) == 1
    stamp = disposition.split("-offsets-")[1].removesuffix('.csv"')
    assert rows[0][6].replace("-", "").replace(":", "").split(".")[0] + "Z" == stamp
    assert all(r[7] == "" for r in rows)


def test_offsets_csv_failed_group_gets_one_row_with_the_error_code(harness: Harness) -> None:
    harness.admin.committed_errors["audit"] = kafka_exc(KafkaError.GROUP_AUTHORIZATION_FAILED)

    lines = csv_lines(harness.client.get(f"{LAG}/offsets.csv"))

    failed = lines[1].split(",")
    assert failed[:6] == ["audit", "", "", "", "", ""]
    assert failed[6].endswith("Z")
    assert failed[7] == "authorization_failed"
    assert lines[2].startswith("billing,orders,0,3,10,7,")
    assert len(lines) == 3


def test_offsets_csv_escapes_formulas_and_quotes(harness: Harness) -> None:
    harness.admin.listings.append(group_listing('=SUM(A1),"x"'))
    harness.admin.committed['=SUM(A1),"x"'] = {("+topic", 0): 1}
    harness.admin.latest[("+topic", 0)] = 2

    lines = csv_lines(harness.client.get(f"{LAG}/offsets.csv"))

    assert lines[1].startswith('"\'=SUM(A1),""x""","\'+topic",0,1,2,') is False
    assert lines[1].startswith('"\'=SUM(A1),""x""",\'+topic,0,1,2,')


def test_offsets_csv_over_the_cap_is_422_on_the_filter(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("kafka_web.services.lag.MAX_GROUPS", 2)

    response = harness.client.get(f"{LAG}/offsets.csv")

    assert response.status_code == 422
    assert response.json()["code"] == "too_many_groups"
    assert response.json()["field"] == "filter"
    assert harness.client.get(LAG).json()["truncated"] is True


def test_lag_overview_works_on_a_read_only_cluster(harness: Harness) -> None:
    assert harness.client.get("/api/clusters/prd/lag").status_code == 200
    assert harness.client.get("/api/clusters/prd/lag/offsets.csv").status_code == 200
