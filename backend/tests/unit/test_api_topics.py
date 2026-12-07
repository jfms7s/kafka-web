from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
from confluent_kafka import KafkaError, KafkaException
from fastapi.testclient import TestClient

from kafka_web.api.app import create_app
from kafka_web.config.models import ClusterInput
from kafka_web.config.secrets import SecretStore
from kafka_web.config.store import ClusterStore
from kafka_web.kafka.registry import ConnectionRegistry
from tests.conftest import MemoryKeyring
from tests.fakes import Fakes, FakeTopicAdmin, config_entry, partition, topic_meta

LOCAL = "http://127.0.0.1:8000"


@pytest.fixture
def store(tmp_path: Path, memory_keyring: MemoryKeyring) -> ClusterStore:
    return ClusterStore(tmp_path / "cfg", SecretStore(memory_keyring))


@pytest.fixture
def admin() -> FakeTopicAdmin:
    return FakeTopicAdmin(
        {
            "orders.v1_x-y": topic_meta("orders.v1_x-y", [partition(0, 1, [1, 2], [1])]),
            "__consumer_offsets": topic_meta("__consumer_offsets", [partition(0, 1, [1], [1])]),
        },
        {
            "orders.v1_x-y": {
                "retention.ms": config_entry("retention.ms", "604800000"),
                "cleanup.policy": config_entry("cleanup.policy", "delete", default=True),
            }
        },
    )


@pytest.fixture
def registry(store: ClusterStore, admin: FakeTopicAdmin) -> ConnectionRegistry:
    store.create(
        ClusterInput.model_validate({"name": "dev", "env": "dev", "bootstrap_servers": "b1:9092"})
    )
    return ConnectionRegistry(
        store, admin_factory=lambda conf: admin, producer_factory=Fakes().producer
    )


@pytest.fixture
def client(store: ClusterStore, registry: ConnectionRegistry) -> Iterator[TestClient]:
    with TestClient(create_app(store=store, registry=registry), base_url=LOCAL) as client:
        yield client


def test_list_topics(client: TestClient) -> None:
    response = client.get("/api/clusters/dev/topics")

    assert response.status_code == 200
    assert response.json() == {
        "topics": [
            {
                "name": "__consumer_offsets",
                "partitions": 1,
                "replication_factor": 1,
                "internal": True,
            },
            {"name": "orders.v1_x-y", "partitions": 1, "replication_factor": 2, "internal": False},
        ]
    }


def test_topic_config_of_a_name_with_legal_punctuation(client: TestClient) -> None:
    response = client.get("/api/clusters/dev/topics/orders.v1_x-y/config")

    assert response.status_code == 200
    body: dict[str, Any] = response.json()
    assert body["name"] == "orders.v1_x-y"
    assert body["replication_factor"] == 2
    assert body["partitions"] == [
        {"id": 0, "leader": 1, "replicas": [1, 2], "isr": [1], "error": None}
    ]
    assert [(e["name"], e["display_value"], e["is_default"]) for e in body["entries"]] == [
        ("retention.ms", "7d", False),
        ("cleanup.policy", "delete", True),
    ]
    assert body["entries"][0]["value"] == "604800000"


def test_topic_config_reports_a_partition_metadata_error(
    client: TestClient, admin: FakeTopicAdmin
) -> None:
    error = KafkaError(KafkaError.LEADER_NOT_AVAILABLE)
    admin.topics["orders.v1_x-y"] = topic_meta(
        "orders.v1_x-y", [partition(0, -1, [1, 2], [], error=error)]
    )

    response = client.get("/api/clusters/dev/topics/orders.v1_x-y/config")

    assert response.status_code == 200
    assert response.json()["partitions"] == [
        {"id": 0, "leader": -1, "replicas": [1, 2], "isr": [], "error": "LEADER_NOT_AVAILABLE"}
    ]


def test_unknown_topic_is_404(client: TestClient) -> None:
    response = client.get("/api/clusters/dev/topics/ghost/config")

    assert response.status_code == 404
    assert response.json()["code"] == "topic_not_found"


def test_unknown_cluster_is_404(client: TestClient) -> None:
    for path in ("/api/clusters/nope/topics", "/api/clusters/nope/topics/t/config"):
        response = client.get(path)
        assert response.status_code == 404
        assert response.json()["code"] == "cluster_not_found"


def test_broker_failure_uses_the_standard_error_body(
    client: TestClient, admin: FakeTopicAdmin
) -> None:
    client.get("/api/clusters/dev/topics")  # connect while the broker is "up"

    def down(topic=None, timeout=None):
        raise KafkaException(KafkaError(KafkaError._ALL_BROKERS_DOWN, "all brokers down"))

    admin.list_topics = down  # type: ignore[method-assign]

    response = client.get("/api/clusters/dev/topics")

    assert response.status_code == 502
    assert response.json() == {"code": "broker_unreachable", "message": "all brokers down"}


# --- connection races (same contract as groups and publish: see `open_connection`) -------------


@pytest.fixture
def racing(
    registry: ConnectionRegistry, monkeypatch: pytest.MonkeyPatch
) -> Callable[[int], list[Any]]:
    def install(closed_gets: int) -> list[Any]:
        real_get = registry.get
        calls: list[Any] = []

        def get(name: str):
            conn = real_get(name)
            calls.append(conn)
            if len(calls) <= closed_gets:
                registry.disconnect(name)
            return conn

        monkeypatch.setattr(registry, "get", get)
        return calls

    return install


TOPIC_ROUTES = ["/api/clusters/dev/topics", "/api/clusters/dev/topics/orders.v1_x-y/config"]


@pytest.mark.parametrize("path", TOPIC_ROUTES)
def test_a_connection_closed_by_a_race_is_fetched_again_once(
    client: TestClient, racing: Callable[[int], list[Any]], path: str
) -> None:
    calls = racing(1)

    response = client.get(path)

    assert response.status_code == 200
    assert len(calls) == 2 and calls[1].closed is False


def test_a_connection_closed_twice_is_409_cluster_changed_for_every_route(
    client: TestClient, racing: Callable[[int], list[Any]]
) -> None:
    racing(10)

    for path in TOPIC_ROUTES:
        response = client.get(path)
        assert response.status_code == 409
        assert response.json()["code"] == "cluster_changed"
