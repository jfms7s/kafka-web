"""Server-side message search over the WebSocket against a real broker."""

from collections.abc import Callable
from typing import Any

import pytest
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient
from fastapi.testclient import TestClient

from tests.integration.conftest import Broker

pytestmark = pytest.mark.integration

WS = "ws://127.0.0.1:8000"
PARTITIONS = 3
TOTAL = 25_000
NEEDLE = "needle-key"
# Every hit lies after the first 10,000 messages (by production order).
HITS = [10_500 + i * 2_000 for i in range(7)]


@pytest.fixture
def producer(broker: Broker) -> Producer:
    return Producer({"bootstrap.servers": broker.setup_bootstrap, "linger.ms": 20})


@pytest.fixture
def searched_topic(producer: Producer, topic_factory: Callable[..., str]) -> str:
    """A topic of 25,000 messages spread over 3 partitions; the key `NEEDLE` is on `HITS` only."""
    topic = topic_factory(partitions=PARTITIONS)
    hits = set(HITS)
    for i in range(TOTAL):
        key = NEEDLE if i in hits else f"key-{i}"
        while True:
            try:
                producer.produce(
                    topic, key=key.encode(), value=f"msg-{i}".encode(), partition=i % 3
                )
                break
            except BufferError:
                producer.poll(0.1)
    assert producer.flush(60) == 0
    return topic


def search(api: TestClient, cluster: str, topic: str, **params: Any) -> list[dict[str, Any]]:
    """Open the search socket, send the request and read every frame up to and including `end`."""
    request = {"predicate": {"kind": "key_equals", "needle": NEEDLE}, "start": "earliest", **params}
    frames: list[dict[str, Any]] = []
    with api.websocket_connect(f"{WS}/api/clusters/{cluster}/topics/{topic}/search") as ws:
        ws.send_json(request)
        while True:
            frame = ws.receive_json()
            frames.append(frame)
            if frame["type"] in ("end", "error", "closed"):
                return frames


def matched_values(frames: list[dict[str, Any]]) -> list[str]:
    return [f["message"]["value"]["data"] for f in frames if f["type"] == "match"]


def no_search_group_remains(bootstrap: str) -> bool:
    groups = AdminClient({"bootstrap.servers": bootstrap}).list_consumer_groups().result(timeout=10)
    return not [g.group_id for g in groups.valid if g.group_id.startswith("kafka-web-")]


def test_search_finds_every_late_match_and_leaves_no_consumer_group(
    api: TestClient, cluster: str, broker: Broker, searched_topic: str
) -> None:
    frames = search(api, cluster, searched_topic)

    end = frames[-1]
    assert end["type"] == "end", end
    assert end["reason"] == "end_of_range"
    assert end["scanned"] == TOTAL
    assert end["matched"] == len(HITS)
    assert sorted(matched_values(frames)) == sorted(f"msg-{i}" for i in HITS)
    matches = [f for f in frames if f["type"] == "match"]
    assert {f["message"]["key"]["data"] for f in matches} == {NEEDLE}
    assert all(f["truncated"] is None for f in matches)
    assert no_search_group_remains(broker.setup_bootstrap)


def test_search_stops_at_max_matches(
    api: TestClient, cluster: str, broker: Broker, searched_topic: str
) -> None:
    frames = search(api, cluster, searched_topic, max_matches=3)

    end = frames[-1]
    assert end["type"] == "end", end
    assert end["reason"] == "max_matches"
    assert end["matched"] == 3
    assert len(matched_values(frames)) == 3
    assert set(matched_values(frames)) <= {f"msg-{i}" for i in HITS}
    assert no_search_group_remains(broker.setup_bootstrap)
