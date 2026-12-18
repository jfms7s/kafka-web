"""Snapshot consumption against a real broker."""

from collections.abc import Callable
from typing import Any

import pytest
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient
from fastapi.testclient import TestClient

from kafka_web.services import consume
from tests.integration.conftest import Broker, over_every_broker

pytestmark = pytest.mark.integration

BASE_TS = 1_700_000_000_000
BINARY = b"\xff\xfe\x00\x01"


SNAPSHOT_TIMEOUT_S = 30


@pytest.fixture
def receives(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """The size of every batch the snapshot loop received, in order.

    An early stop is proved by this log rather than a stopwatch: a read that ran to its deadline
    would have polled the idle topic once per slice, SNAPSHOT_TIMEOUT_S / POLL_SLICE_S times.
    """
    log: list[int] = []
    receive = consume.receive_batch

    def recording(*args: Any, **kwargs: Any) -> list[Any]:
        batch = receive(*args, **kwargs)
        log.append(len(batch))
        return batch

    monkeypatch.setattr(consume, "receive_batch", recording)
    return log


def stopped_early(receives: list[int]) -> bool:
    """Ended because every partition was at its end: on a read batch, well before the deadline."""
    idle_polls_to_the_deadline = SNAPSHOT_TIMEOUT_S / consume.POLL_SLICE_S
    return bool(receives) and receives[-1] > 0 and len(receives) < idle_polls_to_the_deadline


@pytest.fixture
def filled_topic(broker: Broker, topic_factory: Callable[..., str]) -> str:
    """30 messages over 3 partitions: key k<i> on partition i % 3, timestamp BASE_TS + i s.

    Even i carry a JSON value, odd i a binary one; every message has a text and a binary header.
    """
    topic = topic_factory(partitions=3)
    producer = Producer({"bootstrap.servers": broker.setup_bootstrap})
    for i in range(30):
        value = f'{{"n": {i}}}'.encode() if i % 2 == 0 else BINARY
        producer.produce(
            topic,
            key=f"k{i}".encode(),
            value=value,
            partition=i % 3,
            timestamp=BASE_TS + i * 1000,
            headers=[("trace", f"t{i}".encode()), ("bin", BINARY)],
        )
    assert producer.flush(10) == 0
    return topic


def snapshot(api: TestClient, cluster: str, topic: str, **params: Any) -> list[dict[str, Any]]:
    response = api.get(f"/api/clusters/{cluster}/topics/{topic}/messages", params=params)
    assert response.status_code == 200, response.text
    return response.json()["messages"]


def keys(messages: list[dict[str, Any]]) -> list[str]:
    return [m["key"]["data"] for m in messages]


@over_every_broker
def test_earliest_returns_everything_and_stops_early(
    api: TestClient, cluster: str, filled_topic: str, receives: list[int]
) -> None:
    messages = snapshot(
        api, cluster, filled_topic, start="earliest", count=100, timeout=SNAPSHOT_TIMEOUT_S
    )

    assert stopped_early(receives), receives
    assert keys(messages) == [f"k{i}" for i in range(30)]  # sorted by timestamp
    first, second = messages[0], messages[1]
    assert (first["partition"], first["offset"]) == (0, 0)
    assert first["timestamp"] == BASE_TS and first["timestamp_type"] == "create"
    assert first["value"]["is_json"] and first["value"]["data"] == '{"n": 0}'
    assert second["value"]["encoding"] == "base64" and second["value"]["data"] == "//4AAQ=="
    assert [(h["key"], h["value"]["encoding"]) for h in first["headers"]] == [
        ("trace", "utf-8"),
        ("bin", "base64"),
    ]


def test_count_limits_earliest(api: TestClient, cluster: str, filled_topic: str) -> None:
    messages = snapshot(api, cluster, filled_topic, start="earliest", count=4, timeout=30)

    assert len(messages) == 4


def test_latest_returns_the_newest_messages(
    api: TestClient, cluster: str, filled_topic: str
) -> None:
    messages = snapshot(api, cluster, filled_topic, start="latest", count=5)

    assert keys(messages) == ["k25", "k26", "k27", "k28", "k29"]


def test_offset_on_one_partition(api: TestClient, cluster: str, filled_topic: str) -> None:
    messages = snapshot(
        api, cluster, filled_topic, start="offset", partition=1, offset=3, count=100
    )

    assert {m["partition"] for m in messages} == {1}
    assert [m["offset"] for m in messages] == list(range(3, 10))
    assert keys(messages)[0] == "k10"  # partition 1 holds k1, k4, k7, k10, ...


def test_offset_past_the_end_returns_nothing(
    api: TestClient, cluster: str, filled_topic: str
) -> None:
    assert snapshot(api, cluster, filled_topic, start="offset", partition=0, offset=999) == []


def test_timestamp_starts_at_the_first_message_not_older(
    api: TestClient, cluster: str, filled_topic: str
) -> None:
    messages = snapshot(
        api, cluster, filled_topic, start="timestamp", timestamp=BASE_TS + 10_000, count=100
    )

    assert keys(messages) == [f"k{i}" for i in range(10, 30)]


def test_timestamp_after_every_message_returns_nothing(
    api: TestClient, cluster: str, filled_topic: str
) -> None:
    assert snapshot(api, cluster, filled_topic, start="timestamp", timestamp=BASE_TS + 10**9) == []


def test_null_key_and_tombstone(
    api: TestClient,
    cluster: str,
    kafka_plaintext: str,
    topic_factory: Callable[..., str],
) -> None:
    topic = topic_factory(partitions=1)
    producer = Producer({"bootstrap.servers": kafka_plaintext})
    producer.produce(topic, key=None, value=b"null")
    producer.produce(topic, key=BINARY, value=None)
    assert producer.flush(10) == 0

    first, second = snapshot(api, cluster, topic, start="earliest")

    assert first["key"]["encoding"] == "null"
    assert first["value"]["is_json"] and first["value"]["data"] == "null"
    assert second["key"]["encoding"] == "base64"
    assert second["value"]["encoding"] == "null"


@pytest.mark.parametrize("start", ["earliest", "latest"])
def test_snapshot_empty_topic_returns_fast(
    api: TestClient,
    cluster: str,
    topic_factory: Callable[..., str],
    start: str,
    receives: list[int],
) -> None:
    topic = topic_factory(partitions=3)

    messages = snapshot(api, cluster, topic, start=start, timeout=SNAPSHOT_TIMEOUT_S)

    assert messages == []
    assert receives == []  # nothing to read: no poll, so no idle wait


def test_unknown_topic_is_404(api: TestClient, cluster: str) -> None:
    response = api.get(f"/api/clusters/{cluster}/topics/no-such-topic/messages")

    assert response.status_code == 404
    assert response.json()["code"] == "topic_not_found"


def test_partition_that_does_not_exist_is_422(
    api: TestClient, cluster: str, filled_topic: str
) -> None:
    response = api.get(
        f"/api/clusters/{cluster}/topics/{filled_topic}/messages", params={"partition": 9}
    )

    assert response.status_code == 422
    assert response.json()["field"] == "partition"


def test_browsing_leaves_no_consumer_group(
    api: TestClient, cluster: str, filled_topic: str, kafka_plaintext: str
) -> None:
    for start in ("earliest", "latest"):
        snapshot(api, cluster, filled_topic, start=start, count=10, timeout=5)
    snapshot(api, cluster, filled_topic, start="offset", partition=0, offset=0, timeout=5)

    admin = AdminClient({"bootstrap.servers": kafka_plaintext})
    groups = admin.list_consumer_groups().result(timeout=10)

    assert [g.group_id for g in groups.valid if g.group_id.startswith("kafka-web-")] == []
    assert groups.errors == []


@over_every_broker
def test_latest_returns_the_committed_tail_while_a_transaction_is_open(
    api: TestClient,
    cluster: str,
    broker: Broker,
    topic_factory: Callable[..., str],
    receives: list[int],
) -> None:
    # The high watermark sits past the open transaction's records, the last stable offset (what
    # a read_committed consumer can read up to) before them. A `latest` snapshot that counted
    # back from the high watermark would start inside the open transaction and return nothing.
    topic = topic_factory(partitions=1)
    producer = Producer(
        {"bootstrap.servers": broker.setup_bootstrap, "transactional.id": f"kw-it-{topic}"}
    )
    producer.init_transactions(30)
    producer.begin_transaction()
    for i in range(5):
        producer.produce(topic, key=f"c{i}".encode(), value=b"committed", partition=0)
    producer.commit_transaction(30)
    producer.begin_transaction()  # left open during the snapshot, aborted afterwards
    try:
        for i in range(3):
            producer.produce(topic, key=f"open{i}".encode(), value=b"pending", partition=0)
        assert producer.flush(10) == 0

        messages = snapshot(
            api, cluster, topic, start="latest", count=3, timeout=SNAPSHOT_TIMEOUT_S
        )
    finally:
        producer.abort_transaction(10)

    # The last stable offset is 6 (offset 5 is the commit marker): the last 3 offsets hold c3, c4.
    assert keys(messages) == ["c3", "c4"]
    assert stopped_early(receives), receives  # it did not wait on the open transaction
