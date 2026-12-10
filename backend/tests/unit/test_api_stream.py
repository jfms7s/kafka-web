import asyncio
import json
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
from confluent_kafka import KafkaError
from fastapi.testclient import TestClient
from starlette.testclient import WebSocketDenialResponse
from starlette.websockets import WebSocketDisconnect

from kafka_web.api import stream as stream_api
from kafka_web.api.app import create_app
from kafka_web.api.schemas import (
    ClosedFrameView,
    DroppedFrameView,
    ErrorFrameView,
    MessagesFrameView,
)
from kafka_web.config.models import ClusterInput
from kafka_web.config.secrets import SecretStore
from kafka_web.config.store import ClusterStore
from kafka_web.errors import BrokerError, ValidationFailed
from kafka_web.kafka.registry import ConnectionRegistry
from kafka_web.services import stream as stream_service
from kafka_web.services.stream import BoundedDropQueue
from tests.conftest import MemoryKeyring
from tests.fakes import ErrorEvent, FakeMessage, Fakes, LiveConsumers, LiveFakeConsumer

LOCAL = "http://127.0.0.1:8000"
# websocket_connect ignores base_url (it defaults to ws://testserver, a Host the app refuses).
WS = "ws://127.0.0.1:8000"
URL = f"{WS}/api/clusters/dev/topics/orders/stream"
DEV = {"name": "dev", "env": "dev", "bootstrap_servers": "b1:9092"}
# Every stop waits out one poll of the fake consumer: the production 0.5 s would slow each test.
POLL_S = 0.01


@pytest.fixture
def consumers() -> LiveConsumers:
    return LiveConsumers(marks={0: (0, 5), 1: (0, 5)})


@pytest.fixture
def client(
    tmp_path: Path, memory_keyring: MemoryKeyring, consumers: LiveConsumers
) -> Iterator[TestClient]:
    store = ClusterStore(tmp_path / "cfg", SecretStore(memory_keyring))
    store.create(ClusterInput.model_validate(DEV))
    fakes = Fakes()
    fakes.marks = consumers.marks or fakes.marks
    registry = ConnectionRegistry(store, admin_factory=fakes.admin, producer_factory=fakes.producer)
    app = create_app(
        store=store, registry=registry, consumer_factory=consumers, stream_poll_interval=POLL_S
    )
    with TestClient(app, base_url=LOCAL) as client:
        yield client
    assert no_stream_threads_within(2), "a stream worker outlived the app"


def stream_threads() -> list[threading.Thread]:
    return [t for t in threading.enumerate() if t.name.startswith("kafka-web-stream-")]


def within(seconds: float, condition: Callable[[], bool]) -> bool:
    deadline = time.monotonic() + seconds
    while not condition():
        if time.monotonic() > deadline:
            return False
        time.sleep(0.01)
    return True


def no_stream_threads_within(seconds: float) -> bool:
    return within(seconds, lambda: stream_threads() == [])


def streaming(consumers: LiveConsumers) -> LiveFakeConsumer:
    consumer = consumers.wait_for_consumer()
    assert consumer.assigned_event.wait(2), "the stream never assigned partitions"
    return consumer


def receive_items(ws: Any, count: int) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    while len(items) < count:
        frame = ws.receive_json()
        assert frame["type"] == "messages", frame
        items += frame["items"]
    return items


def close_code(ws: Any) -> int:
    with pytest.raises(WebSocketDisconnect) as closed:
        ws.receive_json()
    return closed.value.code


def active_streams(client: TestClient) -> int:
    [conn] = client.get("/api/status").json()["connections"]
    return conn["active_streams"]


# --- streaming --------------------------------------------------------------------------------


def test_receives_messages_frames(client: TestClient, consumers: LiveConsumers) -> None:
    with client.websocket_connect(URL) as ws:
        consumer = streaming(consumers)
        consumer.feed(
            FakeMessage(partition=1, offset=5, key=b"k", value=b'{"a": 1}'),
            FakeMessage(partition=0, offset=9, value=b"\xff"),
        )
        items = receive_items(ws, 2)

    assert [(m["partition"], m["offset"]) for m in items] == [(1, 5), (0, 9)]
    assert items[0]["key"]["data"] == "k"
    assert items[0]["value"]["is_json"] and items[0]["value"]["data"] == '{"a": 1}'
    assert items[1]["value"]["encoding"] == "base64"
    assert consumer.assigned == [(0, -1), (1, -1)]  # latest: OFFSET_END


def test_frames_carry_at_most_100_messages(client: TestClient, consumers: LiveConsumers) -> None:
    with client.websocket_connect(URL) as ws:
        consumer = streaming(consumers)
        consumer.feed(*(FakeMessage(offset=i) for i in range(250)))
        sizes = []
        while sum(sizes) < 250:
            frame = ws.receive_json()
            sizes.append(len(frame["items"]))

    assert max(sizes) <= 100
    assert sum(sizes) == 250


def test_overflow_sends_a_dropped_frame(
    client: TestClient, consumers: LiveConsumers, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(stream_api, "BoundedDropQueue", lambda: BoundedDropQueue(maxsize=1))
    with client.websocket_connect(URL) as ws:
        consumer = streaming(consumers)
        consumer.feed(*(FakeMessage(offset=i) for i in range(50)))
        kept = dropped = 0
        while kept + dropped < 50:
            frame = ws.receive_json()
            if frame["type"] == "dropped":
                dropped += frame["count"]
            else:
                kept += len(frame["items"])

    assert dropped > 0
    assert kept + dropped == 50


def test_query_parameters_reach_the_consumer(client: TestClient, consumers: LiveConsumers) -> None:
    with client.websocket_connect(f"{URL}?start=offset&offset=3&partition=1") as ws:
        consumer = streaming(consumers)
        ws.send_text("stop")
        close_code(ws)

    assert consumer.assigned == [(1, 3)]
    assert consumer.conf["group.id"].startswith("kafka-web-")


def test_stream_reuses_the_open_connections_config_and_admin(
    client: TestClient, consumers: LiveConsumers, monkeypatch: pytest.MonkeyPatch
) -> None:
    connection = client.app.state.registry.get("dev")  # connects: the only config store read
    store = client.app.state.store

    def forbidden(*args: Any, **kwargs: Any) -> None:
        raise AssertionError("the config store or keyring was read for a connected cluster")

    for method in ("get", "list", "usability", "sasl_password", "truststore_path"):
        monkeypatch.setattr(store, method, forbidden)

    with client.websocket_connect(f"{URL}?start=offset&offset=3&partition=1") as ws:
        consumer = streaming(consumers)
        ws.send_text("stop")
        close_code(ws)

    assert consumer.assigned == [(1, 3)]  # clamped with watermarks from the connection's admin
    assert consumer.conf["bootstrap.servers"] == connection.client_config["bootstrap.servers"]
    assert connection.admin.conf["bootstrap.servers"] == "b1:9092"


# --- stop conditions --------------------------------------------------------------------------


def test_stop_closes_normally_and_ends_the_worker(
    client: TestClient, consumers: LiveConsumers
) -> None:
    with client.websocket_connect(URL) as ws:
        consumer = streaming(consumers)
        ws.send_text("stop")
        assert close_code(ws) == 1000

        assert consumer.closed
        assert stream_threads() == []


def test_other_client_text_is_ignored(client: TestClient, consumers: LiveConsumers) -> None:
    with client.websocket_connect(URL) as ws:
        consumer = streaming(consumers)
        ws.send_text("hello")
        consumer.feed(FakeMessage(offset=1))
        assert [m["offset"] for m in receive_items(ws, 1)] == [1]


def test_stream_stops_on_client_disconnect(client: TestClient, consumers: LiveConsumers) -> None:
    with client.websocket_connect(URL):
        consumer = streaming(consumers)

    assert consumer.closed_event.wait(2), "consumer not closed after the client went away"
    assert no_stream_threads_within(2)
    assert within(2, lambda: active_streams(client) == 0), "stream still registered"


def test_client_leaving_during_a_hanging_setup_stops_the_worker_promptly(
    client: TestClient, consumers: LiveConsumers
) -> None:
    consumers.consumer_kwargs["hanging_metadata_calls"] = 1000  # a paused broker
    with client.websocket_connect(URL):
        consumer = consumers.wait_for_consumer()
        assert within(2, lambda: bool(consumer.metadata_call_times))
        left_at = time.monotonic()

    assert consumer.closed_event.wait(2)
    assert no_stream_threads_within(2)
    assert time.monotonic() - left_at < 1.6  # about one setup slice, not the 10 s budget
    assert consumer.assigned is None
    assert within(2, lambda: active_streams(client) == 0)


def test_join_timeout_covers_the_worst_case_stop() -> None:
    """The probe cannot be interrupted, so the join must outlast a poll plus a probe."""
    assert stream_api.JOIN_TIMEOUT_S > stream_service.WORST_CASE_STOP_S
    assert stream_service.WORST_CASE_STOP_S >= (
        stream_service.POLL_INTERVAL_S + stream_service.PROBE_TIMEOUT_S
    )


@pytest.mark.parametrize(
    "change",
    [
        lambda c: c.delete("/api/clusters/dev"),
        lambda c: c.post("/api/clusters/dev/disconnect"),
        lambda c: c.put("/api/clusters/dev", json={**DEV, "region": "eu"}),
    ],
    ids=["delete", "disconnect", "edit"],
)
def test_stream_stops_when_cluster_deleted(
    client: TestClient, consumers: LiveConsumers, change: Any
) -> None:
    with client.websocket_connect(URL) as ws:
        consumer = streaming(consumers)
        assert change(client).status_code in (200, 204)

        assert ws.receive_json() == {"type": "closed", "reason": "cluster_changed"}
        assert close_code(ws) == 1001

    assert consumer.closed_event.wait(2)
    assert no_stream_threads_within(2)


def test_active_streams_counts_open_streams(client: TestClient, consumers: LiveConsumers) -> None:
    with client.websocket_connect(URL) as ws:
        streaming(consumers)
        assert active_streams(client) == 1
        ws.send_text("stop")
        close_code(ws)
        assert active_streams(client) == 0


# --- errors -----------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("query", "field"),
    [
        ("start=earliest", "start"),
        ("start=middle", "start"),
        ("start=timestamp&timestamp=-1", "timestamp"),
        ("start=timestamp", "timestamp"),
        ("start=offset&offset=3", "partition"),
        ("start=offset&partition=0", "offset"),
        # Past librdkafka's int64 offsets/timestamps and int32 partitions.
        (f"start=timestamp&timestamp={2**63}", "timestamp"),
        (f"start=offset&partition=0&offset={2**63}", "offset"),
        (f"partition={2**31}", "partition"),
    ],
)
def test_invalid_params_send_an_error_frame_then_close_1008(
    client: TestClient, consumers: LiveConsumers, query: str, field: str
) -> None:
    with client.websocket_connect(f"{URL}?{query}") as ws:
        frame = ws.receive_json()
        assert close_code(ws) == 1008

    assert frame["type"] == "error"
    assert frame["code"] == "validation_failed"
    assert frame["field"] == field
    assert frame["message"]
    assert consumers.created == []


@pytest.mark.parametrize(
    ("query", "field"),
    [
        ("start=offset&offset=abc&partition=0", "offset"),
        ("start=offset&offset=3&partition=x", "partition"),
        ("start=timestamp&timestamp=1.5", "timestamp"),
        ("partition=", "partition"),
    ],
)
def test_non_integer_params_send_an_error_frame_then_close_1008(
    client: TestClient, consumers: LiveConsumers, query: str, field: str
) -> None:
    with client.websocket_connect(f"{URL}?{query}") as ws:
        frame = ws.receive_json()
        assert close_code(ws) == 1008

    assert (frame["type"], frame["code"], frame["field"]) == ("error", "validation_failed", field)
    assert "abc" not in frame["message"]  # the input is never echoed
    assert consumers.created == []


def test_unknown_cluster_sends_error_frame(client: TestClient, consumers: LiveConsumers) -> None:
    with client.websocket_connect(f"{WS}/api/clusters/nope/topics/orders/stream") as ws:
        frame = ws.receive_json()
        assert close_code(ws) == 1008

    assert (frame["type"], frame["code"]) == ("error", "cluster_not_found")
    assert consumers.created == []


def test_worker_failure_sends_error_frame_and_closes_1011(
    client: TestClient, consumers: LiveConsumers
) -> None:
    with client.websocket_connect(f"{WS}/api/clusters/dev/topics/missing/stream") as ws:
        frame = ws.receive_json()
        assert close_code(ws) == 1011

    assert (frame["type"], frame["code"]) == ("error", "topic_not_found")
    assert consumers.created[0].closed
    assert no_stream_threads_within(2)


# --- local-only guards ------------------------------------------------------------------------


@pytest.mark.parametrize(
    "origin",
    [
        "http://evil.example",
        "http://127.0.0.1.evil.example",
        "null",
        "file://",
        "http://127.0.0.1:5173",  # another local process on another port
        "http://localhost:8000",  # a different origin from 127.0.0.1:8000
    ],
)
def test_foreign_origin_is_refused_before_accept(
    client: TestClient, consumers: LiveConsumers, origin: str
) -> None:
    headers = {"origin": origin}
    with (
        pytest.raises(WebSocketDisconnect) as refused,
        client.websocket_connect(URL, headers=headers),
    ):
        pass
    assert refused.value.code == 1008
    assert consumers.created == []


def test_same_origin_is_accepted(client: TestClient, consumers: LiveConsumers) -> None:
    with client.websocket_connect(URL, headers={"origin": "http://127.0.0.1:8000"}) as ws:
        streaming(consumers)
        ws.send_text("stop")
        assert close_code(ws) == 1000


def test_vite_dev_proxy_origin_is_accepted(client: TestClient, consumers: LiveConsumers) -> None:
    """The Vite proxy (ws: true, changeOrigin false) forwards Host 127.0.0.1:5173 unchanged."""
    url = "ws://127.0.0.1:5173/api/clusters/dev/topics/orders/stream"
    with client.websocket_connect(url, headers={"origin": "http://127.0.0.1:5173"}) as ws:
        streaming(consumers)
        ws.send_text("stop")
        assert close_code(ws) == 1000


def test_foreign_host_is_refused(client: TestClient, consumers: LiveConsumers) -> None:
    refused = pytest.raises(WebSocketDenialResponse)
    with refused as denial, client.websocket_connect(URL, headers={"host": "evil.example"}):
        pass
    assert denial.value.status_code == 400
    assert denial.value.json()["code"] == "invalid_host"
    assert consumers.created == []


def test_unreachable_brokers_end_the_stream_with_an_error_frame(
    client: TestClient, consumers: LiveConsumers
) -> None:
    with client.websocket_connect(URL) as ws:
        consumer = streaming(consumers)
        consumer.failing_metadata_calls = 1000  # the brokers really are gone: the probe fails too
        consumer.feed(ErrorEvent(KafkaError(KafkaError._ALL_BROKERS_DOWN, "1/1 brokers are down")))
        frame = ws.receive_json()
        assert close_code(ws) == 1011
        assert active_streams(client) == 0

    assert (frame["type"], frame["code"]) == ("error", "broker_unreachable")
    assert "brokers are down" in frame["message"]
    assert consumer.closed


def test_messages_before_a_failure_are_delivered_before_the_error_frame(
    client: TestClient, consumers: LiveConsumers
) -> None:
    with client.websocket_connect(URL) as ws:
        consumer = streaming(consumers)
        consumer.feed(
            FakeMessage(offset=1),
            FakeMessage(offset=2),
            FakeMessage(error=KafkaError(KafkaError.TOPIC_AUTHORIZATION_FAILED)),
        )
        items = receive_items(ws, 2)
        frame = ws.receive_json()
        assert close_code(ws) == 1011

    assert [m["offset"] for m in items] == [1, 2]
    assert (frame["type"], frame["code"]) == ("error", "authorization_failed")


def test_cluster_closed_before_registration_sends_closed_without_consuming(
    client: TestClient, consumers: LiveConsumers, monkeypatch: pytest.MonkeyPatch
) -> None:
    registry = client.app.state.registry  # type: ignore[attr-defined]
    register = registry.register_stream

    def disconnect_first(name: str, stop: threading.Event) -> None:
        registry.disconnect(name)  # an edit/delete landing between `get` and registration
        register(name, stop)

    monkeypatch.setattr(registry, "register_stream", disconnect_first)
    with client.websocket_connect(URL) as ws:
        assert ws.receive_json() == {"type": "closed", "reason": "cluster_changed"}
        assert close_code(ws) == 1001

    assert consumers.created == []


# --- frame building ---------------------------------------------------------------------------


def test_encode_batch_decodes_only_the_messages_it_keeps(monkeypatch: pytest.MonkeyPatch) -> None:
    decoded: list[int] = []
    real = stream_api.to_message_view

    def counting(msg: Any) -> Any:
        decoded.append(msg.offset())
        return real(msg)

    monkeypatch.setattr(stream_api, "to_message_view", counting)
    queue: BoundedDropQueue[Any] = BoundedDropQueue(maxsize=2)
    for i in range(10):
        queue.put(FakeMessage(offset=i, value=b'{"n": 1}'))

    batch = stream_api.encode_batch(queue)

    assert decoded == [8, 9]  # the 8 dropped messages were never decoded
    assert batch.count == 2
    dropped, messages = (json.loads(text) for text in batch.frames)
    assert dropped == {"type": "dropped", "count": 8}
    assert messages["type"] == "messages"
    assert [m["offset"] for m in messages["items"]] == [8, 9]
    assert messages["items"][0]["value"]["is_json"]


def test_encode_batch_splits_large_batches_into_frames_under_the_cap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(stream_api, "FRAME_MAX_CHARS", 5_000)
    queue: BoundedDropQueue[Any] = BoundedDropQueue()
    for i in range(6):
        queue.put(FakeMessage(offset=i, value=b"x" * 1_500))

    batch = stream_api.encode_batch(queue)

    frames = [json.loads(text) for text in batch.frames]
    assert len(frames) > 1
    assert all(f["type"] == "messages" for f in frames)
    assert [m["offset"] for f in frames for m in f["items"]] == list(range(6))
    assert batch.count == 6
    assert all(len(text) <= 5_000 or len(json.loads(text)["items"]) == 1 for text in batch.frames)


def test_encode_batch_sends_an_oversized_message_alone(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(stream_api, "FRAME_MAX_CHARS", 1_000)
    queue: BoundedDropQueue[Any] = BoundedDropQueue()
    queue.put(FakeMessage(offset=0, value=b"a"))
    queue.put(FakeMessage(offset=1, value=b"x" * 5_000))
    queue.put(FakeMessage(offset=2, value=b"b"))

    frames = [json.loads(t) for t in stream_api.encode_batch(queue).frames]

    assert [[m["offset"] for m in f["items"]] for f in frames] == [[0], [1], [2]]


def test_encode_batch_of_an_empty_queue_has_no_frames() -> None:
    batch = stream_api.encode_batch(BoundedDropQueue())
    assert (batch.frames, batch.count) == ([], 0)


def test_frames_are_built_off_the_event_loop(
    client: TestClient, consumers: LiveConsumers, monkeypatch: pytest.MonkeyPatch
) -> None:
    on_loop: list[bool] = []
    real = stream_api.encode_batch

    def spy(*args: Any, **kwargs: Any) -> Any:
        try:
            asyncio.get_running_loop()
            on_loop.append(True)
        except RuntimeError:
            on_loop.append(False)
        return real(*args, **kwargs)

    monkeypatch.setattr(stream_api, "encode_batch", spy)
    with client.websocket_connect(URL) as ws:
        streaming(consumers).feed(FakeMessage(offset=1))
        receive_items(ws, 1)

    assert on_loop
    assert not any(on_loop)


def _assert_matches(model: Any, frame: dict[str, Any]) -> None:
    """The frame validates against its schema model and carries no key the model lacks."""
    model.model_validate(frame)
    assert set(frame) <= set(model.model_fields), f"{model.__name__}: {set(frame)}"


def test_the_frames_sent_match_their_schema_models() -> None:
    """The frame models only describe the frames; this keeps them from drifting apart."""
    queue: BoundedDropQueue[Any] = BoundedDropQueue(maxsize=1)
    queue.put(FakeMessage(offset=0, value=b'{"n": 1}', headers=[("h", b"v")]))
    queue.put(FakeMessage(offset=1, key=b"k", value=None))  # pushes out the first: a drop
    dropped, messages = [json.loads(t) for t in stream_api.encode_batch(queue).frames]
    _assert_matches(DroppedFrameView, dropped)
    _assert_matches(MessagesFrameView, messages)
    for model, frame in [
        (
            ErrorFrameView,
            stream_api._error_end(ValidationFailed("bad", field="offset"), 1008).frame,
        ),
        (ErrorFrameView, stream_api._error_end(ValidationFailed("bad"), 1008).frame),
        (ClosedFrameView, stream_api._CLUSTER_CHANGED.frame),
    ]:
        assert frame is not None
        _assert_matches(model, json.loads(json.dumps(frame)))


class _SilentWs:
    """A websocket whose client never says anything; `send_text` can fail like a gone client."""

    def __init__(self, send_error: BaseException | None = None) -> None:
        self.sent: list[str] = []
        self._send_error = send_error

    async def receive(self) -> dict[str, Any]:
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    async def send_text(self, text: str) -> None:
        if self._send_error is not None:
            raise self._send_error
        self.sent.append(text)


class _StubWorker:
    """The `_Worker` protocol without a thread. `alive` is what `is_alive` returns."""

    def __init__(self, *, alive: bool, error: Any = None, started: bool = True) -> None:
        self.queue: BoundedDropQueue[Any] = BoundedDropQueue()
        self.stop_event = threading.Event()
        self.error = error
        self.ident = 1 if started else None
        self.name = "stub-worker"
        self._alive = alive
        self.started = False
        self.join_timeouts: list[float | None] = []

    def start(self) -> None:
        self.started = True

    def join(self, timeout: float | None = None) -> None:
        self.join_timeouts.append(timeout)

    def is_alive(self) -> bool:
        return self._alive


def test_pump_a_vanished_client_stops_the_worker_and_ends_quietly() -> None:
    worker = _StubWorker(alive=True)
    worker.queue.put(FakeMessage(offset=1))
    ws = _SilentWs(send_error=WebSocketDisconnect())

    end = asyncio.run(stream_api._pump(ws, worker.queue, worker, worker.stop_event))  # type: ignore[arg-type]

    assert end is stream_api._CLIENT_GONE
    assert worker.stop_event.is_set()


def test_pump_a_stop_set_by_the_registry_ends_with_cluster_changed() -> None:
    worker = _StubWorker(alive=True)
    worker.stop_event.set()
    ws = _SilentWs()

    end = asyncio.run(stream_api._pump(ws, worker.queue, worker, worker.stop_event))  # type: ignore[arg-type]

    assert end is stream_api._CLUSTER_CHANGED


def test_pump_a_dead_worker_without_an_error_ends_with_an_unexpected_end_frame() -> None:
    worker = _StubWorker(alive=False)
    ws = _SilentWs()

    end = asyncio.run(stream_api._pump(ws, worker.queue, worker, worker.stop_event))  # type: ignore[arg-type]

    assert end.code == 1011
    assert end.frame is not None
    assert end.frame["type"] == "error"
    assert "ended unexpectedly" in end.frame["message"]


def test_pump_flushes_a_dead_workers_queue_before_reporting_its_error() -> None:
    error = BrokerError("boom")
    worker = _StubWorker(alive=False, error=error)
    worker.queue.put(FakeMessage(offset=7))
    ws = _SilentWs()

    end = asyncio.run(stream_api._pump(ws, worker.queue, worker, worker.stop_event))  # type: ignore[arg-type]

    assert [m["offset"] for m in json.loads(ws.sent[0])["items"]] == [7]
    assert end.code == 1011
    assert end.frame is not None
    assert end.frame["message"] == "boom"


def test_run_warns_when_the_worker_does_not_stop_in_time(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(stream_api, "JOIN_TIMEOUT_S", 0.01)
    worker = _StubWorker(alive=True)
    worker.stop_event.set()  # as if the registry closed the connection before the start
    registry = type(
        "Registry", (), {"register_stream": lambda *a: None, "unregister_stream": lambda *a: None}
    )()

    with caplog.at_level("WARNING", logger=stream_api.logger.name):
        end = asyncio.run(stream_api._run(_SilentWs(), registry, "dev", worker))  # type: ignore[arg-type]

    assert end is stream_api._CLUSTER_CHANGED
    assert not worker.started
    assert worker.join_timeouts == [0.01]
    assert "did not stop in time" in caplog.text
