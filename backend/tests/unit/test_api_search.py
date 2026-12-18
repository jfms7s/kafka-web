import asyncio
import json
import logging
import queue
import threading
import time
from collections.abc import Iterator
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from kafka_web.api import search as search_api
from kafka_web.api.app import create_app
from kafka_web.api.ws_end import CLIENT_GONE, CLUSTER_CHANGED
from kafka_web.config.store import ClusterStore
from kafka_web.kafka.registry import ConnectionRegistry
from kafka_web.services import search as search_service
from kafka_web.services.search import FIELD_MAX_BYTES
from tests.fakes import FakeMessage, Fakes, LiveConsumers, LiveFakeConsumer, eof
from tests.ws_support import (
    CLUSTER_CHANGE_IDS,
    CLUSTER_CHANGES,
    fakes_for,
    two_partition_consumers,
    within,
    worker_threads,
)

LOCAL = "http://127.0.0.1:8000"
WS = "ws://127.0.0.1:8000"
URL = f"{WS}/api/clusters/dev/topics/orders/search"
POLL_S = 0.01
HIT = {"kind": "value_contains", "needle": "hit"}


@pytest.fixture(autouse=True)
def quick_polls(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every stop waits out one poll of the fake consumer; the production 0.5 s is too slow."""
    monkeypatch.setattr(search_service, "POLL_SLICE_S", POLL_S)


@pytest.fixture
def consumers() -> LiveConsumers:
    return two_partition_consumers()


@pytest.fixture
def fakes(consumers: LiveConsumers) -> Fakes:
    return fakes_for(consumers)


@pytest.fixture
def client(
    dev_store: ClusterStore, registry: ConnectionRegistry, consumers: LiveConsumers
) -> Iterator[TestClient]:
    app = create_app(store=dev_store, registry=registry, consumer_factory=consumers)
    with TestClient(app, base_url=LOCAL) as client:
        yield client
    assert no_search_threads_within(2), "a search worker outlived the app"


def search_threads() -> list[threading.Thread]:
    return worker_threads("kafka-web-search-")


def no_search_threads_within(seconds: float) -> bool:
    return within(seconds, lambda: search_threads() == [])


def searching(consumers: LiveConsumers, index: int = 0) -> LiveFakeConsumer:
    assert within(2, lambda: len(consumers.created) > index), "no consumer was created"
    consumer = consumers.created[index]
    assert consumer.assigned_event.wait(2), "the search never assigned partitions"
    return consumer


def open_search(ws: Any, **fields: Any) -> None:
    ws.send_text(json.dumps({"predicate": HIT, **fields}))


def close_code(ws: Any) -> int:
    with pytest.raises(WebSocketDisconnect) as closed:
        ws.receive_json()
    return closed.value.code


def receive_until_end(ws: Any) -> list[dict[str, Any]]:
    """Every frame up to and including the first `end`/`error`/`closed` one."""
    frames = []
    while True:
        frame = ws.receive_json()
        frames.append(frame)
        if frame["type"] in ("end", "error", "closed"):
            return frames


def active_searches(client: TestClient) -> int:
    return client.app.state.active_searches


# --- searching ---------------------------------------------------------------------------------


def test_sends_each_match_then_the_end_frame(client: TestClient, consumers: LiveConsumers) -> None:
    with client.websocket_connect(URL) as ws:
        open_search(ws)
        consumer = searching(consumers)
        consumer.feed(
            FakeMessage(partition=0, offset=0, key=b"k0", value=b"a hit here"),
            FakeMessage(partition=0, offset=1, value=b"nothing"),
            FakeMessage(partition=1, offset=3, key=b"k1", value=b'{"hit": 1}'),
            eof(0, 5),
            eof(1, 5),
        )
        frames = receive_until_end(ws)
        assert close_code(ws) == 1000

    matches = [f for f in frames if f["type"] == "match"]
    assert [(m["message"]["partition"], m["message"]["offset"]) for m in matches] == [
        (0, 0),
        (1, 3),
    ]
    assert matches[0]["message"]["key"]["data"] == "k0"
    assert matches[1]["message"]["value"]["is_json"]
    assert matches[0]["truncated"] is None
    assert frames[-1] == {"type": "end", "reason": "end_of_range", "scanned": 3, "matched": 2}
    assert consumer.assigned == [(0, 0), (1, 0)]
    assert consumer.conf["group.id"].startswith("kafka-web-")
    assert consumer.closed_event.wait(2)
    assert within(2, lambda: active_searches(client) == 0)


def test_the_request_limits_reach_the_worker(client: TestClient, consumers: LiveConsumers) -> None:
    with client.websocket_connect(URL) as ws:
        open_search(ws, max_matches=1)
        consumer = searching(consumers)
        consumer.feed(*(FakeMessage(offset=i, value=b"hit") for i in range(3)))
        frames = receive_until_end(ws)

    assert [f["type"] for f in frames] == ["match", "end"]
    assert frames[-1]["reason"] == "max_matches"


def test_progress_frames_report_the_scan_every_second(
    client: TestClient, consumers: LiveConsumers, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(search_api, "PROGRESS_INTERVAL_S", 0.02)
    with client.websocket_connect(URL) as ws:
        open_search(ws)
        consumer = searching(consumers)
        consumer.feed(FakeMessage(partition=0, offset=0, value=b"miss"))
        frame = ws.receive_json()
        while frame["type"] != "progress" or frame["scanned"] < 1:
            frame = ws.receive_json()
        ws.send_text("stop")
        close = receive_until_end(ws)[-1]

    assert set(frame) == {"type", "scanned", "matched", "elapsed_ms", "rate", "partitions"}
    assert frame["matched"] == 0
    assert frame["partitions"] == [
        {"partition": 0, "position": 1, "end": 5},
        {"partition": 1, "position": 0, "end": 5},
    ]
    assert close["reason"] == "cancelled"


def test_stop_ends_with_cancelled_and_closes_normally(
    client: TestClient, consumers: LiveConsumers
) -> None:
    with client.websocket_connect(URL) as ws:
        open_search(ws)
        consumer = searching(consumers)
        ws.send_text("stop")
        frames = receive_until_end(ws)
        assert close_code(ws) == 1000

    assert frames[-1] == {"type": "end", "reason": "cancelled", "scanned": 0, "matched": 0}
    assert consumer.closed
    assert no_search_threads_within(2)


def test_the_client_leaving_stops_the_worker(client: TestClient, consumers: LiveConsumers) -> None:
    with client.websocket_connect(URL) as ws:
        open_search(ws)
        consumer = searching(consumers)
        assert ws

    assert consumer.closed_event.wait(2)
    assert no_search_threads_within(2)
    assert within(2, lambda: active_searches(client) == 0)


def test_works_on_a_read_only_cluster(
    dev_prd_store: ClusterStore, registry: ConnectionRegistry, consumers: LiveConsumers
) -> None:
    app = create_app(store=dev_prd_store, registry=registry, consumer_factory=consumers)
    with (
        TestClient(app, base_url=LOCAL) as client,
        client.websocket_connect(f"{WS}/api/clusters/prd/topics/orders/search") as ws,
    ):
        open_search(ws)
        searching(consumers)
        ws.send_text("stop")
        assert receive_until_end(ws)[-1]["reason"] == "cancelled"


@pytest.mark.parametrize("change", CLUSTER_CHANGES, ids=CLUSTER_CHANGE_IDS)
def test_a_cluster_change_ends_the_search_with_closed(
    client: TestClient, consumers: LiveConsumers, change: Any
) -> None:
    with client.websocket_connect(URL) as ws:
        open_search(ws)
        consumer = searching(consumers)
        assert change(client).status_code in (200, 204)

        assert ws.receive_json() == {"type": "closed", "reason": "cluster_changed"}
        assert close_code(ws) == 1001

    assert consumer.closed_event.wait(2)
    assert no_search_threads_within(2)


def test_worker_failure_sends_an_error_frame(client: TestClient, consumers: LiveConsumers) -> None:
    with client.websocket_connect(f"{WS}/api/clusters/dev/topics/missing/search") as ws:
        open_search(ws)
        frame = ws.receive_json()
        assert close_code(ws) == 1011

    assert (frame["type"], frame["code"]) == ("error", "topic_not_found")
    assert consumers.created[0].closed


# --- concurrency -------------------------------------------------------------------------------


def test_a_third_concurrent_search_is_refused(client: TestClient, consumers: LiveConsumers) -> None:
    with client.websocket_connect(URL) as first, client.websocket_connect(URL) as second:
        open_search(first)
        open_search(second)
        searching(consumers, 0)
        searching(consumers, 1)

        with client.websocket_connect(URL) as third:
            open_search(third)
            frame = third.receive_json()
            assert close_code(third) == 1008

        assert (frame["type"], frame["code"]) == ("error", "too_many_searches")
        assert len(consumers.created) == 2  # the third never connected

        first.send_text("stop")
        receive_until_end(first)
        assert within(2, lambda: active_searches(client) == 1)

        with client.websocket_connect(URL) as again:  # a slot is free again
            open_search(again)
            searching(consumers, 2)
            again.send_text("stop")
            assert receive_until_end(again)[-1]["reason"] == "cancelled"
        second.send_text("stop")
        receive_until_end(second)


def test_a_refused_request_does_not_hold_a_slot(
    client: TestClient, consumers: LiveConsumers
) -> None:
    for _ in range(3):
        with client.websocket_connect(URL) as ws:
            ws.send_text("{}")
            assert ws.receive_json()["code"] == "validation_failed"
    assert active_searches(client) == 0


# --- truncation --------------------------------------------------------------------------------


def test_match_fields_are_cut_at_64_kib_on_a_utf8_boundary(
    client: TestClient, consumers: LiveConsumers
) -> None:
    # "é" is 2 bytes, so 64 KiB falls between characters only on even offsets: shift it by one
    value = ("hit" + "é" * FIELD_MAX_BYTES).encode()
    with client.websocket_connect(URL) as ws:
        open_search(ws)
        consumer = searching(consumers)
        consumer.feed(
            FakeMessage(offset=0, key=b"k", value=value, headers=[("h", b"x" * 70_000)]),
            eof(0, 5),
            eof(1, 5),
        )
        frames = receive_until_end(ws)

    [match] = [f for f in frames if f["type"] == "match"]
    cut = match["message"]["value"]["data"].encode()
    assert match["message"]["value"]["encoding"] == "utf-8"
    assert len(cut) <= FIELD_MAX_BYTES
    assert len(cut) > FIELD_MAX_BYTES - 4
    assert match["truncated"] == {"value": len(value), "headers": {"0": 70_000}}
    assert match["message"]["key"]["data"] == "k"
    assert len(match["message"]["headers"][0]["value"]["data"]) == FIELD_MAX_BYTES


# --- bad requests ------------------------------------------------------------------------------


def invalid_cases() -> list[Any]:
    needle = {"kind": "value_contains"}
    return [
        pytest.param(
            {"predicate": {**needle, "needle": ""}}, "predicate.needle", id="empty-needle"
        ),
        pytest.param(
            {"predicate": {**needle, "needle": "x" * 1025}}, "predicate.needle", id="long-needle"
        ),
        pytest.param({"predicate": {"kind": "regex", "needle": "x"}}, "predicate.kind", id="kind"),
        pytest.param(
            {"predicate": {"kind": "header_equals", "needle": "x"}},
            "predicate.header",
            id="no-header",
        ),
        pytest.param({"predicate": HIT, "start": "latest"}, "start", id="latest"),
        pytest.param({"predicate": HIT, "start": "offset", "offset": 1}, "partition", id="no-part"),
        pytest.param({"predicate": HIT, "start": "timestamp"}, "timestamp", id="no-timestamp"),
        pytest.param(
            {"predicate": HIT, "start": "timestamp", "timestamp": 5, "end_timestamp": 5},
            "end_timestamp",
            id="end-before-start",
        ),
        pytest.param({"predicate": HIT, "max_scanned": 10_000_001}, "max_scanned", id="scanned"),
        pytest.param({"predicate": HIT, "max_seconds": 301}, "max_seconds", id="seconds"),
        pytest.param({"predicate": HIT, "max_matches": 1001}, "max_matches", id="matches"),
        pytest.param({"predicate": HIT, "colour": "red"}, "colour", id="unknown-field"),
        pytest.param({}, "predicate", id="no-predicate"),
    ]


@pytest.mark.parametrize(("body", "field"), invalid_cases())
def test_an_invalid_first_frame_sends_an_error_with_the_field(
    client: TestClient, consumers: LiveConsumers, body: dict[str, Any], field: str
) -> None:
    with client.websocket_connect(URL) as ws:
        ws.send_text(json.dumps(body))
        frame = ws.receive_json()
        assert close_code(ws) == 1008

    assert (frame["type"], frame["code"], frame["field"]) == ("error", "validation_failed", field)
    assert frame["message"]
    assert consumers.created == []


def test_the_search_term_is_never_echoed_in_an_error(
    client: TestClient, consumers: LiveConsumers
) -> None:
    body = {"predicate": {"kind": "value_contains", "needle": "s3cret-term"}, "max_matches": "x"}
    with client.websocket_connect(URL) as ws:
        ws.send_text(json.dumps(body))
        frame = ws.receive_json()

    assert "s3cret-term" not in json.dumps(frame)


@pytest.mark.parametrize("text", ["not json", "[1, 2]", '"stop"', "null"])
def test_a_first_frame_that_is_not_a_request_object_is_refused(
    client: TestClient, consumers: LiveConsumers, text: str
) -> None:
    with client.websocket_connect(URL) as ws:
        ws.send_text(text)
        frame = ws.receive_json()
        assert close_code(ws) == 1008

    assert (frame["type"], frame["code"]) == ("error", "validation_failed")


def test_a_binary_first_frame_is_refused(client: TestClient, consumers: LiveConsumers) -> None:
    with client.websocket_connect(URL) as ws:
        ws.send_bytes(b"{}")
        frame = ws.receive_json()
        assert close_code(ws) == 1008

    assert frame["code"] == "validation_failed"


def test_no_first_frame_within_the_timeout_is_refused(
    client: TestClient, consumers: LiveConsumers, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(search_api, "FIRST_FRAME_TIMEOUT_S", 0.05)
    with client.websocket_connect(URL) as ws:
        frame = ws.receive_json()
        assert close_code(ws) == 1008

    assert (frame["type"], frame["code"]) == ("error", "validation_failed")


def test_unknown_cluster_sends_an_error_frame(client: TestClient, consumers: LiveConsumers) -> None:
    with client.websocket_connect(f"{WS}/api/clusters/nope/topics/orders/search") as ws:
        open_search(ws)
        frame = ws.receive_json()
        assert close_code(ws) == 1008

    assert (frame["type"], frame["code"]) == ("error", "cluster_not_found")
    assert consumers.created == []
    assert active_searches(client) == 0


# --- local-only guards -------------------------------------------------------------------------


@pytest.mark.parametrize(
    "origin", ["http://evil.example", "null", "http://127.0.0.1:5173", "http://localhost:8000"]
)
def test_foreign_origin_is_refused_before_accept(
    client: TestClient, consumers: LiveConsumers, origin: str
) -> None:
    with (
        pytest.raises(WebSocketDisconnect) as refused,
        client.websocket_connect(URL, headers={"origin": origin}),
    ):
        pass

    assert refused.value.code == 1008
    assert consumers.created == []


def test_same_origin_is_accepted(client: TestClient, consumers: LiveConsumers) -> None:
    with client.websocket_connect(URL, headers={"origin": LOCAL}) as ws:
        open_search(ws)
        searching(consumers)
        ws.send_text("stop")
        assert receive_until_end(ws)[-1]["reason"] == "cancelled"


# --- bridge internals --------------------------------------------------------------------------


def test_a_client_that_leaves_before_sending_its_request_starts_nothing(
    client: TestClient, consumers: LiveConsumers
) -> None:
    with client.websocket_connect(URL):
        pass

    assert consumers.created == []
    assert active_searches(client) == 0


class _Registry:
    def __init__(self, stop_on_register: bool = False):
        self.stop_on_register = stop_on_register
        self.unregistered = 0

    def register_stream(self, name: str, stop: threading.Event) -> None:
        if self.stop_on_register:
            stop.set()

    def unregister_stream(self, name: str, stop: threading.Event) -> None:
        self.unregistered += 1


def _worker(*, started: bool, alive: bool = False) -> Any:
    return SimpleNamespace(
        stop_event=threading.Event(),
        ident=1 if started else None,
        name="kafka-web-search-orders",
        start=lambda: None,
        join=lambda timeout: None,
        is_alive=lambda: alive,
    )


def test_a_connection_closed_before_the_worker_starts_ends_closed() -> None:
    registry = _Registry(stop_on_register=True)

    end = asyncio.run(search_api._run(None, registry, "dev", _worker(started=False)))  # type: ignore[arg-type]

    assert end is CLUSTER_CHANGED
    assert registry.unregistered == 1


def test_a_worker_that_will_not_stop_is_logged(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    async def pump(ws: Any, worker: Any, stop: Any) -> Any:
        return CLIENT_GONE

    monkeypatch.setattr(search_api, "_pump", pump)
    registry = _Registry()

    with caplog.at_level(logging.WARNING, logger=search_api.logger.name):
        end = asyncio.run(
            search_api._run(None, registry, "dev", _worker(started=True, alive=True))  # type: ignore[arg-type]
        )

    assert end is CLIENT_GONE
    assert "did not stop in time" in caplog.text
    assert registry.unregistered == 1


def test_the_client_dropping_mid_send_stops_the_worker(monkeypatch: pytest.MonkeyPatch) -> None:
    class Ws:
        async def receive(self) -> Any:
            await asyncio.Event().wait()  # no client message ever arrives

        async def send_text(self, text: str) -> None:
            raise WebSocketDisconnect(1006)

    monkeypatch.setattr(search_api, "_match_frames", lambda matches: ["frame"])
    worker = _worker(started=True, alive=True)
    worker.matches = queue.SimpleQueue()
    stop = worker.stop_event

    end = asyncio.run(search_api._pump(Ws(), worker, stop))  # type: ignore[arg-type]

    assert end is CLIENT_GONE
    assert stop.is_set()


def test_a_client_that_never_reads_is_treated_as_gone(monkeypatch: pytest.MonkeyPatch) -> None:
    class Ws:
        async def receive(self) -> Any:
            await asyncio.Event().wait()

        async def send_text(self, text: str) -> None:
            await asyncio.Event().wait()  # the socket stays open but nothing is accepted

    monkeypatch.setattr(search_api, "SEND_TIMEOUT_S", 0.05)
    monkeypatch.setattr(search_api, "_match_frames", lambda matches: ["frame"])
    worker = _worker(started=True, alive=True)
    worker.matches = queue.SimpleQueue()
    stop = worker.stop_event

    end = asyncio.run(
        asyncio.wait_for(search_api._pump(Ws(), worker, stop), 5)  # type: ignore[arg-type]
    )

    assert end is CLIENT_GONE
    assert stop.is_set()


def test_the_pump_does_not_spin_while_a_stopped_worker_lingers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class Ws:
        async def receive(self) -> Any:
            return {"type": "websocket.disconnect"}  # the client is gone from the start

    drains = 0

    def match_frames(matches: Any) -> list[str]:
        nonlocal drains
        drains += 1
        return []

    monkeypatch.setattr(search_api, "_match_frames", match_frames)
    monkeypatch.setattr(search_api, "FLUSH_INTERVAL_S", 0.05)
    worker = _worker(started=True)
    worker.matches = queue.SimpleQueue()
    lingering_until = time.monotonic() + 0.4  # the worker needs a poll slice to notice the stop
    worker.is_alive = lambda: time.monotonic() < lingering_until
    worker.error = None
    worker.reason = "cancelled"
    worker.progress = SimpleNamespace(scanned=0, matched=0)

    end = asyncio.run(search_api._pump(Ws(), worker, worker.stop_event))  # type: ignore[arg-type]

    assert end is CLIENT_GONE
    assert drains <= 20  # ~0.4 s / 0.05 s per turn; a spinning loop drains thousands of times


def test_a_lingering_worker_keeps_its_slot_until_its_thread_exits() -> None:
    async def scenario() -> list[int]:
        state = SimpleNamespace(active_searches=0)
        slot = search_api._Slot(state, asyncio.get_running_loop())
        seen = [state.active_searches]
        exit_thread = threading.Event()
        thread = threading.Thread(
            target=lambda: (exit_thread.wait(), slot.release_from_thread()), daemon=True
        )
        thread.start()
        worker = SimpleNamespace(is_alive=thread.is_alive)

        slot.settle(worker)  # the handler is done, the worker is not
        seen.append(state.active_searches)
        exit_thread.set()
        thread.join()
        await asyncio.sleep(0)
        seen.append(state.active_searches)
        slot.settle(worker)  # releasing twice is harmless
        seen.append(state.active_searches)
        return seen

    assert asyncio.run(scenario()) == [1, 1, 0, 0]


def test_a_slot_is_released_at_once_when_no_worker_runs() -> None:
    state = SimpleNamespace(active_searches=0)

    async def scenario() -> None:
        slot = search_api._Slot(state, asyncio.get_running_loop())
        slot.settle(None)

    asyncio.run(scenario())

    assert state.active_searches == 0


class _Receiver:
    def __init__(self, result: str):
        self._result = result

    def done(self) -> bool:
        return True

    def result(self) -> str:
        return self._result


def _finished(reason: str | None, client: str) -> tuple[Any, Any]:
    progress = SimpleNamespace(scanned=3, matched=1)
    worker = SimpleNamespace(error=None, reason=reason, progress=progress)
    return worker, _Receiver(client)


def test_a_worker_that_died_without_a_reason_ends_in_an_error() -> None:
    end = search_api._final(*_finished(None, "stop"))

    assert end.frame is not None
    assert (end.frame["type"], end.frame["code"]) == ("error", "broker_error")
    assert end.code == 1011


def test_a_cancelled_search_whose_client_is_gone_sends_nothing() -> None:
    assert search_api._final(*_finished("cancelled", "gone")) is CLIENT_GONE
