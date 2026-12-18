"""Message-search WebSocket: bridges a `SearchWorker` thread to the browser.

The client's first text frame is the JSON `SearchRequest` (nothing about the search goes in the
URL, so terms stay out of access logs); the text `"stop"` later cancels. Frames sent:
`{"type": "match", "message": MessageView, "truncated": {...} | null}` (one per match),
`{"type": "progress", "scanned", "matched", "elapsed_ms", "rate", "partitions": [...]}` (every
second), `{"type": "end", "reason", "scanned", "matched"}` then close 1000,
`{"type": "error", "code", "message"[, "field"]}` then close, and
`{"type": "closed", "reason": "cluster_changed"}` then close 1001 when the cluster is edited,
deleted or disconnected. At most `MAX_CONCURRENT_SEARCHES` run at once.

The event loop never makes a librdkafka call and never decodes or serialises messages: the worker
thread owns the consumer; decoding, truncating and JSON run in worker threads (`to_thread`).
"""

import asyncio
import contextlib
import json
import logging
import queue
import threading
from typing import Any

from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from pydantic import ValidationError

from kafka_web.api.deps import get_registry
from kafka_web.api.schemas.search import SearchRequest
from kafka_web.api.security import request_is_same_origin
from kafka_web.api.ws_end import (
    CLIENT_GONE,
    CLOSE_ERROR,
    CLOSE_NORMAL,
    CLOSE_POLICY,
    CLUSTER_CHANGED,
    End,
    error_end,
    finish,
)
from kafka_web.errors import (
    AppError,
    BrokerError,
    TooManySearches,
    ValidationFailed,
    validation_failed_from,
)
from kafka_web.kafka.consumer import validate_start
from kafka_web.kafka.registry import ConnectionRegistry
from kafka_web.services.search import (
    MAX_CONCURRENT_SEARCHES,
    POLL_SLICE_S,
    Predicate,
    SearchWorker,
    TruncatedMessage,
    compile_predicate,
    match_view,
)
from kafka_web.services.stream import SETUP_SLICE_S

router = APIRouter()
logger = logging.getLogger(__name__)

FIRST_FRAME_TIMEOUT_S = 10.0
PROGRESS_INTERVAL_S = 1.0
FLUSH_INTERVAL_S = 0.1
BATCH_SIZE = 50  # most matches turned into frames per loop turn
# A worker notices a stop within one poll slice or one setup slice; the margin covers closing the
# consumer and thread scheduling.
JOIN_TIMEOUT_S = max(POLL_SLICE_S, SETUP_SLICE_S) + 2.0
# A client that keeps the socket open but never reads would block a send for ever; past this it is
# treated as gone.
SEND_TIMEOUT_S = 10.0


class _ClientGone(Exception):
    """The client disconnected before sending its request."""


class _Slot:
    """One of the `MAX_CONCURRENT_SEARCHES`, taken on creation and released once, on the loop.

    A worker that outlives its handler (it ignored the stop for longer than `JOIN_TIMEOUT_S`) keeps
    the slot until its thread exits: `release_from_thread` is the worker's `on_exit`.
    """

    def __init__(self, state: Any, loop: asyncio.AbstractEventLoop):
        self._state = state
        self._loop = loop
        self._held = True
        state.active_searches += 1

    def release(self) -> None:
        if self._held:
            self._held = False
            self._state.active_searches -= 1

    def release_from_thread(self) -> None:
        with contextlib.suppress(RuntimeError):  # the loop is closed: the app is going away
            self._loop.call_soon_threadsafe(self.release)

    def settle(self, worker: SearchWorker | None) -> None:
        """The handler is done: release now unless the worker thread still runs and will do it."""
        if worker is None or not worker.is_alive():
            self.release()


async def _read_request(ws: WebSocket) -> tuple[SearchRequest, Predicate]:
    """The first text frame, parsed and validated; any failure is a `validation_failed` error."""
    try:
        message = await asyncio.wait_for(ws.receive(), FIRST_FRAME_TIMEOUT_S)
    except TimeoutError:
        raise ValidationFailed("No search request received within 10 seconds") from None
    if message["type"] == "websocket.disconnect":
        raise _ClientGone
    text = message.get("text")
    if text is None:
        raise ValidationFailed("The search request must be a JSON text frame")
    return _parse(text)


def _parse(text: str) -> tuple[SearchRequest, Predicate]:
    try:
        raw = json.loads(text)
    except ValueError:
        raise ValidationFailed("The search request is not valid JSON") from None
    try:
        params = SearchRequest.model_validate(raw)
    except ValidationError as exc:  # the message never echoes the input (it holds the search term)
        errors = exc.errors(include_url=False, include_input=False, include_context=False)
        raise validation_failed_from(errors) from None
    validate_start(params)
    if (
        params.start == "timestamp"
        and params.timestamp is not None
        and params.end_timestamp is not None
        and params.end_timestamp <= params.timestamp
    ):
        raise ValidationFailed(
            "end_timestamp: must be after the start timestamp", field="end_timestamp"
        )
    predicate = params.predicate
    return params, compile_predicate(predicate.kind, predicate.needle, predicate.header)


@router.websocket("/clusters/{name}/topics/{topic}/search")
async def search(ws: WebSocket, name: str, topic: str) -> None:
    # The HTTP Origin middleware does not see WebSockets, and browsers let any page open one:
    # refuse another origin's page before accepting (the handshake then fails with 403).
    if not request_is_same_origin(ws.scope):
        await ws.close(code=CLOSE_POLICY)
        return
    await ws.accept()
    registry = get_registry(ws)
    try:
        params, predicate = await _read_request(ws)
        if ws.app.state.active_searches >= MAX_CONCURRENT_SEARCHES:
            raise TooManySearches(
                f"At most {MAX_CONCURRENT_SEARCHES} searches can run at once; wait for one to end"
            )
    except _ClientGone:
        return
    except AppError as exc:
        await finish(ws, error_end(exc, CLOSE_POLICY))
        return
    # No await between the check above and taking the slot: it is taken atomically.
    slot = _Slot(ws.app.state, asyncio.get_running_loop())
    worker = None
    try:
        # Connects if needed: 404/409/502/504.
        try:
            connection = await asyncio.to_thread(registry.get, name)
        except AppError as exc:
            await finish(ws, error_end(exc, CLOSE_POLICY if exc.status < 500 else CLOSE_ERROR))
            return
        worker = SearchWorker(
            connection.client_config,
            connection.admin,
            topic,
            params,
            predicate,
            threading.Event(),
            consumer_factory=ws.app.state.consumer_factory,
            clock=ws.app.state.search_clock,
            on_exit=slot.release_from_thread,
        )
        end = await _run(ws, registry, name, worker)
    finally:
        slot.settle(worker)
    await finish(ws, end)


async def _run(ws: WebSocket, registry: ConnectionRegistry, name: str, worker: SearchWorker) -> End:
    """Run the worker until it ends; always stops, joins and unregisters it before returning, so
    the final frame/close reaches the client after the cleanup."""
    stop = worker.stop_event
    registry.register_stream(name, stop)  # sets `stop` at once if the connection was closed
    try:
        if stop.is_set():
            return CLUSTER_CHANGED
        worker.start()
        return await _pump(ws, worker, stop)
    finally:
        stop.set()
        try:
            if worker.ident is not None:  # started
                await asyncio.to_thread(worker.join, JOIN_TIMEOUT_S)
                if worker.is_alive():
                    logger.warning("Search worker %s did not stop in time", worker.name)
        finally:
            registry.unregister_stream(name, stop)


def _match_frames(matches: queue.SimpleQueue[TruncatedMessage]) -> list[str]:
    """Up to BATCH_SIZE queued matches as JSON text frames. Blocking CPU work: runs in a thread."""
    frames = []
    for _ in range(BATCH_SIZE):
        try:
            cut = matches.get_nowait()
        except queue.Empty:
            break
        view, truncated = match_view(cut)
        frames.append(
            f'{{"type":"match","message":{view.model_dump_json()},'
            f'"truncated":{json.dumps(truncated) if truncated else "null"}}}'
        )
    return frames


def _progress_frame(worker: SearchWorker) -> str:
    progress = worker.progress
    elapsed = progress.elapsed()
    scanned = progress.scanned
    return json.dumps(
        {
            "type": "progress",
            "scanned": scanned,
            "matched": progress.matched,
            "elapsed_ms": int(elapsed * 1000),
            "rate": round(scanned / elapsed, 1) if elapsed > 0 else 0.0,
            "partitions": progress.partitions(),
        }
    )


async def _send(ws: WebSocket, text: str) -> None:
    await asyncio.wait_for(ws.send_text(text), SEND_TIMEOUT_S)


async def _wait_a_turn(receiver: "asyncio.Task[str]") -> None:
    """Pause one flush interval; a client message ends the pause early, until the receiver is done
    (then waiting on it would return at once and spin)."""
    if receiver.done():
        await asyncio.sleep(FLUSH_INTERVAL_S)
    else:
        await asyncio.wait([receiver], timeout=FLUSH_INTERVAL_S)


async def _pump(ws: WebSocket, worker: SearchWorker, stop: threading.Event) -> End:
    receiver = asyncio.create_task(_receive(ws, stop))
    loop = asyncio.get_running_loop()
    last_progress = loop.time()
    try:
        while True:
            alive = worker.is_alive()  # before draining: a dead worker's queue is final
            frames = await asyncio.to_thread(_match_frames, worker.matches)
            for text in frames:
                await _send(ws, text)
            if not alive and not frames:
                break
            if alive and loop.time() - last_progress >= PROGRESS_INTERVAL_S:
                last_progress = loop.time()
                await _send(ws, _progress_frame(worker))
            if len(frames) < BATCH_SIZE:  # a full batch is drained again right away
                await _wait_a_turn(receiver)
        return _final(worker, receiver)
    except (WebSocketDisconnect, TimeoutError):  # TimeoutError: a send the client never read
        stop.set()
        return CLIENT_GONE
    finally:
        receiver.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await receiver


def _final(worker: SearchWorker, receiver: "asyncio.Task[str]") -> End:
    """The last frame once the worker is dead and its matches are sent."""
    if worker.error is not None:
        return error_end(worker.error, CLOSE_ERROR)
    reason = worker.reason
    if reason is None:
        return error_end(BrokerError("The search ended unexpectedly"), CLOSE_ERROR)
    client = receiver.result() if receiver.done() else None
    if reason == "cancelled":
        if client == "gone":
            return CLIENT_GONE
        if client != "stop":  # the registry stopped it: the cluster was edited/deleted
            return CLUSTER_CHANGED
    progress = worker.progress
    end = {
        "type": "end",
        "reason": reason,
        "scanned": progress.scanned,
        "matched": progress.matched,
    }
    return End(end, CLOSE_NORMAL)


async def _receive(ws: WebSocket, stop: threading.Event) -> str:
    """Wait for the client's `"stop"` or its disconnect; either stops the worker at once."""
    while True:
        message = await ws.receive()
        if message["type"] == "websocket.disconnect":
            stop.set()
            return "gone"
        if message.get("text") == "stop":
            stop.set()
            return "stop"
