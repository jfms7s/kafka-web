"""Live stream WebSocket (spec §4): bridges a live-stream worker thread to the browser.

Frames sent: `{"type": "messages", "items": [...]}` (at most 100 per frame and about 4 Mi characters
of JSON, unless one message alone is bigger; flushed at least every 100 ms), `{"type": "dropped",
"count": n}` (the bounded queue overflowed, by count or by bytes), `{"type": "error", "code",
"message"[, "field"]}` then close, and `{"type": "closed", "reason": "cluster_changed"}` then close
1001 when the cluster is edited, deleted or disconnected. The client may send the text `"stop"`;
any other text is ignored.

The event loop never makes a librdkafka call and never decodes or serialises messages: the worker
thread owns the consumer, and draining + decoding + JSON (`encode_batch`) as well as the blocking
registry/join calls run in worker threads (`to_thread`); the loop only sends ready text frames.
"""

import asyncio
import contextlib
import json
import logging
import threading
from dataclasses import dataclass
from typing import Any, Literal, Protocol

from confluent_kafka import Message
from fastapi import APIRouter, WebSocket, WebSocketDisconnect, status
from pydantic import BaseModel, ValidationError

from kafka_web.api.deps import get_registry
from kafka_web.api.security import request_is_same_origin
from kafka_web.errors import AppError, BrokerError, validation_failed_from
from kafka_web.kafka.consumer import validate_start
from kafka_web.kafka.registry import ConnectionRegistry
from kafka_web.services.decode import MessageView, to_message_view
from kafka_web.services.stream import (
    WORST_CASE_STOP_S,
    BoundedDropQueue,
    StreamParams,
    StreamWorker,
)

router = APIRouter()
logger = logging.getLogger(__name__)

BATCH_SIZE = 100
FLUSH_INTERVAL_S = 0.1
# A message frame is closed once its JSON passes this many characters (a single message bigger than
# it goes alone). Characters, not UTF-8 bytes: non-ASCII is not escaped, so a frame can reach about
# 4x this on the wire (~16 MiB). Building one frame blocks a thread for time proportional to its
# size (~1 s for 291 MB) and the event loop sends it whole; this keeps both small and costs nothing
# on normal topics.
FRAME_MAX_CHARS = 4 * 1024 * 1024
# The worker needs at most WORST_CASE_STOP_S to notice the stop; the margin covers closing the
# consumer and thread scheduling.
JOIN_TIMEOUT_S = WORST_CASE_STOP_S + 1.0


class MessagesFrame(BaseModel):
    """Describes the `messages` frame for the OpenAPI schema; the frame itself is assembled as
    JSON text by `_messages_frame` (each item already serialised) and never built from this."""

    type: Literal["messages"]
    items: list[MessageView]


class DroppedFrame(BaseModel):
    type: Literal["dropped"]
    count: int


class ErrorFrame(BaseModel):
    """`AppError.to_body()` plus the frame type."""

    type: Literal["error"]
    code: str
    message: str
    field: str | None = None


class ClosedFrame(BaseModel):
    type: Literal["closed"]
    reason: Literal["cluster_changed"]


FRAME_MODELS: tuple[type[BaseModel], ...] = (MessagesFrame, DroppedFrame, ErrorFrame, ClosedFrame)
# The stream's query parameters; the models above are not used by any HTTP route, so FastAPI
# leaves them (and `StreamParams`) out of `app.openapi()`: `openapi_dump` adds them.
SCHEMA_MODELS: tuple[type[BaseModel], ...] = (*FRAME_MODELS, StreamParams)

_CLOSE_NORMAL = status.WS_1000_NORMAL_CLOSURE
_CLOSE_GOING_AWAY = status.WS_1001_GOING_AWAY
_CLOSE_POLICY = status.WS_1008_POLICY_VIOLATION
_CLOSE_ERROR = status.WS_1011_INTERNAL_ERROR


@dataclass(frozen=True)
class _End:
    """How a stream ends: an optional last frame, then an optional close code (None: the
    client is already gone)."""

    frame: dict[str, Any] | None = None
    code: int | None = None


_CLIENT_STOPPED = _End(code=_CLOSE_NORMAL)
_CLIENT_GONE = _End()
_CLUSTER_CHANGED = _End({"type": "closed", "reason": "cluster_changed"}, _CLOSE_GOING_AWAY)


class _Worker(Protocol):
    """What the bridge needs from a worker thread: the queue it fills, the event that stops it,
    the error it died of, and the `threading.Thread` lifecycle."""

    @property
    def queue(self) -> BoundedDropQueue[Message]: ...
    @property
    def stop_event(self) -> threading.Event: ...
    @property
    def error(self) -> AppError | None: ...
    @property
    def ident(self) -> int | None: ...
    @property
    def name(self) -> str: ...
    def start(self) -> None: ...
    def join(self, timeout: float | None = None) -> None: ...
    def is_alive(self) -> bool: ...


@dataclass(frozen=True)
class Batch:
    frames: list[str]  # JSON text frames, in send order
    count: int  # messages drained into them


def encode_batch(queue: BoundedDropQueue[Message], max_items: int = BATCH_SIZE) -> Batch:
    """Drain up to `max_items` raw messages and build the text frames for them.

    Blocking CPU work (decoding, JSON): the bridge runs it in a worker thread. Only the messages
    that survived the queue's drop-oldest policy are ever decoded.
    """
    raw, dropped = queue.drain(max_items)
    frames = []
    if dropped:
        frames.append(json.dumps({"type": "dropped", "count": dropped}))
    items: list[str] = []
    size = 0
    for msg in raw:
        item = to_message_view(msg).model_dump_json()
        if items and size + len(item) > FRAME_MAX_CHARS:
            frames.append(_messages_frame(items))
            items, size = [], 0
        items.append(item)
        size += len(item)
    if items:
        frames.append(_messages_frame(items))
    return Batch(frames, len(raw))


def _messages_frame(items: list[str]) -> str:
    return f'{{"type":"messages","items":[{",".join(items)}]}}'


def _error_end(exc: AppError, code: int) -> _End:
    return _End({"type": "error", **exc.to_body()}, code)


def _parse(
    start: str, offset: str | None, timestamp: str | None, partition: str | None
) -> StreamParams:
    """Validate the raw query strings; any failure is a 422-style error frame, never a refused
    handshake (FastAPI would reject a typed parameter before the endpoint could answer)."""
    raw = {"start": start, "offset": offset, "timestamp": timestamp, "partition": partition}
    try:
        params = StreamParams.model_validate(raw)
    except ValidationError as exc:  # the message never echoes the input
        errors = exc.errors(include_url=False, include_input=False, include_context=False)
        raise validation_failed_from(errors) from None
    validate_start(params)
    return params


@router.websocket("/clusters/{name}/topics/{topic}/stream")
async def stream(
    ws: WebSocket,
    name: str,
    topic: str,
    start: str = "latest",
    offset: str | None = None,  # strings on purpose: see _parse
    timestamp: str | None = None,
    partition: str | None = None,
) -> None:
    # The HTTP Origin middleware does not see WebSockets, and browsers let any page open one:
    # refuse another origin's page before accepting (the handshake then fails with 403).
    if not request_is_same_origin(ws.scope):
        await ws.close(code=_CLOSE_POLICY)
        return
    await ws.accept()
    registry = get_registry(ws)
    try:
        params = _parse(start, offset, timestamp, partition)
        # Connects if needed: 404/409/502/504. The open connection holds the client config and
        # the admin the worker's watermark lookup uses; no second read of the config store.
        connection = await asyncio.to_thread(registry.get, name)
    except AppError as exc:
        await _finish(ws, _error_end(exc, _CLOSE_POLICY if exc.status < 500 else _CLOSE_ERROR))
        return
    worker = StreamWorker(
        connection.client_config,
        connection.admin,
        topic,
        params,
        BoundedDropQueue(),
        threading.Event(),
        consumer_factory=ws.app.state.consumer_factory,
        poll_interval=ws.app.state.stream_poll_interval,
    )
    end = await _run(ws, registry, name, worker)
    await _finish(ws, end)


async def _run(ws: WebSocket, registry: ConnectionRegistry, name: str, worker: _Worker) -> _End:
    """Run the worker for as long as the stream lives; always stops, joins and unregisters it
    before returning, so the final frame/close reaches the client after the cleanup."""
    stop, queue = worker.stop_event, worker.queue
    # Brief lock acquisitions only, safe on the loop. Sets `stop` at once when the connection
    # was closed (edit/delete/disconnect) since `registry.get` above.
    registry.register_stream(name, stop)
    try:
        if stop.is_set():
            return _CLUSTER_CHANGED
        worker.start()
        return await _pump(ws, queue, worker, stop)
    finally:
        stop.set()  # the worker exits within one poll interval and closes its consumer
        try:
            if worker.ident is not None:  # started
                # Cancelled handlers (server shutdown) skip the wait; the daemon still exits.
                await asyncio.to_thread(worker.join, JOIN_TIMEOUT_S)
                if worker.is_alive():
                    logger.warning("Live stream worker %s did not stop in time", worker.name)
        finally:
            registry.unregister_stream(name, stop)


async def _pump(
    ws: WebSocket, queue: BoundedDropQueue[Message], worker: _Worker, stop: threading.Event
) -> _End:
    receiver = asyncio.create_task(_receive(ws, stop))
    try:
        while True:
            alive = worker.is_alive()  # before draining: a dead worker's queue is final
            batch = await asyncio.to_thread(encode_batch, queue)
            for text in batch.frames:
                await ws.send_text(text)
            if receiver.done():
                return receiver.result()
            if stop.is_set():  # set by the registry: the cluster was edited/deleted/disconnected
                return _CLUSTER_CHANGED
            if not alive and batch.count < BATCH_SIZE:
                error = worker.error or BrokerError("The live stream ended unexpectedly")
                return _error_end(error, _CLOSE_ERROR)
            if batch.count < BATCH_SIZE:  # a full batch is flushed again right away
                await asyncio.wait([receiver], timeout=FLUSH_INTERVAL_S)
    except WebSocketDisconnect:
        stop.set()
        return _CLIENT_GONE
    finally:
        receiver.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await receiver


async def _receive(ws: WebSocket, stop: threading.Event) -> _End:
    """Wait for the client's `"stop"` or its disconnect; either stops the worker at once."""
    while True:
        message = await ws.receive()
        if message["type"] == "websocket.disconnect":
            stop.set()
            return _CLIENT_GONE
        if message.get("text") == "stop":
            stop.set()
            return _CLIENT_STOPPED


async def _finish(ws: WebSocket, end: _End) -> None:
    """Send the last frame and close; the client may already be gone, which is fine."""
    with contextlib.suppress(WebSocketDisconnect, RuntimeError):
        if end.frame is not None:
            await ws.send_json(end.frame)
        if end.code is not None:
            await ws.close(code=end.code)
