"""What the stream and search WebSockets share: how a socket ends and the frame that says so."""

import contextlib
from dataclasses import dataclass
from typing import Any

from fastapi import WebSocket, WebSocketDisconnect, status

from kafka_web.errors import AppError

CLOSE_NORMAL = status.WS_1000_NORMAL_CLOSURE
CLOSE_GOING_AWAY = status.WS_1001_GOING_AWAY
CLOSE_POLICY = status.WS_1008_POLICY_VIOLATION
CLOSE_ERROR = status.WS_1011_INTERNAL_ERROR


@dataclass(frozen=True)
class End:
    """How a socket ends: an optional last frame, then an optional close code (None: the client
    is already gone)."""

    frame: dict[str, Any] | None = None
    code: int | None = None


CLIENT_GONE = End()
CLUSTER_CHANGED = End({"type": "closed", "reason": "cluster_changed"}, CLOSE_GOING_AWAY)


def error_end(exc: AppError, code: int) -> End:
    return End({"type": "error", **exc.to_body()}, code)


async def finish(ws: WebSocket, end: End) -> None:
    """Send the last frame and close; the client may already be gone, which is fine."""
    with contextlib.suppress(WebSocketDisconnect, RuntimeError):
        if end.frame is not None:
            await ws.send_json(end.frame)
        if end.code is not None:
            await ws.close(code=end.code)
