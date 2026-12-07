"""HTTP models for the live stream WebSocket: the query and the frames sent.

No HTTP route uses them, so FastAPI leaves them out of `app.openapi()`; `openapi_dump` adds
`SCHEMA_MODELS`. The frames are assembled as JSON text by `api/stream.py`, never built from these.
"""

from typing import Literal

from pydantic import BaseModel, Field

from kafka_web.api.schemas.messages import MessageView
from kafka_web.services.offsets import INT32_MAX, INT64_MAX


class StreamRequest(BaseModel):
    start: Literal["latest", "offset", "timestamp"] = "latest"  # latest = new messages only
    # start == "offset": required, and so is `partition`
    offset: int | None = Field(None, le=INT64_MAX)
    # start == "timestamp": required (epoch ms)
    timestamp: int | None = Field(None, ge=0, le=INT64_MAX)
    partition: int | None = Field(None, le=INT32_MAX)


class MessagesFrameView(BaseModel):
    """Describes the `messages` frame for the OpenAPI schema; the frame itself is assembled as
    JSON text by `_messages_frame` (each item already serialised) and never built from this."""

    type: Literal["messages"]
    items: list[MessageView]


class DroppedFrameView(BaseModel):
    type: Literal["dropped"]
    count: int


class ErrorFrameView(BaseModel):
    """`AppError.to_body()` plus the frame type."""

    type: Literal["error"]
    code: str
    message: str
    field: str | None = None


class ClosedFrameView(BaseModel):
    type: Literal["closed"]
    reason: Literal["cluster_changed"]


FRAME_MODELS: tuple[type[BaseModel], ...] = (
    MessagesFrameView,
    DroppedFrameView,
    ErrorFrameView,
    ClosedFrameView,
)
SCHEMA_MODELS: tuple[type[BaseModel], ...] = (*FRAME_MODELS, StreamRequest)
