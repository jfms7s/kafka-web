"""HTTP models for messages: the snapshot query and the decoded message payloads.

Pydantic on purpose: `services/decode.py` builds them directly (up to 10,000 per snapshot and every
live-stream batch), so there is no per-message conversion from a service dataclass.
"""

from typing import Literal

from pydantic import BaseModel, Field

from kafka_web.services.offsets import INT32_MAX, INT64_MAX, StartMode

Encoding = Literal["utf-8", "base64", "null"]
TimestampType = Literal["create", "log_append", "none"]


class SnapshotRequest(BaseModel):
    count: int = Field(100, ge=1, le=10_000)
    timeout: float = Field(10, ge=1, le=60)
    start: StartMode = "latest"
    # start == "offset": required, and so is `partition`
    offset: int | None = Field(None, le=INT64_MAX)
    # start == "timestamp": required (epoch ms). Negative values are ListOffsets sentinels
    # (-1 latest, -2 earliest, -3 max timestamp), not times.
    timestamp: int | None = Field(None, ge=0, le=INT64_MAX)
    partition: int | None = Field(None, le=INT32_MAX)


class DecodedView(BaseModel):
    encoding: Encoding
    data: str | None  # text for utf-8, base64 text for base64, None for null
    is_json: bool


class HeaderView(BaseModel):
    key: str
    value: DecodedView


class MessageView(BaseModel):
    partition: int
    offset: int
    timestamp: int | None
    timestamp_type: TimestampType
    key: DecodedView
    value: DecodedView
    headers: list[HeaderView]
