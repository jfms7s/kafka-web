"""Models for the message-search WebSocket: the first client frame and the frames sent back.

No HTTP route uses them, so FastAPI leaves them out of `app.openapi()`; `openapi_dump` adds
`SCHEMA_MODELS`. The frames are assembled as JSON by `api/search.py`, never built from these.
"""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from kafka_web.api.schemas.messages import MessageView
from kafka_web.api.schemas.stream import ClosedFrameView, ErrorFrameView
from kafka_web.services.offsets import INT32_MAX, INT64_MAX

SearchKind = Literal["key_equals", "key_contains", "value_contains", "header_equals"]
EndReason = Literal["end_of_range", "max_scanned", "max_seconds", "max_matches", "cancelled"]

NEEDLE_MAX_CHARS = 1024
DEFAULT_MAX_SCANNED = 1_000_000
MAX_MAX_SCANNED = 10_000_000
DEFAULT_MAX_SECONDS = 60.0
MAX_MAX_SECONDS = 300.0
DEFAULT_MAX_MATCHES = 200
MAX_MAX_MATCHES = 1_000


class SearchPredicate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    kind: SearchKind
    # key_equals / key_contains / value_contains: the text looked for (UTF-8 bytes, case-sensitive).
    # header_equals: the header value, which must match exactly.
    needle: str = Field(min_length=1, max_length=NEEDLE_MAX_CHARS)
    # header_equals only: the header name (exact, case-sensitive)
    header: str | None = Field(None, min_length=1, max_length=NEEDLE_MAX_CHARS)


class SearchRequest(BaseModel):
    """The first client text frame. A search always ends: it never follows new messages."""

    model_config = ConfigDict(extra="forbid")

    predicate: SearchPredicate
    start: Literal["earliest", "timestamp", "offset"] = "earliest"
    # start == "offset": required, and so is `partition`
    offset: int | None = Field(None, le=INT64_MAX)
    # start == "timestamp": required (epoch ms)
    timestamp: int | None = Field(None, ge=0, le=INT64_MAX)
    # Optional exclusive end: messages whose offset is below the first at/after this time
    end_timestamp: int | None = Field(None, ge=0, le=INT64_MAX)
    partition: int | None = Field(None, ge=0, le=INT32_MAX)
    max_scanned: int = Field(DEFAULT_MAX_SCANNED, ge=1, le=MAX_MAX_SCANNED)
    max_seconds: float = Field(DEFAULT_MAX_SECONDS, gt=0, le=MAX_MAX_SECONDS)
    max_matches: int = Field(DEFAULT_MAX_MATCHES, ge=1, le=MAX_MAX_MATCHES)


class TruncatedView(BaseModel):
    """Original byte lengths of the fields cut to 64 KiB; absent fields were sent whole."""

    key: int | None = None
    value: int | None = None
    # header index (as a string, from 0) -> original byte length of its value
    headers: dict[str, int] | None = None


class MatchFrameView(BaseModel):
    type: Literal["match"]
    message: MessageView
    truncated: TruncatedView | None


class PartitionProgressView(BaseModel):
    partition: int
    position: int  # the next offset to read
    end: int  # exclusive end of the range


class ProgressFrameView(BaseModel):
    type: Literal["progress"]
    scanned: int
    matched: int
    elapsed_ms: int
    rate: float  # messages scanned per second so far
    partitions: list[PartitionProgressView]


class EndFrameView(BaseModel):
    type: Literal["end"]
    reason: EndReason
    scanned: int
    matched: int


SCHEMA_MODELS: tuple[type[BaseModel], ...] = (
    SearchRequest,
    MatchFrameView,
    ProgressFrameView,
    EndFrameView,
    ErrorFrameView,
    ClosedFrameView,
)
