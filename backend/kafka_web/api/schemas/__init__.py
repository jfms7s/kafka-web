"""HTTP models: every request body and response the routers declare (`*Request` / `*View`).

No response model carries secrets. Cluster request bodies use `ClusterInput`."""

from datetime import datetime
from typing import Literal, Self

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from kafka_web.api.schemas.messages import (
    DecodedView,
    HeaderView,
    MessageView,
    SnapshotRequest,
)
from kafka_web.api.schemas.stream import (
    ClosedFrameView,
    DroppedFrameView,
    ErrorFrameView,
    MessagesFrameView,
    StreamRequest,
)
from kafka_web.config.models import SaslMechanism, SecurityProtocol
from kafka_web.errors import ValidationFailed
from kafka_web.services.offsets import INT32_MAX, INT64_MAX

__all__ = [
    "ClosedFrameView",
    "DecodedView",
    "DroppedFrameView",
    "ErrorFrameView",
    "HeaderView",
    "MessageView",
    "MessagesFrameView",
    "SnapshotRequest",
    "StreamRequest",
]


class CertView(BaseModel):
    subject: str
    not_after: datetime


class ClusterView(BaseModel):
    name: str
    env: str
    region: str | None
    bootstrap_servers: str
    security_protocol: SecurityProtocol
    sasl_mechanism: SaslMechanism | None
    sasl_username: str | None
    has_sasl_password: bool
    read_only: bool
    extra: dict[str, str]
    truststore: list[CertView] | None
    usable: bool
    unusable_reason: str | None
    connected: bool


class ConnectionView(BaseModel):
    name: str
    env: str
    region: str | None
    bootstrap_servers: str
    read_only: bool
    connected_at: datetime
    active_streams: int


class StatusView(BaseModel):
    connections: list[ConnectionView]


class ConnectionTestView(BaseModel):
    ok: bool


class TopicSummaryView(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    name: str
    partitions: int
    replication_factor: int
    internal: bool


class TopicListView(BaseModel):
    topics: list[TopicSummaryView]


class PartitionView(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    leader: int  # -1 when the partition has no leader
    replicas: list[int]
    isr: list[int]
    error: str | None = None  # KafkaError name, e.g. LEADER_NOT_AVAILABLE


class ConfigEntryView(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    name: str
    value: str | None
    display_value: str | None
    is_default: bool
    source: str
    sensitive: bool


class TopicConfigView(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    name: str
    partitions: list[PartitionView]
    replication_factor: int
    entries: list[ConfigEntryView]


class GroupSummaryView(BaseModel):
    group_id: str
    state: str
    type: str
    is_simple: bool


class GroupListView(BaseModel):
    groups: list[GroupSummaryView]


class AssignmentView(BaseModel):
    topic: str
    partition: int


class MemberView(BaseModel):
    member_id: str
    client_id: str
    host: str
    assignments: list[AssignmentView]


class OffsetView(BaseModel):
    topic: str
    partition: int
    committed: int | None
    end: int | None
    lag: int | None


class GroupDetailView(BaseModel):
    group_id: str
    state: str
    type: str
    members: list[MemberView]
    offsets: list[OffsetView]


class OffsetListView(BaseModel):
    offsets: list[OffsetView]


class LagErrorView(BaseModel):
    code: str
    message: str


class TopicLagView(BaseModel):
    topic: str
    partitions: int
    lag: int | None
    unknown_partitions: int


class GroupLagView(BaseModel):
    group_id: str
    state: str
    members: int | None
    total_lag: int | None
    unknown_partitions: int
    error: LagErrorView | None
    topics: list[TopicLagView]


class LagOverviewView(BaseModel):
    captured_at: datetime
    total_groups: int
    included_groups: int
    truncated: bool
    groups: list[GroupLagView]


class CreateGroupRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    group_id: str = Field(min_length=1, max_length=255)
    topic: str = Field(min_length=1)
    start: Literal["earliest", "latest"]

    @field_validator("group_id")
    @classmethod
    def _addressable(cls, group_id: str) -> str:
        """Refuse blank or padded ids (the UI trims them) and ids the group routes could never
        reach again (`{group}` is one path segment)."""
        if not group_id.strip():
            raise ValidationFailed("group_id: must not be blank", field="group_id")
        if group_id != group_id.strip():
            raise ValidationFailed(
                "group_id: must not start or end with whitespace", field="group_id"
            )
        if "/" in group_id:
            raise ValidationFailed("group_id: must not contain '/'", field="group_id")
        if group_id in (".", ".."):
            raise ValidationFailed("group_id: '.' and '..' are not allowed", field="group_id")
        return group_id


class CreatedGroupView(BaseModel):
    group_id: str


class PartitionTargetRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    partition: int = Field(ge=0, le=INT32_MAX)
    offset: int | None = Field(
        default=None, ge=0, le=INT64_MAX, description="Required for to_offset, else omitted"
    )


class ResetRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    topic: str = Field(min_length=1)
    strategy: Literal["earliest", "latest", "timestamp", "to_offset", "shift_by"]
    timestamp: int | None = Field(
        default=None, ge=0, le=INT64_MAX, description="Epoch milliseconds"
    )
    partitions: list[PartitionTargetRequest] | None = Field(
        default=None,
        min_length=1,
        description="Partitions to reset (omitted: every partition); to_offset needs it",
    )
    shift: int | None = Field(
        default=None, ge=-INT64_MAX, le=INT64_MAX, description="shift_by only; negative rewinds"
    )
    confirm: str | None = Field(default=None, description="Must equal the group id")

    @model_validator(mode="after")
    def _fields_follow_strategy(self) -> Self:
        entries = self.partitions or []
        ids = [entry.partition for entry in entries]
        if len(set(ids)) != len(ids):
            raise ValidationFailed("partitions: a partition is listed twice", field="partitions")
        self._check_partition_offsets(entries)
        if (self.strategy == "shift_by") != (self.shift is not None):
            raise ValidationFailed(
                "shift: required for shift_by and only allowed there", field="shift"
            )
        return self

    def _check_partition_offsets(self, entries: list[PartitionTargetRequest]) -> None:
        """`to_offset` needs an offset on every entry; every other strategy forbids them."""
        offsets = [entry.offset for entry in entries]
        if self.strategy != "to_offset":
            if any(offset is not None for offset in offsets):
                raise ValidationFailed(
                    "partitions: an offset is only allowed with to_offset", field="partitions"
                )
        elif not entries or None in offsets:
            raise ValidationFailed(
                "partitions: to_offset needs an offset for each partition", field="partitions"
            )

    def service_args(self) -> dict:
        """Keyword arguments for `reset_offsets` / `preview_reset`."""
        entries = self.partitions
        return {
            "partitions": None if entries is None else [e.partition for e in entries],
            "offsets": {e.partition: e.offset for e in entries or [] if e.offset is not None}
            or None,
            "shift": self.shift,
        }


class ResetTargetView(BaseModel):
    topic: str
    partition: int
    current: int | None
    target: int
    clamped: bool


class ResetPreviewView(BaseModel):
    targets: list[ResetTargetView]


class MessageListView(BaseModel):
    messages: list[MessageView]


class PublishRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    key: str | None = None
    value: str
    headers: str | None = Field(default=None, description="A JSON object or key=value lines")
    partition: int | None = Field(default=None, ge=0, le=INT32_MAX)


class PublishedView(BaseModel):
    ok: bool
    partition: int
    offset: int


class RowResultView(BaseModel):
    row: int
    ok: bool
    partition: int | None = None
    offset: int | None = None
    error: str | None = None


class BatchResultView(BaseModel):
    succeeded: int
    failed: int
    results: list[RowResultView]
