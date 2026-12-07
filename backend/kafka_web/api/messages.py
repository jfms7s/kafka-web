"""Message endpoints (spec §3, §5): bounded snapshot reads and publishing (single and bulk)."""

from typing import Annotated

from fastapi import APIRouter, Query, Request
from pydantic import BaseModel, ConfigDict, Field
from starlette.concurrency import run_in_threadpool

from kafka_web.api.deps import RegistryDep, WritableClusterDep, open_connection, require_confirm
from kafka_web.api.uploads import read_upload
from kafka_web.errors import ValidationFailed
from kafka_web.kafka.registry import ConnectionRegistry
from kafka_web.kafka.timeouts import PUBLISH_FLUSH_S
from kafka_web.services import publish as publishing
from kafka_web.services.consume import SnapshotParams, consume_snapshot
from kafka_web.services.decode import MessageView
from kafka_web.services.offsets import INT32_MAX

router = APIRouter()

MAX_UPLOAD_BYTES = 10 * 1024 * 1024  # spec §5: bulk files are at most 10 MB
FLUSH_TIMEOUT_S = PUBLISH_FLUSH_S  # kept as a module attribute: tests patch it


class MessageListView(BaseModel):
    messages: list[MessageView]


@router.get("/clusters/{name}/topics/{topic}/messages")
def snapshot_messages(
    name: str, topic: str, params: Annotated[SnapshotParams, Query()], registry: RegistryDep
) -> MessageListView:
    # A per-request consumer built from the open connection's config; the connection's admin
    # answers the watermark lookup. Resolved here, after `params` is validated: as a dependency
    # its 404/409/502 would beat the 422. Connects the cluster if needed, like the topic routes.
    connection = open_connection(registry, name)
    return MessageListView(
        messages=consume_snapshot(connection.client_config, connection.admin, topic, params)
    )


# --- publishing ------------------------------------------------------------------------------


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


@router.post("/clusters/{name}/topics/{topic}/messages")
def publish_message(
    name: str,
    topic: str,
    body: PublishRequest,
    registry: RegistryDep,
    _cluster: WritableClusterDep,
) -> PublishedView:
    headers = publishing.parse_headers(body.headers)  # before connecting: cheap 422s first
    connection = open_connection(registry, name)
    partitions = publishing.require_topic(connection.admin, topic)
    if body.partition is not None and body.partition >= partitions:
        raise ValidationFailed(
            f"partition: topic {topic!r} has {partitions} partitions", field="partition"
        )
    message = publishing.OutMessage(
        key=None if body.key is None else publishing.encode_text(body.key, "key"),
        value=publishing.encode_text(body.value, "value"),
        headers=headers,
        partition=body.partition,
    )
    partition, offset = publishing.publish_one(connection.producer, topic, message, FLUSH_TIMEOUT_S)
    return PublishedView(ok=True, partition=partition, offset=offset)


_BULK_BODY = {
    "required": True,
    "content": {
        "multipart/form-data": {
            "schema": {
                "type": "object",
                "required": ["file", "confirm"],
                "properties": {
                    "file": {"type": "string", "format": "binary"},
                    "confirm": {"type": "string"},
                    "key_column": {"type": "string"},
                    "value_column": {"type": "string"},
                },
            }
        }
    },
}


def _content_length(request: Request) -> int | None:
    try:
        return int(request.headers["content-length"])
    except (KeyError, ValueError):
        return None


def _publish_bulk(
    registry: ConnectionRegistry,
    name: str,
    topic: str,
    content: bytes,
    key_column: str | None,
    value_column: str | None,
) -> BatchResultView:
    items = publishing.parse_bulk(content, key_column, value_column)
    connection = open_connection(registry, name)
    publishing.require_topic(connection.admin, topic)
    result = publishing.publish(connection.producer, topic, items, FLUSH_TIMEOUT_S)
    return BatchResultView.model_validate(result, from_attributes=True)


# The body is read by hand (an `async` route over `request.stream()`): FastAPI would parse and
# spool the whole upload before running the write guard, and before any size check.
@router.post(
    "/clusters/{name}/topics/{topic}/messages/bulk",
    openapi_extra={"requestBody": _BULK_BODY},
)
async def publish_bulk(
    name: str,
    topic: str,
    request: Request,
    registry: RegistryDep,
    _cluster: WritableClusterDep,
) -> BatchResultView:
    def check_confirm_if_given(fields: dict[str, str]) -> None:
        if "confirm" in fields:  # sent ahead of the file: refuse before reading the file
            require_confirm(topic, fields["confirm"])

    upload = await read_upload(
        request.stream(),
        request.headers.get("content-type", ""),
        max_file_bytes=MAX_UPLOAD_BYTES,
        on_file_start=check_confirm_if_given,
        content_length=_content_length(request),
    )
    require_confirm(topic, upload.fields.get("confirm"))
    if upload.file is None or not upload.file.strip():
        raise ValidationFailed("file: choose a non-empty CSV or JSON file", field="file")
    return await run_in_threadpool(
        _publish_bulk,
        registry,
        name,
        topic,
        upload.file,
        upload.fields.get("key_column") or None,
        upload.fields.get("value_column") or None,
    )
