"""Consumer group endpoints."""

import csv
import io
import re
from collections.abc import Iterator
from dataclasses import asdict
from typing import Annotated

from fastapi import APIRouter, Query, Response
from fastapi.responses import StreamingResponse

from kafka_web.api.deps import (
    AdminDep,
    RegistryDep,
    WritableClusterDep,
    open_connection,
    require_confirm,
)
from kafka_web.api.schemas import (
    CreatedGroupView,
    CreateGroupRequest,
    GroupDetailView,
    GroupListView,
    LagOverviewView,
    OffsetListView,
    ResetPreviewView,
    ResetRequest,
)
from kafka_web.services import groups as group_service
from kafka_web.services.lag import LagOverview, lag_overview

router = APIRouter()


@router.get("/clusters/{name}/groups")
def list_groups(
    name: str, admin: AdminDep, filter: Annotated[str | None, Query()] = None
) -> GroupListView:
    return GroupListView.model_validate(
        {"groups": [asdict(g) for g in group_service.list_groups(admin, filter)]}
    )


# Not under /groups/...: a group may be named `lag`, which would clash with `/groups/{group}`.
@router.get("/clusters/{name}/lag")
def cluster_lag(
    name: str, admin: AdminDep, filter: Annotated[str | None, Query()] = None
) -> LagOverviewView:
    """Every group's total and per-topic lag, one batched end-offsets read; read-only."""
    overview = lag_overview(admin, filter)
    return LagOverviewView.model_validate(
        {
            **asdict(overview),
            "groups": [
                {k: v for k, v in asdict(g).items() if k != "offsets"} for g in overview.groups
            ],
        }
    )


_FORMULA_STARTS = ("=", "+", "-", "@")
_CSV_HEADER = ["group", "topic", "partition", "committed", "end", "lag", "captured_at", "error"]


def _text_cell(value: str) -> str:
    """A name safe to open in a spreadsheet: a leading formula character gets a `'` prefix."""
    return f"'{value}" if value.startswith(_FORMULA_STARTS) else value


def _number_cell(value: int | None) -> int | str:
    return "" if value is None else value


def _csv_rows(overview: LagOverview) -> Iterator[list[str | int]]:
    captured = overview.captured_at.isoformat(timespec="milliseconds").replace("+00:00", "Z")
    yield list(_CSV_HEADER)
    for group in overview.groups:  # already sorted by group id, topic and partition
        name = _text_cell(group.group_id)
        if group.error is not None:
            yield [name, "", "", "", "", "", captured, group.error.code]
        for o in group.offsets:
            yield [
                name,
                _text_cell(o.topic),
                o.partition,
                _number_cell(o.committed),
                _number_cell(o.end),
                _number_cell(o.lag),
                captured,
                "",
            ]


def _csv_stream(overview: LagOverview) -> Iterator[str]:
    for row in _csv_rows(overview):
        line = io.StringIO()
        csv.writer(line).writerow(row)  # RFC 4180: quotes only where needed, CRLF line ends
        yield line.getvalue()


@router.get("/clusters/{name}/lag/offsets.csv")
def cluster_offsets_csv(
    name: str, admin: AdminDep, filter: Annotated[str | None, Query()] = None
) -> StreamingResponse:
    """One row per committed partition of every group, with the capture time; 422 over the cap."""
    overview = lag_overview(admin, filter, refuse_over_cap=True)
    stamp = overview.captured_at.strftime("%Y%m%dT%H%M%SZ")
    safe_name = re.sub(r"[^A-Za-z0-9._-]", "_", name)
    return StreamingResponse(
        _csv_stream(overview),
        media_type="text/csv",
        headers={"Content-Disposition": f'attachment; filename="{safe_name}-offsets-{stamp}.csv"'},
    )


@router.get("/clusters/{name}/groups/{group}")
def describe_group(name: str, group: str, admin: AdminDep) -> GroupDetailView:
    detail = asdict(group_service.describe_group(admin, group))
    for member in detail["members"]:  # (topic, partition) pairs → objects, friendlier for clients
        member["assignments"] = [{"topic": t, "partition": p} for t, p in member["assignments"]]
    return GroupDetailView.model_validate(detail)


# The write routes below connect in their body, after the request body and the confirmation are
# checked: an `AdminDep` would connect before them (see `kafka_web.api.deps`).


@router.post("/clusters/{name}/groups", status_code=201)
def create_group(
    name: str, body: CreateGroupRequest, registry: RegistryDep, _cluster: WritableClusterDep
) -> CreatedGroupView:
    admin = open_connection(registry, name).admin
    group_service.create_group(admin, body.group_id, body.topic, body.start)
    return CreatedGroupView(group_id=body.group_id)


@router.post("/clusters/{name}/groups/{group}/reset/preview")
def preview_reset(
    name: str, group: str, body: ResetRequest, registry: RegistryDep, _cluster: WritableClusterDep
) -> ResetPreviewView:
    """The targets a reset with this body would commit; commits nothing, ignores `confirm`."""
    admin = open_connection(registry, name).admin
    targets = group_service.preview_reset(
        admin, group, body.topic, body.strategy, body.timestamp, **body.service_args()
    )
    return ResetPreviewView.model_validate({"targets": [asdict(t) for t in targets]})


@router.post("/clusters/{name}/groups/{group}/reset")
def reset_offsets(
    name: str, group: str, body: ResetRequest, registry: RegistryDep, _cluster: WritableClusterDep
) -> OffsetListView:
    require_confirm(group, body.confirm)
    admin = open_connection(registry, name).admin
    offsets = group_service.reset_offsets(
        admin, group, body.topic, body.strategy, body.timestamp, **body.service_args()
    )
    return OffsetListView.model_validate({"offsets": [asdict(o) for o in offsets]})


@router.delete("/clusters/{name}/groups/{group}", status_code=204)
def delete_group(
    name: str,
    group: str,
    registry: RegistryDep,
    _cluster: WritableClusterDep,
    confirm: Annotated[str | None, Query()] = None,
) -> Response:
    require_confirm(group, confirm)
    admin = open_connection(registry, name).admin
    group_service.delete_group(admin, group)
    return Response(status_code=204)
