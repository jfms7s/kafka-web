"""Consumer group endpoints (spec §6)."""

from dataclasses import asdict
from typing import Annotated

from fastapi import APIRouter, Query, Response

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
    OffsetListView,
    ResetPreviewView,
    ResetRequest,
)
from kafka_web.services import groups as group_service

router = APIRouter()


@router.get("/clusters/{name}/groups")
def list_groups(
    name: str, admin: AdminDep, filter: Annotated[str | None, Query()] = None
) -> GroupListView:
    return GroupListView.model_validate(
        {"groups": [asdict(g) for g in group_service.list_groups(admin, filter)]}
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
