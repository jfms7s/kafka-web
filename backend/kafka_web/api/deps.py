"""Request-scoped dependencies shared by every router: app singletons, the write guard and the
cluster's Kafka clients.

How a route gets its Kafka client:
- A route with nothing to validate first declares `admin: AdminDep`.
- A route with cheap checks (request body, query model, typed confirmation) calls
  `open_connection(registry, name)` itself after them. FastAPI resolves dependencies before it
  validates the query and body, so a dependency would connect (up to 10 s, or a 502) before the
  422 it should answer. Write routes declare `WritableClusterDep` too, which needs no connection.
- Either way an HTTP route's connection comes from `open_connection`, never from `registry.get`,
  so a request racing an edit, delete or disconnect is retried once and then answered 409
  `cluster_changed`. (The live stream calls `registry.get` itself; `register_stream` then ends a
  stream whose connection was closed.)
"""

from typing import Annotated

from confluent_kafka.admin import AdminClient
from fastapi import Depends
from starlette.requests import HTTPConnection

from kafka_web.config.models import ClusterConfig
from kafka_web.config.store import ClusterStore
from kafka_web.errors import Conflict, Forbidden, ValidationFailed
from kafka_web.kafka.registry import ClusterConnection, ConnectionRegistry
from kafka_web.services.clusters import ClusterManager


# `HTTPConnection`, not `Request`: the WebSocket route calls these too.
def get_store(connection: HTTPConnection) -> ClusterStore:
    return connection.app.state.store


def get_registry(connection: HTTPConnection) -> ConnectionRegistry:
    return connection.app.state.registry


def get_cluster_manager(connection: HTTPConnection) -> ClusterManager:
    return connection.app.state.clusters


StoreDep = Annotated[ClusterStore, Depends(get_store)]
RegistryDep = Annotated[ConnectionRegistry, Depends(get_registry)]
ClusterManagerDep = Annotated[ClusterManager, Depends(get_cluster_manager)]


def writable_cluster(name: str, store: StoreDep) -> ClusterConfig:
    """The cluster named in the path, provided it accepts write actions (spec §1.5)."""
    cfg = store.get(name)
    if cfg.read_only:
        raise Forbidden(f"Cluster {name!r} is read-only", code="read_only_cluster")
    return cfg


WritableClusterDep = Annotated[ClusterConfig, Depends(writable_cluster)]


def require_confirm(expected: str, given: str | None) -> None:
    """Typed confirmation: `given` must equal the target name exactly."""
    if given != expected:
        raise ValidationFailed(
            f"confirm: type {expected!r} to confirm this action",
            code="confirmation_mismatch",
            field="confirm",
        )


def open_connection(registry: ConnectionRegistry, name: str) -> ClusterConnection:
    """The cluster's connection for a request. One that was closed by a concurrent edit, delete or
    disconnect after we got it is fetched again (reconnecting); closed again → 409."""
    connection = registry.get(name)
    if connection.closed:
        connection = registry.get(name)
        if connection.closed:
            raise Conflict(
                f"Cluster {name!r} was changed during the request; try again",
                code="cluster_changed",
            )
    return connection


def admin_for_cluster(name: str, registry: RegistryDep) -> AdminClient:
    """The admin client of the cluster named in the path, through `open_connection`."""
    return open_connection(registry, name).admin


AdminDep = Annotated[AdminClient, Depends(admin_for_cluster)]
