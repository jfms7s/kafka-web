from pathlib import Path
from typing import Annotated

import pytest
from fastapi import Depends
from fastapi.dependencies.models import Dependant
from fastapi.routing import APIRoute, iter_route_contexts
from fastapi.testclient import TestClient
from starlette.routing import Mount

from kafka_web.api.app import SpaStaticFiles, create_app
from kafka_web.api.deps import require_confirm, writable_cluster
from kafka_web.config.models import ClusterConfig, ClusterInput
from kafka_web.config.secrets import SecretStore
from kafka_web.config.store import ClusterStore
from kafka_web.errors import Forbidden, ValidationFailed
from kafka_web.kafka.registry import ConnectionRegistry
from tests.conftest import MemoryKeyring

UNSAFE_METHODS = {"POST", "PUT", "DELETE", "PATCH"}
# Unsafe, but they change kafka-web's own cluster list or connections, never Kafka: they must
# keep working on read-only clusters.
CLUSTER_MANAGEMENT_ROUTES = {
    ("POST", "/api/clusters"),
    ("POST", "/api/clusters/test"),
    ("PUT", "/api/clusters/{name}"),
    ("DELETE", "/api/clusters/{name}"),
    ("POST", "/api/clusters/{name}/connect"),
    ("POST", "/api/clusters/{name}/disconnect"),
}
# The routes guarded today, so the walk below can't pass by finding nothing.
KNOWN_GUARDED_ROUTES = {
    ("POST", "/api/clusters/{name}/groups"),
    ("POST", "/api/clusters/{name}/groups/{group}/reset/preview"),
    ("POST", "/api/clusters/{name}/groups/{group}/reset"),
    ("DELETE", "/api/clusters/{name}/groups/{group}"),
    ("POST", "/api/clusters/{name}/topics/{topic}/messages"),
    ("POST", "/api/clusters/{name}/topics/{topic}/messages/bulk"),
}


@pytest.fixture
def store(tmp_path: Path, memory_keyring: MemoryKeyring) -> ClusterStore:
    store = ClusterStore(tmp_path / "cfg", SecretStore(memory_keyring))
    store.create(ClusterInput(name="prd", env="prd", bootstrap_servers="b:9092", read_only=True))
    store.create(ClusterInput(name="dev", env="dev", bootstrap_servers="b:9092"))
    # A production env with no read_only is read-only by default.
    store.create(ClusterInput(name="prod-eu", env="prod", bootstrap_servers="b:9092"))
    return store


@pytest.fixture
def client(store: ClusterStore):
    app = create_app(store=store, registry=ConnectionRegistry(store))

    @app.post("/api/clusters/{name}/write-probe")
    def write_probe(cfg: Annotated[ClusterConfig, Depends(writable_cluster)]) -> dict[str, str]:
        return {"cluster": cfg.name}

    with TestClient(app, base_url="http://127.0.0.1:8000") as client:
        yield client


def test_writable_cluster_rejects_read_only(store: ClusterStore):
    with pytest.raises(Forbidden) as info:
        writable_cluster("prd", store)
    assert info.value.code == "read_only_cluster"
    assert info.value.status == 403


def test_writable_cluster_returns_config(store: ClusterStore):
    assert writable_cluster("dev", store).name == "dev"


def test_writable_cluster_over_http(client: TestClient):
    response = client.post("/api/clusters/prd/write-probe")
    assert response.status_code == 403
    assert response.json()["code"] == "read_only_cluster"
    assert client.post("/api/clusters/dev/write-probe").json() == {"cluster": "dev"}
    assert client.post("/api/clusters/nope/write-probe").json()["code"] == "cluster_not_found"


def _depends_on(dependant: Dependant, call: object) -> bool:
    return any(dep.call is call or _depends_on(dep, call) for dep in dependant.dependencies)


def test_every_kafka_write_route_requires_writable_cluster(store: ClusterStore):
    """The guard is opt-in per route: a new unsafe route must declare it or be allowlisted."""
    app = create_app(store=store, registry=ConnectionRegistry(store))
    # `app.routes` holds included routers unexpanded; their contexts carry the full path and the
    # effective dependencies (the route's own plus any given to `include_router`).
    unsafe = {
        (method, route.path): route.dependant
        for route in iter_route_contexts(app.routes)
        if isinstance(route.original_route, APIRoute)
        for method in route.methods & UNSAFE_METHODS
    }
    # The walk does not look inside mounted apps; only the static SPA mount may exist.
    mounts = [route for route in app.routes if isinstance(route, Mount)]
    assert all(isinstance(mount.app, SpaStaticFiles) for mount in mounts), "unchecked mount"
    assert unsafe.keys() >= CLUSTER_MANAGEMENT_ROUTES, "stale allowlist entry"
    guarded = {key for key, dep in unsafe.items() if _depends_on(dep, writable_cluster)}
    assert unsafe.keys() - guarded - CLUSTER_MANAGEMENT_ROUTES == set(), "unguarded write route"
    assert guarded >= KNOWN_GUARDED_ROUTES


def test_require_confirm_matches():
    require_confirm("g1", "g1")


@pytest.mark.parametrize("given", ["g2", None, "", " g1", "G1"])
def test_require_confirm_mismatch(given: str | None):
    with pytest.raises(ValidationFailed) as info:
        require_confirm("g1", given)
    assert info.value.code == "confirmation_mismatch"
    assert info.value.field == "confirm"
    assert info.value.status == 422


def test_production_cluster_without_read_only_refuses_a_reset(client: TestClient):
    response = client.post(
        "/api/clusters/prod-eu/groups/g1/reset",
        json={"topic": "t", "strategy": "latest", "confirm": "g1"},
    )
    assert response.status_code == 403
    assert response.json()["code"] == "read_only_cluster"
