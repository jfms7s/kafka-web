"""Serving the built frontend: SPA fallback that never shadows or masks the API."""

import re
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from kafka_web.api.app import SpaStaticFiles, create_app
from kafka_web.config.secrets import SecretStore
from kafka_web.config.store import ClusterStore
from kafka_web.kafka.registry import ConnectionRegistry
from tests.conftest import MemoryKeyring

INDEX = '<!doctype html><div id="root"></div>'
LOCAL = "http://127.0.0.1:8000"


@pytest.fixture
def static_dir(tmp_path: Path) -> Path:
    root = tmp_path / "dist"
    (root / "assets").mkdir(parents=True)
    (root / "index.html").write_text(INDEX)
    (root / "assets" / "a.js").write_text("console.log(1)")
    return root


@pytest.fixture
def client(tmp_path: Path, static_dir: Path, memory_keyring: MemoryKeyring):
    store = ClusterStore(tmp_path / "cfg", SecretStore(memory_keyring))
    app = create_app(store=store, registry=ConnectionRegistry(store), static_dir=static_dir)
    with TestClient(app, base_url=LOCAL) as client:
        yield client


def test_root_serves_index(client: TestClient) -> None:
    response = client.get("/")
    assert response.status_code == 200
    assert response.text == INDEX


@pytest.mark.parametrize(
    "path",
    [
        "/c/x/topics",
        "/clusters/new",
        "/clusters/x/edit",
        "/c/x/topics/some.topic",
        "/c/x/groups/g.v2",
        "/c/x/nope",  # unknown routes under the client's prefixes reach the in-app not-found page
        "/C/x/topics",  # the client router matches case-insensitively
    ],
)
def test_deep_links_fall_back_to_index(client: TestClient, path: str) -> None:
    response = client.get(path)
    assert response.status_code == 200
    assert response.text == INDEX
    assert response.headers["content-type"].startswith("text/html")


def test_asset_is_served_as_file(client: TestClient) -> None:
    response = client.get("/assets/a.js")
    assert response.status_code == 200
    assert response.text == "console.log(1)"


def test_missing_asset_is_404_not_index(client: TestClient) -> None:
    assert client.get("/assets/missing.js").status_code == 404


@pytest.mark.parametrize("path", ["/api/nope", "/api", "/api/clusters/x/nope"])
def test_unknown_api_path_is_json_404(client: TestClient, path: str) -> None:
    response = client.get(path)
    assert response.status_code == 404
    assert response.json()["code"] == "not_found"


@pytest.mark.parametrize(
    "path",
    ["/favicon.ico", "/missing.js", "/robots.txt", "/nope", "/API/x", "/Api", "/ASSETS/a.js"],
)
def test_path_outside_client_routes_is_json_404_not_index(client: TestClient, path: str) -> None:
    response = client.get(path)
    assert response.status_code == 404
    assert response.json()["code"] == "not_found"
    assert_cannot_be_framed(response)


def test_api_routes_are_not_shadowed(client: TestClient) -> None:
    response = client.get("/api/clusters")
    assert response.status_code == 200
    assert response.json() == []


def test_security_middleware_still_covers_static(client: TestClient) -> None:
    refused = client.get("/", headers={"host": "evil.example"})
    assert refused.status_code == 400
    assert refused.json()["code"] == "invalid_host"
    forbidden = client.post("/c/x", headers={"origin": "https://evil.example"})
    assert forbidden.status_code == 403
    assert forbidden.json()["code"] == "forbidden_origin"


def assert_cannot_be_framed(response) -> None:
    assert response.headers["x-frame-options"] == "DENY"
    assert "frame-ancestors 'none'" in response.headers["content-security-policy"]


@pytest.mark.parametrize("path", ["/", "/c/x/topics", "/assets/a.js"])
def test_app_shell_and_assets_forbid_framing(client: TestClient, path: str) -> None:
    response = client.get(path)
    assert response.status_code == 200
    assert_cannot_be_framed(response)


def test_unknown_api_path_404_forbids_framing(client: TestClient) -> None:
    response = client.get("/api/nope")
    assert response.status_code == 404
    assert_cannot_be_framed(response)


@pytest.mark.parametrize("path", ["/", "/index.html", "/clusters/new", "/c/x/topics/some.topic"])
def test_app_shell_must_be_revalidated(client: TestClient, path: str) -> None:
    """A rebuilt frontend renames its hashed assets: a cached index.html would point at 404s."""
    response = client.get(path)
    assert response.status_code == 200
    assert response.text == INDEX
    assert response.headers["cache-control"] == "no-cache"


def test_app_shell_revalidation_keeps_no_cache(client: TestClient) -> None:
    etag = client.get("/").headers["etag"]
    response = client.get("/c/x/topics", headers={"if-none-match": etag})
    assert response.status_code == 304
    assert response.headers["cache-control"] == "no-cache"


@pytest.mark.parametrize(
    "path",
    [
        "/c/dev/groups/..%2F..%2F..%2Fjobs",  # group `../../../jobs` as `groupsPath` encodes it
        "/c/dev/groups/..%2Fx",
        "/clusters/..%2F..%2Fjobs",
    ],
)
def test_deep_link_whose_id_collapses_out_of_the_prefix_still_falls_back(
    client: TestClient, path: str
) -> None:
    """Kafka group IDs are free text, so the encoded id can collapse to another first segment."""
    response = client.get(path)
    assert response.status_code == 200
    assert response.text == INDEX


@pytest.mark.parametrize(
    "path",
    [
        "/c%2F..%2Fapi%2Fx",
        "/clusters/../../etc/passwd",
        "/c/../../etc/passwd",
        "/c/x/../../../../etc/passwd",
        "/c/%2e%2e/%2e%2e/etc/passwd",
        "/c/..%2F..%2F..%2F..%2Fetc%2Fpasswd",
        "/..%2F..%2Fetc%2Fpasswd",
    ],
)
def test_traversal_probes_never_serve_a_file(client: TestClient, path: str) -> None:
    response = client.get(path)
    assert "root:" not in response.text
    assert response.text == INDEX or response.status_code == 404


APP_TSX = Path(__file__).resolve().parents[3] / "frontend" / "src" / "App.tsx"


def client_route_prefixes(source: str) -> set[str]:
    """First static segment of every `path="..."` / `path: "..."` route in the router source."""
    paths = re.findall(r"""\bpath\s*(?:=\s*|:\s*)\{?\s*["']([^"']*)["']""", source)
    prefixes = set()
    for path in paths:
        first = path.strip("/").split("/", 1)[0]
        if first and first != "*" and not first.startswith(":"):
            prefixes.add(first.lower())
    return prefixes


def test_client_route_prefixes_cover_every_route_in_app_tsx() -> None:
    """`_CLIENT_ROUTE_PREFIXES` is a hand copy of App.tsx's routes: a new route must be added."""
    found = client_route_prefixes(APP_TSX.read_text())
    assert found >= {"c", "clusters"}, "route extraction found nothing: has App.tsx changed shape?"
    assert found <= SpaStaticFiles._CLIENT_ROUTE_PREFIXES


def test_route_extraction_reads_both_forms() -> None:
    source = '<Route path="/" /><Route path="/settings/:id" /><Route path="*" />{path: "/other"}'
    assert client_route_prefixes(source) == {"settings", "other"}
