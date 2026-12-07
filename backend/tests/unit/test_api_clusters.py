import base64
import datetime as dt
import threading
from pathlib import Path
from typing import Any

import pytest
from confluent_kafka import KafkaError, KafkaException
from fastapi import FastAPI
from fastapi.testclient import TestClient

from kafka_web.api.app import create_app
from kafka_web.config.secrets import SecretStore
from kafka_web.config.store import ClusterStore
from kafka_web.kafka.registry import ConnectionRegistry
from tests.conftest import CertBundle, MemoryKeyring, make_jks
from tests.fakes import Fakes

SASL_SECRET = "sasl-s3cret-value"
TRUSTSTORE_PASSWORD = "truststore-pw-value"
LOCAL = "http://127.0.0.1:8000"


@pytest.fixture
def store(tmp_path: Path, memory_keyring: MemoryKeyring) -> ClusterStore:
    return ClusterStore(tmp_path / "cfg", SecretStore(memory_keyring))


@pytest.fixture
def fakes() -> Fakes:
    return Fakes()


@pytest.fixture
def registry(store: ClusterStore, fakes: Fakes) -> ConnectionRegistry:
    return ConnectionRegistry(store, admin_factory=fakes.admin, producer_factory=fakes.producer)


@pytest.fixture
def client(store: ClusterStore, registry: ConnectionRegistry):
    with TestClient(create_app(store=store, registry=registry), base_url=LOCAL) as client:
        yield client


@pytest.fixture
def jks_b64(certs: CertBundle) -> str:
    return base64.b64encode(make_jks([certs.ca_cert], TRUSTSTORE_PASSWORD)).decode()


def plaintext_body(name: str = "dev", **kw) -> dict[str, Any]:
    return {"name": name, "env": "dev", "bootstrap_servers": "b1:9092", **kw}


def sasl_ssl_body(jks_b64: str, name: str = "stg-eu", **kw) -> dict[str, Any]:
    return {
        "name": name,
        "env": "stg",
        "region": "eu-west-1",
        "bootstrap_servers": "b1:9094,b2:9094",
        "security_protocol": "SASL_SSL",
        "sasl_mechanism": "SCRAM-SHA-512",
        "sasl_username": "svc",
        "sasl_password": SASL_SECRET,
        "truststore_base64": jks_b64,
        "truststore_password": TRUSTSTORE_PASSWORD,
        **kw,
    }


def assert_no_secrets(text: str, jks_b64: str = "") -> None:
    for needle in (
        SASL_SECRET,
        TRUSTSTORE_PASSWORD,
        '"sasl_password"',
        '"truststore_base64"',
        '"truststore_password"',
        "BEGIN CERTIFICATE",
    ):
        assert needle not in text
    if jks_b64:
        assert jks_b64[:40] not in text


def assert_error(response, status: int, code: str, field: str | None = None) -> dict:
    assert response.status_code == status, response.text
    body = response.json()
    assert body["code"] == code
    assert isinstance(body["message"], str)
    assert body["message"]
    if field is not None:
        assert body["field"] == field
    assert set(body) <= {"code", "message", "field"}
    return body


# --- CRUD --------------------------------------------------------------------------------------


def test_list_empty(client: TestClient):
    response = client.get("/api/clusters")
    assert response.status_code == 200
    assert response.json() == []


def test_create_plaintext(client: TestClient):
    response = client.post("/api/clusters", json=plaintext_body())
    assert response.status_code == 201
    assert response.json() == {
        "name": "dev",
        "env": "dev",
        "region": None,
        "bootstrap_servers": "b1:9092",
        "security_protocol": "PLAINTEXT",
        "sasl_mechanism": None,
        "sasl_username": None,
        "has_sasl_password": False,
        "read_only": False,
        "extra": {},
        "truststore": None,
        "usable": True,
        "unusable_reason": None,
        "connected": False,
    }


@pytest.mark.parametrize("env", ["prd", "PRD", "prod", "production"])
def test_create_production_without_read_only_is_read_only(client: TestClient, env: str):
    response = client.post("/api/clusters", json=plaintext_body(name="p", env=env))
    assert response.status_code == 201
    assert response.json()["read_only"] is True
    assert client.get("/api/clusters/p").json()["read_only"] is True


def test_create_production_with_read_only_false_is_writable(client: TestClient):
    response = client.post("/api/clusters", json=plaintext_body(env="prd", read_only=False))
    assert response.status_code == 201
    assert response.json()["read_only"] is False


def test_create_with_a_secret_in_extra_is_422_on_extra(client: TestClient):
    body = plaintext_body(extra={"ssl.key.password": "hunter2-value"})

    response = client.post("/api/clusters", json=body)

    assert response.status_code == 422
    assert response.json()["field"] == "extra"
    assert "hunter2-value" not in response.text


def test_create_sasl_ssl_view_has_no_secrets(client: TestClient, jks_b64: str, certs):
    response = client.post("/api/clusters", json=sasl_ssl_body(jks_b64))
    assert response.status_code == 201
    assert_no_secrets(response.text, jks_b64)
    body = response.json()
    assert body["has_sasl_password"] is True
    assert body["sasl_username"] == "svc"
    assert body["usable"] is True
    [cert] = body["truststore"]
    assert cert["subject"] == "CN=Test CA"
    assert dt.datetime.fromisoformat(cert["not_after"]) == certs.ca_cert.not_valid_after_utc

    for url in ("/api/clusters", "/api/clusters/stg-eu"):
        response = client.get(url)
        assert response.status_code == 200
        assert_no_secrets(response.text, jks_b64)


def test_get_one(client: TestClient):
    client.post("/api/clusters", json=plaintext_body(region="eu", read_only=True))
    body = client.get("/api/clusters/dev").json()
    assert body["region"] == "eu"
    assert body["read_only"] is True


def test_list_reports_unusable_cluster(
    client: TestClient, jks_b64: str, memory_keyring: MemoryKeyring
):
    client.post("/api/clusters", json=sasl_ssl_body(jks_b64))
    memory_keyring.data.clear()
    [body] = client.get("/api/clusters").json()
    assert body["usable"] is False
    assert body["unusable_reason"] == "SASL password missing from keyring"
    assert body["has_sasl_password"] is False


def test_get_unknown_is_404(client: TestClient):
    assert_error(client.get("/api/clusters/nope"), 404, "cluster_not_found")


def test_duplicate_is_409(client: TestClient):
    client.post("/api/clusters", json=plaintext_body())
    assert_error(client.post("/api/clusters", json=plaintext_body()), 409, "cluster_exists")


def test_tls_without_truststore_is_422(client: TestClient, jks_b64: str):
    body = sasl_ssl_body(jks_b64, truststore_base64=None, truststore_password=None)
    assert_error(client.post("/api/clusters", json=body), 422, "truststore_required", "truststore")


def test_model_field_error_is_422(client: TestClient):
    response = client.post("/api/clusters", json=plaintext_body(name="Bad Name"))
    assert_error(response, 422, "validation_failed", "name")


def test_unknown_body_key_is_422(client: TestClient):
    response = client.post("/api/clusters", json=plaintext_body(bogus=1))
    assert_error(response, 422, "validation_failed", "bogus")


def test_wrong_truststore_password_is_422_without_echoing_it(client: TestClient, jks_b64: str):
    body = sasl_ssl_body(jks_b64, truststore_password="not-the-password")
    response = client.post("/api/clusters", json=body)
    assert response.status_code == 422
    assert "not-the-password" not in response.text
    assert SASL_SECRET not in response.text


def test_malformed_json_is_422(client: TestClient):
    response = client.post(
        "/api/clusters", content=b"{not json", headers={"content-type": "application/json"}
    )
    body = assert_error(response, 422, "validation_failed")
    assert "field" not in body  # the decode position is not a field name
    assert "JSON" in body["message"]


def test_missing_body_is_422(client: TestClient):
    assert_error(client.post("/api/clusters"), 422, "validation_failed")


def test_non_object_body_is_422(client: TestClient):
    response = client.post("/api/clusters", json=["not", "an", "object"])
    assert_error(response, 422, "validation_failed")


def test_query_param_error_names_the_field(client: TestClient):
    app = client.app

    @app.get("/api/probe")  # type: ignore[union-attr]
    def probe(limit: int) -> int:
        return limit

    body = assert_error(client.get("/api/probe", params={"limit": "x"}), 422, "validation_failed")
    assert body["field"] == "limit"
    assert body["message"].startswith("limit: ")


def test_update_keeps_blank_secrets(client: TestClient, jks_b64: str, memory_keyring):
    client.post("/api/clusters", json=sasl_ssl_body(jks_b64))
    edited = sasl_ssl_body(
        jks_b64,
        env="stg2",
        sasl_password="",
        truststore_base64="",
        truststore_password=None,
    )
    response = client.put("/api/clusters/stg-eu", json=edited)
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["env"] == "stg2"
    assert body["has_sasl_password"] is True
    assert body["truststore"][0]["subject"] == "CN=Test CA"
    assert_no_secrets(response.text, jks_b64)


def test_update_with_a_wiped_secret_and_blank_password_is_422(
    client: TestClient, jks_b64: str, memory_keyring: MemoryKeyring, tmp_path: Path
):
    client.post("/api/clusters", json=sasl_ssl_body(jks_b64))
    memory_keyring.data.clear()
    yaml_before = (tmp_path / "cfg" / "clusters.yaml").read_text()

    edited = sasl_ssl_body(jks_b64, env="stg2", sasl_password="", truststore_base64="")
    response = client.put("/api/clusters/stg-eu", json=edited)

    assert_error(response, 422, "sasl_password_required", "sasl_password")
    assert (tmp_path / "cfg" / "clusters.yaml").read_text() == yaml_before


def test_update_with_a_missing_truststore_and_no_upload_is_422(
    client: TestClient, jks_b64: str, tmp_path: Path
):
    client.post("/api/clusters", json=sasl_ssl_body(jks_b64))
    (tmp_path / "cfg" / "truststores" / "stg-eu.pem").unlink()

    edited = sasl_ssl_body(jks_b64, env="stg2", truststore_base64="", truststore_password=None)
    response = client.put("/api/clusters/stg-eu", json=edited)

    assert_error(response, 422, "truststore_required", "truststore")


def test_update_unknown_is_404(client: TestClient):
    assert_error(
        client.put("/api/clusters/nope", json=plaintext_body("nope")), 404, "cluster_not_found"
    )


def test_update_cannot_rename(client: TestClient):
    client.post("/api/clusters", json=plaintext_body())
    response = client.put("/api/clusters/dev", json=plaintext_body("other"))
    assert_error(response, 422, "name_immutable", "name")


# --- read_only on update: kept when omitted, typed confirmation to turn it off on production -----


def read_only_of(client: TestClient, name: str) -> bool:
    return client.get(f"/api/clusters/{name}").json()["read_only"]


@pytest.mark.parametrize("omitted", [{}, {"read_only": None}], ids=["absent", "null"])
def test_update_without_read_only_keeps_a_hand_set_read_only(client: TestClient, omitted: dict):
    client.post("/api/clusters", json=plaintext_body(read_only=True))

    response = client.put("/api/clusters/dev", json=plaintext_body(region="eu", **omitted))

    assert response.status_code == 200, response.text
    assert response.json()["read_only"] is True
    assert read_only_of(client, "dev") is True


def test_update_without_read_only_keeps_a_writable_production_cluster_writable(client: TestClient):
    client.post("/api/clusters", json=plaintext_body(name="p", env="prd", read_only=False))

    response = client.put("/api/clusters/p", json=plaintext_body(name="p", env="prd"))

    assert response.status_code == 200, response.text
    assert response.json()["read_only"] is False


def test_update_without_read_only_keeps_a_production_cluster_read_only(client: TestClient):
    client.post("/api/clusters", json=plaintext_body(name="p", env="prd"))

    response = client.put("/api/clusters/p", json=plaintext_body(name="p", env="prd", region="eu"))

    assert response.status_code == 200, response.text
    assert response.json()["read_only"] is True


@pytest.mark.parametrize("confirm", [{}, {"confirm_name": None}, {"confirm_name": "P"}])
def test_turning_off_read_only_on_production_without_the_name_is_refused(
    client: TestClient, tmp_path: Path, confirm: dict
):
    client.post("/api/clusters", json=plaintext_body(name="p", env="prd"))
    yaml_before = (tmp_path / "cfg" / "clusters.yaml").read_text()

    body = plaintext_body(name="p", env="prd", read_only=False, **confirm)
    response = client.put("/api/clusters/p", json=body)

    assert_error(response, 422, "confirmation_mismatch", "confirm_name")
    assert (tmp_path / "cfg" / "clusters.yaml").read_text() == yaml_before


def test_turning_off_read_only_on_production_with_the_name_works(client: TestClient):
    client.post("/api/clusters", json=plaintext_body(name="p", env="prd"))

    body = plaintext_body(name="p", env="prd", read_only=False, confirm_name="p")
    response = client.put("/api/clusters/p", json=body)

    assert response.status_code == 200, response.text
    assert response.json()["read_only"] is False
    assert read_only_of(client, "p") is False


def test_turning_off_read_only_on_another_env_needs_no_confirmation(client: TestClient):
    client.post("/api/clusters", json=plaintext_body(read_only=True))

    response = client.put("/api/clusters/dev", json=plaintext_body(read_only=False))

    assert response.status_code == 200, response.text
    assert response.json()["read_only"] is False


@pytest.mark.parametrize("env", ["prd", "dev"])
def test_turning_on_read_only_never_needs_confirmation(client: TestClient, env: str):
    client.post("/api/clusters", json=plaintext_body(env=env, read_only=False))

    response = client.put("/api/clusters/dev", json=plaintext_body(env=env, read_only=True))

    assert response.status_code == 200, response.text
    assert response.json()["read_only"] is True


@pytest.mark.parametrize(("saved_env", "new_env"), [("prd", "dev"), ("dev", "prod")])
def test_turning_off_read_only_while_changing_env_needs_the_name_if_either_env_is_production(
    client: TestClient, saved_env: str, new_env: str
):
    client.post("/api/clusters", json=plaintext_body(env=saved_env, read_only=True))

    refused = client.put("/api/clusters/dev", json=plaintext_body(env=new_env, read_only=False))
    assert_error(refused, 422, "confirmation_mismatch", "confirm_name")
    assert read_only_of(client, "dev") is True

    body = plaintext_body(env=new_env, read_only=False, confirm_name="dev")
    accepted = client.put("/api/clusters/dev", json=body)
    assert accepted.status_code == 200, accepted.text
    assert accepted.json()["read_only"] is False


def test_relabelling_production_through_another_env_never_makes_it_writable_unconfirmed(
    client: TestClient,
):
    """prd read-only -> stg (kept) -> stg writable (no production, allowed) -> prod again."""
    client.post("/api/clusters", json=plaintext_body(name="p", env="prd"))
    to_stg = client.put("/api/clusters/p", json=plaintext_body(name="p", env="stg"))
    assert to_stg.status_code == 200, to_stg.text
    assert to_stg.json()["read_only"] is True
    writable = client.put(
        "/api/clusters/p", json=plaintext_body(name="p", env="stg", read_only=False)
    )
    assert writable.status_code == 200, writable.text
    assert writable.json()["read_only"] is False

    refused = client.put(
        "/api/clusters/p", json=plaintext_body(name="p", env="prod", read_only=False)
    )
    assert_error(refused, 422, "confirmation_mismatch", "confirm_name")
    assert client.get("/api/clusters/p").json()["env"] == "stg"

    relabelled = client.put("/api/clusters/p", json=plaintext_body(name="p", env="prod"))
    assert relabelled.status_code == 200, relabelled.text
    assert relabelled.json()["read_only"] is True


@pytest.mark.parametrize("omitted", [{}, {"read_only": None}], ids=["absent", "null"])
@pytest.mark.parametrize("saved_read_only", [False, True])
def test_moving_to_production_without_read_only_makes_it_read_only(
    client: TestClient, omitted: dict, saved_read_only: bool
):
    client.post("/api/clusters", json=plaintext_body(env="stg", read_only=saved_read_only))

    response = client.put("/api/clusters/dev", json=plaintext_body(env="prod", **omitted))

    assert response.status_code == 200, response.text
    assert response.json()["read_only"] is True
    assert read_only_of(client, "dev") is True


def test_moving_a_writable_cluster_to_production_and_keeping_it_writable_needs_the_name(
    client: TestClient,
):
    client.post("/api/clusters", json=plaintext_body(env="stg", read_only=False))

    refused = client.put("/api/clusters/dev", json=plaintext_body(env="prod", read_only=False))
    assert_error(refused, 422, "confirmation_mismatch", "confirm_name")
    assert client.get("/api/clusters/dev").json()["env"] == "stg"

    body = plaintext_body(env="prod", read_only=False, confirm_name="dev")
    accepted = client.put("/api/clusters/dev", json=body)
    assert accepted.status_code == 200, accepted.text
    assert accepted.json()["read_only"] is False
    assert accepted.json()["env"] == "prod"


@pytest.mark.parametrize("read_only", [{}, {"read_only": None}, {"read_only": False}])
@pytest.mark.parametrize("new_env", ["prd", "production"])
def test_a_writable_production_cluster_is_edited_without_the_name(
    client: TestClient, read_only: dict, new_env: str
):
    client.post("/api/clusters", json=plaintext_body(name="p", env="prd", read_only=False))

    body = plaintext_body(name="p", env=new_env, region="eu", **read_only)
    response = client.put("/api/clusters/p", json=body)

    assert response.status_code == 200, response.text
    assert response.json()["read_only"] is False
    assert response.json()["region"] == "eu"


def test_the_confirmation_is_checked_against_the_saved_name(client: TestClient):
    client.post("/api/clusters", json=plaintext_body(name="p", env="prd"))

    body = plaintext_body(name="other", env="prd", read_only=False, confirm_name="other")
    response = client.put("/api/clusters/p", json=body)

    assert_error(response, 422, "confirmation_mismatch", "confirm_name")
    assert read_only_of(client, "p") is True


def test_a_refused_confirmation_keeps_the_connection(
    client: TestClient, registry: ConnectionRegistry
):
    client.post("/api/clusters", json=plaintext_body(name="p", env="prd"))
    conn = registry.get("p")

    response = client.put("/api/clusters/p", json=plaintext_body(name="p", read_only=False))

    assert response.status_code == 422
    assert registry.get("p") is conn


def test_create_does_not_take_a_confirmation(client: TestClient):
    response = client.post("/api/clusters", json=plaintext_body(confirm_name="dev"))
    assert_error(response, 422, "validation_failed", "confirm_name")


def test_update_disconnects_open_connection(
    client: TestClient, registry: ConnectionRegistry, fakes: Fakes
):
    client.post("/api/clusters", json=plaintext_body())
    conn = registry.get("dev")
    stop = threading.Event()
    conn.streams.add(stop)

    response = client.put("/api/clusters/dev", json=plaintext_body(bootstrap_servers="b2:9092"))

    assert response.status_code == 200
    assert response.json()["connected"] is False
    assert not registry.is_connected("dev")
    assert stop.is_set()
    assert registry.get("dev").client_config["bootstrap.servers"] == "b2:9092"


def test_delete(client: TestClient, registry: ConnectionRegistry):
    client.post("/api/clusters", json=plaintext_body())
    conn = registry.get("dev")
    stop = threading.Event()
    conn.streams.add(stop)

    response = client.delete("/api/clusters/dev")

    assert response.status_code == 204
    assert response.content == b""
    assert not registry.is_connected("dev")
    assert stop.is_set()
    assert_error(client.get("/api/clusters/dev"), 404, "cluster_not_found")


def test_delete_unknown_is_404(client: TestClient):
    assert_error(client.delete("/api/clusters/nope"), 404, "cluster_not_found")


# --- connect / disconnect / status -------------------------------------------------------------


def test_connect_and_status(client: TestClient, registry: ConnectionRegistry):
    client.post("/api/clusters", json=plaintext_body(region="eu", read_only=True))

    response = client.post("/api/clusters/dev/connect")
    assert response.status_code == 200
    assert response.json()["connected"] is True
    registry.get("dev").streams.add(threading.Event())

    response = client.get("/api/status")
    assert response.status_code == 200
    [conn] = response.json()["connections"]
    assert conn["name"] == "dev"
    assert conn["env"] == "dev"
    assert conn["region"] == "eu"
    assert conn["bootstrap_servers"] == "b1:9092"
    assert conn["read_only"] is True
    assert conn["active_streams"] == 1
    connected_at = dt.datetime.fromisoformat(conn["connected_at"])
    assert connected_at.tzinfo is not None
    assert abs(dt.datetime.now(dt.UTC) - connected_at) < dt.timedelta(minutes=1)
    assert client.get("/api/clusters/dev").json()["connected"] is True


def test_status_has_no_secrets(client: TestClient, registry: ConnectionRegistry, jks_b64: str):
    client.post("/api/clusters", json=sasl_ssl_body(jks_b64))
    client.post("/api/clusters/stg-eu/connect")
    response = client.get("/api/status")
    assert len(response.json()["connections"]) == 1
    assert_no_secrets(response.text, jks_b64)


def test_status_empty(client: TestClient):
    assert client.get("/api/status").json() == {"connections": []}


def test_connect_failure_is_mapped_and_not_cached(
    client: TestClient, registry: ConnectionRegistry, fakes: Fakes
):
    client.post("/api/clusters", json=plaintext_body())

    def timeout(admin):
        raise KafkaException(KafkaError(KafkaError._TIMED_OUT, "Failed to get metadata"))

    fakes.on_list_topics = timeout
    assert_error(client.post("/api/clusters/dev/connect"), 502, "broker_unreachable")
    assert not registry.is_connected("dev")
    assert client.get("/api/status").json() == {"connections": []}


def test_connect_unusable_is_409(client: TestClient, jks_b64: str, memory_keyring):
    client.post("/api/clusters", json=sasl_ssl_body(jks_b64))
    memory_keyring.data.clear()
    assert_error(client.post("/api/clusters/stg-eu/connect"), 409, "cluster_unusable")


def test_connect_unknown_is_404(client: TestClient):
    assert_error(client.post("/api/clusters/nope/connect"), 404, "cluster_not_found")


def test_disconnect(client: TestClient, registry: ConnectionRegistry):
    client.post("/api/clusters", json=plaintext_body())
    client.post("/api/clusters/dev/connect")
    response = client.post("/api/clusters/dev/disconnect")
    assert response.status_code == 204
    assert not registry.is_connected("dev")
    assert client.post("/api/clusters/dev/disconnect").status_code == 204  # idempotent


# --- test connection ---------------------------------------------------------------------------


def test_test_connection_ok(client: TestClient, store: ClusterStore, fakes: Fakes, jks_b64):
    response = client.post("/api/clusters/test", json=sasl_ssl_body(jks_b64))
    assert response.status_code == 200
    assert response.json() == {"ok": True}
    assert len(fakes.admins) == 1
    assert store.list() == []


def test_test_connection_failure(client: TestClient, fakes: Fakes):
    def down(admin):
        raise KafkaException(KafkaError(KafkaError._TRANSPORT, "Failed to get metadata"))

    fakes.on_list_topics = down
    response = client.post("/api/clusters/test", json=plaintext_body())
    assert_error(response, 502, "broker_unreachable")


@pytest.mark.parametrize(
    "key",
    [
        "plugin.library.paths",
        "Plugin.Library.Paths",
        "ssl.engine.location",
        "ssl.engine.id",
        "ssl.providers",
        "stats_cb",
        "oauth_cb",
        "on_delivery",
        "logger",
        "opaque",
    ],
)
@pytest.mark.parametrize("path", ["/api/clusters/test", "/api/clusters"])
def test_extra_that_loads_native_code_is_422_and_builds_no_client(
    client: TestClient, fakes: Fakes, path: str, key: str
):
    response = client.post(path, json=plaintext_body(extra={key: "/tmp/x.so"}))

    assert_error(response, 422, "validation_failed", "extra")
    assert fakes.admins == []


@pytest.mark.parametrize("servers", ["b1:0", "10.0.0.1", "b1:9092,", "PLAINTEXT://b1:9092"])
def test_create_update_and_test_refuse_a_bad_bootstrap_list_and_build_no_client(
    client: TestClient, fakes: Fakes, servers: str
):
    assert client.post("/api/clusters", json=plaintext_body()).status_code == 201
    admins_before = len(fakes.admins)

    for response in (
        client.post("/api/clusters/test", json=plaintext_body(bootstrap_servers=servers)),
        client.post("/api/clusters", json=plaintext_body("other", bootstrap_servers=servers)),
        client.put("/api/clusters/dev", json=plaintext_body(bootstrap_servers=servers)),
    ):
        assert_error(response, 422, "validation_failed", "bootstrap_servers")
    assert len(fakes.admins) == admins_before


def test_test_connection_failure_gives_no_host_level_detail(client: TestClient, fakes: Fakes):
    def refused(admin):
        admin.conf["error_cb"](
            KafkaError(KafkaError._TRANSPORT, "Connect to ipv4#10.0.0.7:22 failed: refused")
        )
        raise KafkaException(KafkaError(KafkaError._TRANSPORT, "Failed to get metadata"))

    fakes.on_list_topics = refused
    response = client.post("/api/clusters/test", json=plaintext_body())

    body = assert_error(response, 502, "broker_unreachable")
    assert body["message"].startswith("Cannot connect to the brokers")
    assert "10.0.0.7" not in body["message"]
    assert "refused" not in body["message"]


@pytest.mark.parametrize(
    "key", ["enable.ssl.certificate.verification", "ssl.endpoint.identification.algorithm"]
)
def test_create_and_update_refuse_tls_verification_opt_outs(client: TestClient, key: str):
    created = client.post("/api/clusters", json=plaintext_body())
    assert created.status_code == 201, created.text

    for response in (
        client.post("/api/clusters", json=plaintext_body("other", extra={key: "none"})),
        client.put("/api/clusters/dev", json=plaintext_body(extra={key: "none"})),
    ):
        body = assert_error(response, 422, "validation_failed", "extra")
        assert "TLS" in body["message"]


def test_test_connection_validates_input(client: TestClient, jks_b64: str):
    body = sasl_ssl_body(jks_b64, sasl_password=None)
    response = client.post("/api/clusters/test", json=body)
    assert_error(response, 422, "sasl_password_required", "sasl_password")


def test_test_connection_with_existing_uses_stored_secrets(
    client: TestClient, fakes: Fakes, jks_b64: str
):
    client.post("/api/clusters", json=sasl_ssl_body(jks_b64))
    edited = sasl_ssl_body(jks_b64, sasl_password="", truststore_base64="")
    response = client.post("/api/clusters/test", params={"existing": "stg-eu"}, json=edited)
    assert response.status_code == 200, response.text
    [admin] = fakes.admins
    assert admin.conf["sasl.password"] == SASL_SECRET


@pytest.mark.parametrize(
    "change",
    [
        {"bootstrap_servers": "evil:9094"},
        {"security_protocol": "SASL_PLAINTEXT"},
        {"sasl_mechanism": "PLAIN"},
    ],
)
def test_test_connection_with_existing_refuses_stored_password_for_a_new_target(
    client: TestClient, fakes: Fakes, jks_b64: str, change: dict
):
    client.post("/api/clusters", json=sasl_ssl_body(jks_b64))
    edited = sasl_ssl_body(jks_b64, sasl_password="", truststore_base64="", **change)
    response = client.post("/api/clusters/test", params={"existing": "stg-eu"}, json=edited)
    assert_error(response, 422, "sasl_password_required", "sasl_password")
    assert fakes.admins == []


def test_update_to_a_new_bootstrap_needs_the_password_and_changes_nothing(
    client: TestClient, jks_b64: str, memory_keyring: MemoryKeyring, tmp_path: Path
):
    client.post("/api/clusters", json=sasl_ssl_body(jks_b64))
    yaml_before = (tmp_path / "cfg" / "clusters.yaml").read_text()
    keyring_before = dict(memory_keyring.data)

    edited = sasl_ssl_body(
        jks_b64, bootstrap_servers="evil:9094", sasl_password="", truststore_base64=""
    )
    response = client.put("/api/clusters/stg-eu", json=edited)

    assert_error(response, 422, "sasl_password_required", "sasl_password")
    assert (tmp_path / "cfg" / "clusters.yaml").read_text() == yaml_before
    assert memory_keyring.data == keyring_before


def test_test_connection_with_unknown_existing_is_404(client: TestClient):
    response = client.post("/api/clusters/test", params={"existing": "nope"}, json=plaintext_body())
    assert_error(response, 404, "cluster_not_found")


# --- app plumbing ------------------------------------------------------------------------------


def test_unknown_route_has_error_body(client: TestClient):
    assert_error(client.get("/api/nope"), 404, "not_found")


def test_method_not_allowed_has_error_body(client: TestClient):
    assert_error(client.patch("/api/clusters"), 405, "method_not_allowed")


def test_unexpected_exception_is_500_with_error_body(store: ClusterStore):
    class Exploding(ConnectionRegistry):
        def active(self):
            raise RuntimeError("secret internals")

    app = create_app(store=store, registry=Exploding(store))
    with TestClient(app, base_url=LOCAL, raise_server_exceptions=False) as client:
        response = client.get("/api/status")
    body = assert_error(response, 500, "internal_error")
    assert "secret internals" not in body["message"]


def test_shutdown_closes_all_connections(store: ClusterStore, registry: ConnectionRegistry):
    with TestClient(create_app(store=store, registry=registry), base_url=LOCAL) as client:
        client.post("/api/clusters", json=plaintext_body())
        client.post("/api/clusters/dev/connect")
        assert registry.is_connected("dev")
    assert not registry.is_connected("dev")


def test_static_dir_is_served_without_shadowing_api(tmp_path: Path, store, registry):
    static = tmp_path / "static"
    static.mkdir()
    (static / "index.html").write_text("<h1>kafka-web</h1>")
    app = create_app(store=store, registry=registry, static_dir=static)
    with TestClient(app, base_url=LOCAL) as client:
        assert "kafka-web" in client.get("/").text
        assert client.get("/api/clusters").json() == []


def test_default_app_uses_config_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    root = tmp_path / "cfg"
    root.mkdir()
    (root / "clusters.yaml").write_text(
        "clusters:\n  - {name: local, env: dev, bootstrap_servers: 'localhost:9092'}\n"
    )
    monkeypatch.setenv("KAFKA_WEB_CONFIG_DIR", str(root))
    app = create_app()
    assert isinstance(app, FastAPI)
    assert app.state.stream_poll_interval == 0.5
    with TestClient(app, base_url=LOCAL) as client:
        [cluster] = client.get("/api/clusters").json()
    assert cluster["name"] == "local"


@pytest.mark.parametrize(
    ("change", "code"),
    [
        ({"name": "other"}, "name_immutable"),
        (
            {
                "security_protocol": "SASL_PLAINTEXT",
                "sasl_mechanism": "PLAIN",
                "sasl_username": "u",
            },
            "sasl_password_required",
        ),
    ],
)
def test_invalid_update_keeps_connection_and_streams(
    client: TestClient, registry: ConnectionRegistry, change: dict[str, Any], code: str
):
    client.post("/api/clusters", json=plaintext_body())
    conn = registry.get("dev")
    stop = threading.Event()
    conn.streams.add(stop)

    response = client.put("/api/clusters/dev", json={**plaintext_body(), **change})

    assert_error(response, 422, code)
    assert registry.get("dev") is conn
    assert not stop.is_set()
    assert not conn.closed


# --- cluster lifecycle: secrets kept / replaced / deleted, connections closed around edits ------


def pem_path(tmp_path: Path, name: str) -> Path:
    return tmp_path / "cfg" / "truststores" / f"{name}.pem"


def record_calls(
    monkeypatch: pytest.MonkeyPatch, store: ClusterStore, registry: ConnectionRegistry
) -> list[tuple[str, str]]:
    """Log, in order, each disconnect and each store write the cluster routes make."""
    calls: list[tuple[str, str]] = []
    for obj, method in ((registry, "disconnect"), (store, "update"), (store, "delete")):
        original = getattr(obj, method)

        def recorded(name, *args, _original=original, _method=method, **kwargs):
            calls.append((_method, name))
            return _original(name, *args, **kwargs)

        monkeypatch.setattr(obj, method, recorded)
    return calls


def test_create_stores_the_password_in_the_keyring_and_the_truststore_as_pem(
    client: TestClient,
    registry: ConnectionRegistry,
    memory_keyring: MemoryKeyring,
    jks_b64,
    tmp_path,
):
    response = client.post("/api/clusters", json=sasl_ssl_body(jks_b64))

    assert response.status_code == 201
    assert response.json()["connected"] is False
    assert list(memory_keyring.data.values()) == [SASL_SECRET]
    assert "BEGIN CERTIFICATE" in pem_path(tmp_path, "stg-eu").read_text()
    assert not registry.is_connected("stg-eu")


def test_duplicate_create_keeps_the_first_clusters_secrets(
    client: TestClient, memory_keyring: MemoryKeyring, jks_b64: str, certs, tmp_path: Path
):
    client.post("/api/clusters", json=sasl_ssl_body(jks_b64))
    keyring_before = dict(memory_keyring.data)
    pem_before = pem_path(tmp_path, "stg-eu").read_text()
    other_jks = base64.b64encode(make_jks([certs.leaf_cert], TRUSTSTORE_PASSWORD)).decode()

    response = client.post(
        "/api/clusters",
        json=sasl_ssl_body(other_jks, sasl_password="other-pw", truststore_base64=other_jks),
    )

    assert_error(response, 409, "cluster_exists")
    assert memory_keyring.data == keyring_before
    assert pem_path(tmp_path, "stg-eu").read_text() == pem_before


def test_update_with_new_secrets_replaces_them(
    client: TestClient, memory_keyring: MemoryKeyring, jks_b64: str, certs, tmp_path: Path
):
    client.post("/api/clusters", json=sasl_ssl_body(jks_b64))
    pem_before = pem_path(tmp_path, "stg-eu").read_text()
    leaf_jks = base64.b64encode(make_jks([certs.leaf_cert], TRUSTSTORE_PASSWORD)).decode()

    response = client.put(
        "/api/clusters/stg-eu", json=sasl_ssl_body(leaf_jks, sasl_password="new-pw")
    )

    assert response.status_code == 200, response.text
    assert response.json()["truststore"][0]["subject"] == "CN=localhost"
    assert list(memory_keyring.data.values()) == ["new-pw"]
    assert pem_path(tmp_path, "stg-eu").read_text() != pem_before


def test_update_to_plaintext_deletes_the_password_and_the_truststore(
    client: TestClient, memory_keyring: MemoryKeyring, jks_b64: str, tmp_path: Path
):
    client.post("/api/clusters", json=sasl_ssl_body(jks_b64))

    response = client.put("/api/clusters/stg-eu", json=plaintext_body("stg-eu"))

    assert response.status_code == 200, response.text
    body = response.json()
    assert (body["has_sasl_password"], body["truststore"]) == (False, None)
    assert memory_keyring.data == {}
    assert not pem_path(tmp_path, "stg-eu").exists()


def test_delete_removes_only_that_clusters_password_and_truststore(
    client: TestClient, memory_keyring: MemoryKeyring, jks_b64: str, tmp_path: Path
):
    client.post("/api/clusters", json=sasl_ssl_body(jks_b64))
    client.post("/api/clusters", json=sasl_ssl_body(jks_b64, name="stg-us", sasl_password="us-pw"))

    assert client.delete("/api/clusters/stg-eu").status_code == 204

    assert list(memory_keyring.data.values()) == ["us-pw"]
    assert not pem_path(tmp_path, "stg-eu").exists()
    assert pem_path(tmp_path, "stg-us").exists()


def test_update_closes_the_connection_before_and_after_writing(
    client: TestClient, store: ClusterStore, registry: ConnectionRegistry, monkeypatch
):
    client.post("/api/clusters", json=plaintext_body())
    calls = record_calls(monkeypatch, store, registry)

    response = client.put("/api/clusters/dev", json=plaintext_body(bootstrap_servers="b2:9092"))

    assert response.status_code == 200
    assert calls == [("disconnect", "dev"), ("update", "dev"), ("disconnect", "dev")]


def test_delete_closes_the_connection_before_and_after_writing(
    client: TestClient, store: ClusterStore, registry: ConnectionRegistry, monkeypatch
):
    client.post("/api/clusters", json=plaintext_body())
    calls = record_calls(monkeypatch, store, registry)

    assert client.delete("/api/clusters/dev").status_code == 204
    assert calls == [("disconnect", "dev"), ("delete", "dev"), ("disconnect", "dev")]


def test_refused_edits_and_deletes_of_unknown_clusters(
    client: TestClient, store: ClusterStore, registry: ConnectionRegistry, monkeypatch
):
    client.post("/api/clusters", json=plaintext_body())
    calls = record_calls(monkeypatch, store, registry)

    assert_error(client.put("/api/clusters/dev", json=plaintext_body("x")), 422, "name_immutable")
    assert_error(
        client.put("/api/clusters/nope", json=plaintext_body("nope")), 404, "cluster_not_found"
    )
    assert calls == []  # validated before any connection is closed
    assert_error(client.delete("/api/clusters/nope"), 404, "cluster_not_found")
    assert calls == [("disconnect", "nope"), ("delete", "nope")]


@pytest.mark.parametrize("reachable", [True, False])
def test_test_connection_saves_nothing_and_removes_its_temp_pem(
    client: TestClient,
    fakes: Fakes,
    memory_keyring: MemoryKeyring,
    jks_b64: str,
    tmp_path: Path,
    reachable: bool,
):
    seen: list[Path] = []

    def check(admin):
        seen.append(Path(admin.conf["ssl.ca.location"]))
        assert seen[0].exists()
        if not reachable:
            raise KafkaException(KafkaError(KafkaError._TRANSPORT, "down"))
        return object()

    fakes.on_list_topics = check
    response = client.post("/api/clusters/test", json=sasl_ssl_body(jks_b64))

    assert response.status_code == (200 if reachable else 502)
    assert not seen[0].exists()
    assert not seen[0].is_relative_to(tmp_path / "cfg")
    assert memory_keyring.data == {}
    assert not (tmp_path / "cfg").exists()
    assert fakes.producers == []


def test_test_connection_with_existing_uses_the_stored_truststore_and_keeps_the_connection(
    client: TestClient,
    registry: ConnectionRegistry,
    fakes: Fakes,
    memory_keyring: MemoryKeyring,
    jks_b64: str,
    tmp_path: Path,
):
    client.post("/api/clusters", json=sasl_ssl_body(jks_b64))
    conn = registry.get("stg-eu")
    keyring_before = dict(memory_keyring.data)
    edited = sasl_ssl_body(jks_b64, sasl_password="", truststore_base64="")

    response = client.post("/api/clusters/test", params={"existing": "stg-eu"}, json=edited)

    assert response.status_code == 200, response.text
    probe = fakes.admins[-1]
    assert probe.conf["ssl.ca.location"] == str(pem_path(tmp_path, "stg-eu"))
    assert pem_path(tmp_path, "stg-eu").exists()
    assert memory_keyring.data == keyring_before
    assert registry.get("stg-eu") is conn
    assert not conn.closed


@pytest.mark.parametrize("key", ["client.id", "made.up.key"])
def test_create_with_a_non_allowed_extra_key_is_422_naming_the_allowed_keys(
    client: TestClient, key: str
):
    response = client.post("/api/clusters", json=plaintext_body(extra={key: "x"}))

    body = assert_error(response, 422, "validation_failed", "extra")
    assert "allowed:" in body["message"]
    assert "fetch.max.bytes" in body["message"]


def test_create_with_allowed_extra_keys_saves_them(client: TestClient):
    extra = {"fetch.max.bytes": "1048576", "client.rack": "eu-1a", "debug": "broker"}

    response = client.post("/api/clusters", json=plaintext_body(extra=extra))

    assert response.status_code == 201, response.text
    assert response.json()["extra"] == extra
