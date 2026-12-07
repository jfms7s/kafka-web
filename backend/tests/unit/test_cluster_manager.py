"""ClusterManager: the cluster lifecycle and "Test connection" (moved from the registry)."""

import base64
import stat
import threading
import time
from pathlib import Path
from typing import Any

import pytest
from confluent_kafka import KafkaError, KafkaException

from kafka_web.config.models import ClusterInput, ClusterUpdate
from kafka_web.config.secrets import SecretStore
from kafka_web.config.store import ClusterStore
from kafka_web.errors import BrokerError, ValidationFailed
from kafka_web.kafka.registry import ConnectionRegistry
from kafka_web.services.clusters import ClusterManager
from tests.conftest import CertBundle, MemoryKeyring, make_jks
from tests.fakes import Fakes

SASL_SECRET = "sasl-s3cret-value"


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
def manager(store: ClusterStore, registry: ConnectionRegistry) -> ClusterManager:
    return ClusterManager(store, registry)


def plaintext(name: str = "dev", **kw) -> ClusterInput:
    return ClusterInput(**{"name": name, "env": "dev", "bootstrap_servers": "b1:9092", **kw})


def sasl_ssl(certs: CertBundle, name: str = "stg", **kw) -> ClusterInput:
    fields = {
        "name": name,
        "env": "stg",
        "bootstrap_servers": "b1:9094",
        "security_protocol": "SASL_SSL",
        "sasl_mechanism": "PLAIN",
        "sasl_username": "app",
        "sasl_password": SASL_SECRET,
        "truststore_base64": base64.b64encode(make_jks([certs.ca_cert], "changeit")).decode(),
        "truststore_password": "changeit",
        **kw,
    }
    return ClusterInput(**fields)


# --- test(): "Test connection" -------------------------------------------------------------------


def test_test_connection_admin_never_auto_creates_topics(manager: ClusterManager, fakes: Fakes):
    manager.test(plaintext(), None)
    [admin] = fakes.admins
    assert admin.conf["allow.auto.create.topics"] == "false"


def test_test_uses_temp_pem_and_deletes_it(
    store: ClusterStore,
    registry: ConnectionRegistry,
    manager: ClusterManager,
    fakes: Fakes,
    certs: CertBundle,
):
    seen: dict[str, Any] = {}

    def check(admin):
        path = Path(admin.conf["ssl.ca.location"])
        seen["path"] = path
        seen["mode"] = stat.S_IMODE(path.stat().st_mode)
        seen["pem"] = path.read_text()
        return object()

    fakes.on_list_topics = check
    manager.test(sasl_ssl(certs), None)

    assert seen["mode"] == 0o600
    assert "BEGIN CERTIFICATE" in seen["pem"]
    assert not seen["path"].exists()
    [admin] = fakes.admins
    assert admin.conf["sasl.password"] == SASL_SECRET
    assert admin.conf["socket.connection.setup.timeout.ms"] == "10000"
    assert fakes.producers == []
    assert store.list() == []  # nothing persisted
    assert not registry.is_connected("stg")


def test_test_deletes_temp_pem_when_check_fails(
    manager: ClusterManager, fakes: Fakes, certs: CertBundle
):
    seen: list[Path] = []

    def failing(admin):
        seen.append(Path(admin.conf["ssl.ca.location"]))
        assert seen[0].exists()
        raise KafkaException(KafkaError(KafkaError._TRANSPORT, "down"))

    fakes.on_list_topics = failing
    with pytest.raises(BrokerError) as info:
        manager.test(sasl_ssl(certs), None)
    assert info.value.code == "broker_unreachable"
    assert not seen[0].exists()


def test_test_with_existing_falls_back_to_stored_secret_and_truststore(
    store: ClusterStore, manager: ClusterManager, fakes: Fakes, certs: CertBundle
):
    existing = store.create(sasl_ssl(certs))
    edited = sasl_ssl(certs, sasl_password=None, truststore_base64=None, truststore_password=None)

    manager.test(edited, existing.name)

    [admin] = fakes.admins
    assert admin.conf["sasl.password"] == SASL_SECRET
    assert admin.conf["ssl.ca.location"] == str(store.truststore_path(existing))
    assert store.truststore_path(existing).exists()  # the stored PEM is not a temp file


def test_test_with_existing_but_missing_secret_asks_for_the_password(
    store: ClusterStore,
    manager: ClusterManager,
    fakes: Fakes,
    memory_keyring: MemoryKeyring,
    certs: CertBundle,
):
    existing = store.create(sasl_ssl(certs))
    memory_keyring.data.clear()
    edited = sasl_ssl(certs, sasl_password=None)

    with pytest.raises(ValidationFailed) as info:
        manager.test(edited, existing.name)
    assert (info.value.code, info.value.field) == ("sasl_password_required", "sasl_password")
    assert fakes.admins == []


def test_test_with_existing_but_missing_truststore_asks_for_one(
    store: ClusterStore, manager: ClusterManager, fakes: Fakes, certs: CertBundle
):
    existing = store.create(sasl_ssl(certs))
    store.truststore_path(existing).unlink()
    edited = sasl_ssl(certs, truststore_base64=None, truststore_password=None)

    with pytest.raises(ValidationFailed) as info:
        manager.test(edited, existing.name)
    assert (info.value.code, info.value.field) == ("truststore_required", "truststore")
    assert fakes.admins == []


def test_test_plaintext(manager: ClusterManager, fakes: Fakes):
    manager.test(plaintext(), None)
    [admin] = fakes.admins
    assert admin.conf["security.protocol"] == "PLAINTEXT"
    assert admin.list_topics_timeouts == [10.0]


# --- update() / delete() ----------------------------------------------------------------------


def test_update_racing_a_connect_leaves_no_stale_connection(
    store: ClusterStore, registry: ConnectionRegistry, manager: ClusterManager, fakes: Fakes
):
    """ClusterManager.update's sequence (disconnect, update, disconnect) against a slow connect."""
    store.create(plaintext())
    entered, release = threading.Event(), threading.Event()

    def gated(admin):
        if admin.conf["bootstrap.servers"] == "b1:9092":
            entered.set()
            release.wait(timeout=5)
        return object()

    fakes.on_list_topics = gated
    connector = threading.Thread(target=registry.get, args=("dev",))
    connector.start()
    assert entered.wait(timeout=5)  # connect with the old settings is in flight

    edit = ClusterUpdate(name="dev", env="dev", bootstrap_servers="b2:9092")
    updater = threading.Thread(target=manager.update, args=("dev", edit))
    updater.start()
    time.sleep(0.05)
    release.set()
    connector.join(timeout=5)
    updater.join(timeout=5)

    assert not registry.is_connected("dev")
    assert registry.get("dev").client_config["bootstrap.servers"] == "b2:9092"


def test_update_resolves_read_only_against_the_record_it_overwrites(
    store: ClusterStore,
    registry: ConnectionRegistry,
    manager: ClusterManager,
    monkeypatch: pytest.MonkeyPatch,
):
    """An edit without read_only racing one that sets it must not write the older value back."""
    store.create(plaintext("p", env="prd", read_only=False))
    disconnect = registry.disconnect
    raced: list[str] = []

    def racing_disconnect(name: str) -> None:
        if not raced:  # another request turns read-only on after this edit was checked
            raced.append(name)
            store.update(name, plaintext("p", env="prd", read_only=True))
        disconnect(name)

    monkeypatch.setattr(registry, "disconnect", racing_disconnect)

    manager.update(
        "p", ClusterUpdate(name="p", env="prd", bootstrap_servers="b1:9092", region="eu")
    )

    saved = store.get("p")
    assert (saved.region, saved.read_only) == ("eu", True)


def test_an_update_refused_under_the_lock_saves_nothing(
    store: ClusterStore, registry: ConnectionRegistry, monkeypatch: pytest.MonkeyPatch
):
    """The checked record changed between the early check and the write: the write re-checks."""
    store.create(plaintext("p", env="prd", read_only=False))
    disconnect = registry.disconnect
    raced: list[str] = []

    def racing_disconnect(name: str) -> None:
        if not raced:
            raced.append(name)
            store.update(name, plaintext("p", env="prd", read_only=True))
        disconnect(name)

    monkeypatch.setattr(registry, "disconnect", racing_disconnect)
    manager = ClusterManager(store, registry)

    edit = ClusterUpdate(name="p", env="prd", bootstrap_servers="b1:9092", read_only=False)
    with pytest.raises(ValidationFailed) as info:
        manager.update("p", edit)

    assert (info.value.code, info.value.field) == ("confirmation_mismatch", "confirm_name")
    assert store.get("p").read_only is True
