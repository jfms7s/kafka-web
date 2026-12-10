"""Fixtures shared by several unit-test modules."""

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from kafka_web.config.models import ClusterInput
from kafka_web.config.secrets import SecretStore
from kafka_web.config.store import ClusterStore
from kafka_web.kafka.registry import ConnectionRegistry
from tests.conftest import MemoryKeyring
from tests.fakes import Fakes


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
def dev_store(store: ClusterStore) -> ClusterStore:
    store.create(ClusterInput(name="dev", env="dev", bootstrap_servers="b1:9092"))
    return store


@pytest.fixture
def dev_prd_store(store: ClusterStore) -> ClusterStore:
    """A store holding a writable `dev` cluster and a read-only `prd` one."""
    store.create(ClusterInput(name="dev", env="dev", bootstrap_servers="b:9092"))
    store.create(ClusterInput(name="prd", env="prd", bootstrap_servers="b:9092", read_only=True))
    return store


@pytest.fixture
def racing(harness: Any, monkeypatch: pytest.MonkeyPatch) -> Callable[[int], list[Any]]:
    """Make the first `closed_gets` calls of `registry.get` return an already-closed connection."""

    def install(closed_gets: int) -> list[Any]:
        real_get = harness.registry.get
        calls: list[Any] = []

        def get(name: str):
            conn = real_get(name)
            calls.append(conn)
            if len(calls) <= closed_gets:
                harness.registry.disconnect(name)  # what an edit/delete does: close and drop it
            return conn

        monkeypatch.setattr(harness.registry, "get", get)
        return calls

    return install
