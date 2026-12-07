"""Cluster lifecycle (spec §1.4, §1.6): create, update, delete and "Test connection".

`ClusterManager` is the one service that changes saved clusters together with their open
connections. It is also the only service allowed to touch the `ConnectionRegistry`; routers and
other services go through it to change a cluster, so the rule "editing or deleting a cluster first
closes its connection and stops its live streams" lives in one place.
"""

import os
import tempfile
from pathlib import Path

from kafka_web.config.models import ClusterConfig, ClusterInput, ClusterUpdate
from kafka_web.config.store import ClusterStore
from kafka_web.errors import Conflict
from kafka_web.kafka.client_config import base_config
from kafka_web.kafka.registry import ConnectionRegistry


def _write_temp_pem(pem: str) -> Path:
    fd, name = tempfile.mkstemp(prefix="kafka-web-test-", suffix=".pem")  # mode 0600
    path = Path(name)
    try:
        with os.fdopen(fd, "w", encoding="ascii") as handle:
            handle.write(pem)
    except BaseException:
        path.unlink(missing_ok=True)
        raise
    return path


class ClusterManager:
    def __init__(self, store: ClusterStore, registry: ConnectionRegistry):
        self._store = store
        self._registry = registry

    def create(self, inp: ClusterInput) -> ClusterConfig:
        """Save a new cluster with its secrets; a new cluster has no connection to close."""
        return self._store.create(inp)

    def update(self, name: str, edit: ClusterUpdate) -> ClusterConfig:
        """Save an edit. An invalid edit is refused before the connection is touched; a valid
        one closes the connection (stopping its live streams) before and after the write.

        The early check runs on a record read outside the store's lock; the store resolves `edit`
        again against the record it overwrites, so a concurrent update is never decided on stale
        values (an edit that this re-check refuses saves nothing)."""
        saved = self._store.get(name)
        self._store.materialize(edit.resolve(saved), existing=saved)  # reject before disturbing
        self._registry.disconnect(name)  # closes the connection and stops its live streams
        cfg = self._store.update(name, edit)
        # A connect racing the update may have cached the old settings.
        self._registry.disconnect(name)
        return cfg

    def delete(self, name: str) -> None:
        """Delete a cluster and its secrets, closing its connection before and after."""
        self._registry.disconnect(name)
        self._store.delete(name)
        self._registry.disconnect(name)  # see update()

    def test(self, inp: ClusterInput, existing_name: str | None) -> None:
        """Run the connectivity check from unsaved form values with a throwaway admin client.

        Blank secrets / truststore fall back to those stored for the cluster `existing_name`
        (the edit form). Saves nothing and leaves open connections alone.
        """
        existing = self._store.get(existing_name) if existing_name else None
        cfg, pem, password = self._store.materialize(inp, existing=existing)
        if cfg.uses_sasl and password is None:
            password = self._stored_password(existing)
        temp_pem: Path | None = None
        try:
            ca_location: Path | None = None
            if cfg.uses_tls:
                if pem is not None:
                    ca_location = temp_pem = _write_temp_pem(pem)
                else:
                    ca_location = self._stored_truststore(existing)
            conf = base_config(cfg, sasl_password=password, ca_location=ca_location)
            self._registry.probe(conf)
        finally:
            if temp_pem is not None:
                temp_pem.unlink(missing_ok=True)

    def _stored_password(self, existing: ClusterConfig | None) -> str:
        password = self._store.sasl_password(existing) if existing is not None else None
        if password is None:
            raise Conflict("SASL password missing from keyring", code="cluster_unusable")
        return password

    def _stored_truststore(self, existing: ClusterConfig | None) -> Path:
        path = self._store.truststore_path(existing) if existing is not None else None
        if path is None or self._store.truststore_summary(existing) is None:
            raise Conflict("Stored truststore is missing or unreadable", code="cluster_unusable")
        return path
