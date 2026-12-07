"""Cluster lifecycle (spec §1.4, §1.6): create, update, delete and "Test connection".

`ClusterManager` is the one service that changes saved clusters together with their open
connections. It is also the only service allowed to touch the `ConnectionRegistry`; routers and
other services go through it to change a cluster, so the rule "editing or deleting a cluster first
closes its connection and stops its live streams" lives in one place.
"""

from kafka_web.config.models import ClusterConfig, ClusterInput
from kafka_web.config.store import ClusterStore
from kafka_web.kafka.registry import ConnectionRegistry


class ClusterManager:
    def __init__(self, store: ClusterStore, registry: ConnectionRegistry):
        self._store = store
        self._registry = registry

    def create(self, inp: ClusterInput) -> ClusterConfig:
        """Save a new cluster with its secrets; a new cluster has no connection to close."""
        return self._store.create(inp)
