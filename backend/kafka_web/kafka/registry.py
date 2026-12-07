"""One Kafka connection (admin client + producer) per cluster, opened lazily and cached by name."""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from confluent_kafka import KafkaError, Producer
from confluent_kafka.admin import AdminClient

from kafka_web.config.store import ClusterStore
from kafka_web.errors import AppError, Conflict
from kafka_web.kafka.client_config import admin_config, base_config, producer_config
from kafka_web.kafka.errors import explain_connect_failure, mapped_kafka_call
from kafka_web.kafka.timeouts import ADMIN_CALL_S, PRODUCER_CLOSE_FLUSH_S

logger = logging.getLogger(__name__)


def check_connectivity(admin: AdminClient, timeout: float = ADMIN_CALL_S) -> None:
    mapped_kafka_call(lambda: admin.list_topics(timeout=timeout))


@dataclass(eq=False)
class ClusterConnection:
    name: str
    client_config: dict[str, str] = field(repr=False)  # carries sasl.password
    admin: AdminClient = field(repr=False)
    producer: Producer = field(repr=False)
    connected_at: datetime  # UTC
    streams: set[threading.Event] = field(default_factory=set)  # stop events of live streams
    closed: bool = False

    def close(self) -> None:
        self.closed = True
        for stop in list(self.streams):
            stop.set()
        self.streams.clear()
        self.producer.flush(PRODUCER_CLOSE_FLUSH_S)


class _Attempt:
    """One in-flight connect; every request that queued behind it shares its outcome."""

    def __init__(self) -> None:
        self.done = threading.Event()
        self.conn: ClusterConnection | None = None
        self.error: BaseException | None = None

    def outcome(self) -> ClusterConnection:
        """For a waiter: the shared connection, or a clone of the leader's error (one exception
        object raised in several threads would have its traceback rewritten concurrently)."""
        if self.error is not None:
            raise _clone(self.error) from None
        assert self.conn is not None
        return self.conn


def _clone(exc: BaseException) -> BaseException:
    # Not copy.copy: that re-runs __init__ with `args`, which fails for keyword-only parameters.
    clone = type(exc).__new__(type(exc), *exc.args)
    clone.__dict__.update(exc.__dict__)
    return clone


class _Slot:
    """Per-cluster coordination: `lock` is held only briefly, never during network I/O."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.attempt: _Attempt | None = None


class _ReportedErrors:
    """`error_cb` sink. librdkafka reports *why* a broker connection failed (bad SASL password,
    untrusted certificate, refused connection) only as error events, served by `poll()`.

    Keeps the latest event per error code: retries repeat `_ALL_BROKERS_DOWN` many times, and a
    plain ring buffer would evict the one event that names the cause.
    """

    def __init__(self) -> None:
        self._latest: dict[int, KafkaError] = {}
        self._lock = threading.Lock()

    def __call__(self, err: KafkaError) -> None:
        with self._lock:
            self._latest.pop(err.code(), None)  # re-insert: dict order = order of last report
            self._latest[err.code()] = err

    def snapshot(self) -> list[KafkaError]:
        with self._lock:
            return list(self._latest.values())


class ConnectionRegistry:
    def __init__(
        self,
        store: ClusterStore,
        *,
        admin_factory: Callable[[dict[str, Any]], AdminClient] = AdminClient,
        producer_factory: Callable[[dict[str, Any]], Producer] = Producer,
        check: Callable[[AdminClient], None] = check_connectivity,
    ):
        self._store = store
        self._admin_factory = admin_factory
        self._producer_factory = producer_factory
        self._check = check
        self._lock = threading.Lock()  # guards the two dicts below, never held while connecting
        self._connections: dict[str, ClusterConnection] = {}
        self._slots: dict[str, _Slot] = {}

    # --- connections --------------------------------------------------------------------------

    def get(self, name: str) -> ClusterConnection:
        """The cached connection, or a new one. Connects are single-flight per cluster: requests
        arriving while a connect is in flight share its result or error instead of queueing up
        their own 10 s attempts; a request arriving after a failure starts a fresh attempt."""
        conn = self._cached(name)
        if conn is not None:
            conn.admin.poll(0)  # drain queued error events so they cannot pile up when idle
            return conn
        self._store.get(name)  # NotFound before a slot is allocated for an arbitrary name
        slot = self._slot(name, create=True)
        assert slot is not None
        with slot.lock:
            conn = self._cached(name)
            if conn is not None:
                return conn
            attempt = slot.attempt
            leading = attempt is None
            if attempt is None:
                attempt = slot.attempt = _Attempt()
        if leading:
            self._run(name, slot, attempt)
            if attempt.error is not None:
                # The leader keeps the original, with its traceback. That traceback holds this
                # frame, so drop the frame's references to the attempt (and so to the error) or
                # the attempt lives on in a cycle until the cyclic GC runs.
                error = attempt.error
                try:
                    raise error
                finally:
                    del error, attempt
        else:
            attempt.done.wait()
        return attempt.outcome()

    def disconnect(self, name: str) -> None:
        """Close the connection and stop its streams; waits for an in-flight connect first, so
        a connect that started before this call cannot cache a connection after it."""
        slot = self._slot(name, create=False)
        if slot is None:
            return
        with slot.lock:
            attempt = slot.attempt
        if attempt is not None:
            attempt.done.wait()
        with slot.lock, self._lock:
            conn = self._connections.pop(name, None)
        if conn is not None:
            conn.close()

    def register_stream(self, name: str, stop: threading.Event) -> None:
        """Attach a live stream's stop event to the cluster's open connection. With no open
        connection (never connected, or closed by an edit/delete) the event is set at once."""
        slot = self._slot(name, create=False)
        if slot is None:
            stop.set()
            return
        with slot.lock:
            conn = self._cached(name)
            if conn is None or conn.closed:
                stop.set()
            else:
                conn.streams.add(stop)

    def unregister_stream(self, name: str, stop: threading.Event) -> None:
        slot = self._slot(name, create=False)
        if slot is None:
            return
        with slot.lock:
            conn = self._cached(name)
            if conn is not None:
                conn.streams.discard(stop)

    def is_connected(self, name: str) -> bool:
        with self._lock:
            return name in self._connections

    def active(self) -> list[ClusterConnection]:
        with self._lock:
            return list(self._connections.values())

    def close_all(self) -> None:
        """Close every connection; one failing close does not keep the others open."""
        with self._lock:
            names = list(self._connections)
        for name in names:
            try:
                self.disconnect(name)
            except Exception as exc:  # the message may carry client config: log the type only
                logger.warning("Closing connection %r failed: %s", name, type(exc).__name__)

    # --- configuration ------------------------------------------------------------------------

    def _client_config(self, name: str) -> dict[str, str]:
        """Resolved librdkafka config of a saved cluster, read from the store at connect time.

        Only `_open` calls it: every other view takes the config from the open connection, so
        they all see the settings the cluster was connected with."""
        cfg = self._store.get(name)
        usability = self._store.usability(cfg)
        if not usability.usable:
            raise Conflict(usability.reason or "Cluster is unusable", code="cluster_unusable")
        return base_config(
            cfg,
            sasl_password=self._store.sasl_password(cfg),
            ca_location=self._store.truststore_path(cfg),
        )

    def probe(self, conf: dict[str, str]) -> None:
        """Run the connectivity check for `conf` with a throwaway admin client; nothing is kept
        and no connection is cached."""
        self._connected_admin(conf)

    # --- internals ----------------------------------------------------------------------------

    def _cached(self, name: str) -> ClusterConnection | None:
        with self._lock:
            return self._connections.get(name)

    def _slot(self, name: str, *, create: bool) -> _Slot | None:
        with self._lock:
            if create:
                return self._slots.setdefault(name, _Slot())
            return self._slots.get(name)

    def _run(self, name: str, slot: _Slot, attempt: _Attempt) -> None:
        """Perform `attempt` (this thread leads it) and publish the outcome to its waiters."""
        try:
            conn = self._open(name)
        except BaseException as exc:
            attempt.error = exc
        else:
            attempt.conn = conn
        with slot.lock:
            if attempt.conn is not None:
                with self._lock:
                    self._connections[name] = attempt.conn
            slot.attempt = None
        attempt.done.set()
        del attempt  # the error's traceback holds this frame too: no cycle through it either

    def _open(self, name: str) -> ClusterConnection:
        conf = self._client_config(name)
        admin = self._connected_admin(conf)
        producer = mapped_kafka_call(lambda: self._producer_factory(producer_config(conf)))
        return ClusterConnection(
            name=name,
            client_config=conf,
            admin=admin,
            producer=producer,
            connected_at=datetime.now(UTC),
        )

    def _connected_admin(self, conf: dict[str, str]) -> AdminClient:
        """Create an admin client and run the connectivity check; nothing is kept on failure."""
        reported = _ReportedErrors()
        admin = mapped_kafka_call(
            lambda: self._admin_factory(admin_config(conf, error_cb=reported))
        )
        try:
            mapped_kafka_call(lambda: self._check(admin))
        except AppError as exc:
            admin.poll(0)  # serve the queued error events into `reported`
            raise explain_connect_failure(exc, reported.snapshot()) from None
        return admin
