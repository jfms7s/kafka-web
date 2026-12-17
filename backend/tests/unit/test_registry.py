import contextlib
import datetime as dt
import gc
import threading
import time
import weakref
from pathlib import Path
from typing import Any

import pytest
from confluent_kafka import KafkaError, KafkaException

from kafka_web.config.store import ClusterStore
from kafka_web.errors import (
    BrokerError,
    Conflict,
    KafkaTimeout,
    NotFound,
    Unauthorized,
)
from kafka_web.kafka import registry as registry_module
from kafka_web.kafka.registry import ClusterConnection, ConnectionRegistry, check_connectivity
from tests.cluster_inputs import SASL_SECRET, plaintext, sasl_ssl
from tests.conftest import CertBundle, MemoryKeyring
from tests.fakes import FakeAdmin, Fakes


def raise_kafka(code: int, reason: str = "boom"):
    def _raise(admin: FakeAdmin):
        raise KafkaException(KafkaError(code, reason))

    return _raise


# --- check_connectivity ------------------------------------------------------------------------


def test_check_connectivity_lists_topics_with_timeout(fakes: Fakes):
    admin = fakes.admin({})
    check_connectivity(admin)  # type: ignore[arg-type]
    assert admin.list_topics_timeouts == [10.0]


def test_check_connectivity_maps_errors(fakes: Fakes):
    fakes.on_list_topics = raise_kafka(KafkaError._TIMED_OUT)
    with pytest.raises(KafkaTimeout):
        check_connectivity(fakes.admin({}))  # type: ignore[arg-type]


# --- get / connect -----------------------------------------------------------------------------


def test_get_connects_lazily(store: ClusterStore, registry: ConnectionRegistry, fakes: Fakes):
    store.create(plaintext())
    assert fakes.admins == []
    assert not registry.is_connected("dev")

    before = dt.datetime.now(dt.UTC)
    conn = registry.get("dev")

    assert isinstance(conn, ClusterConnection)
    assert conn.name == "dev"
    assert registry.is_connected("dev")
    assert before <= conn.connected_at <= dt.datetime.now(dt.UTC)
    assert conn.connected_at.tzinfo is not None
    assert conn.streams == set()
    [admin] = fakes.admins
    [producer] = fakes.producers
    assert conn.admin is admin
    assert conn.producer is producer
    assert admin.list_topics_timeouts == [10.0]
    assert admin.conf["bootstrap.servers"] == "b1:9092"
    assert admin.conf["socket.connection.setup.timeout.ms"] == "10000"
    assert producer.conf["socket.connection.setup.timeout.ms"] == "10000"
    assert producer.conf["message.timeout.ms"] == "30000"
    # A topic deleted between the existence check and produce() must not be re-created.
    assert producer.conf["allow.auto.create.topics"] == "false"
    assert conn.client_config["bootstrap.servers"] == "b1:9092"
    assert all(isinstance(v, str) for v in conn.client_config.values())


def test_extra_cannot_turn_topic_auto_creation_back_on(
    store: ClusterStore, registry: ConnectionRegistry, fakes: Fakes
):
    # Viewing a missing topic must never create it. `extra` can no longer set the key at all
    # (allowlist), but the forced value stays as defence in depth.
    store.create(plaintext())
    registry.get("dev")
    [admin] = fakes.admins
    [producer] = fakes.producers
    assert admin.conf["allow.auto.create.topics"] == "false"
    assert producer.conf["allow.auto.create.topics"] == "false"


def test_second_get_reuses_connection(
    store: ClusterStore, registry: ConnectionRegistry, fakes: Fakes
):
    store.create(plaintext())
    first = registry.get("dev")
    assert registry.get("dev") is first
    assert len(fakes.admins) == 1
    assert len(fakes.producers) == 1


def test_concurrent_gets_create_exactly_one_admin(
    store: ClusterStore, registry: ConnectionRegistry, fakes: Fakes
):
    store.create(plaintext())

    def slow_check(admin):
        time.sleep(0.05)
        return object()

    fakes.on_list_topics = slow_check
    barrier = threading.Barrier(10)
    results: list[ClusterConnection] = []
    errors: list[BaseException] = []

    def worker():
        barrier.wait()
        try:
            results.append(registry.get("dev"))
        except BaseException as exc:
            errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=5)

    assert errors == []
    assert len(results) == 10
    assert len(fakes.admins) == 1
    assert len(fakes.producers) == 1
    assert all(conn is results[0] for conn in results)


def test_slow_connect_does_not_block_other_clusters(
    store: ClusterStore, registry: ConnectionRegistry, fakes: Fakes
):
    store.create(plaintext("slow", bootstrap_servers="slow:9092"))
    store.create(plaintext("fast", bootstrap_servers="fast:9092"))
    entered, release = threading.Event(), threading.Event()

    def check(admin):
        if admin.conf["bootstrap.servers"] == "slow:9092":
            entered.set()
            release.wait(timeout=5)
        return object()

    fakes.on_list_topics = check
    slow = threading.Thread(target=registry.get, args=("slow",))
    slow.start()
    assert entered.wait(timeout=5)
    try:
        assert registry.get("fast").name == "fast"
        assert not registry.is_connected("slow")
    finally:
        release.set()
        slow.join(timeout=5)
    assert registry.is_connected("slow")


def test_failed_check_is_mapped_and_not_cached(
    store: ClusterStore, registry: ConnectionRegistry, fakes: Fakes
):
    store.create(plaintext())
    fakes.on_list_topics = raise_kafka(KafkaError._TIMED_OUT)

    with pytest.raises(BrokerError) as info:
        registry.get("dev")
    assert info.value.code == "broker_unreachable"
    assert not registry.is_connected("dev")
    assert registry.active() == []
    assert fakes.producers == []

    fakes.on_list_topics = lambda admin: object()
    registry.get("dev")
    assert len(fakes.admins) == 2  # retried, not served from a cache


def test_failed_connect_frees_the_attempt_without_the_cyclic_gc(
    store: ClusterStore, registry: ConnectionRegistry, fakes: Fakes, monkeypatch
):
    """The leader's error must not keep its `_Attempt` alive through a reference cycle."""
    store.create(plaintext())
    fakes.on_list_topics = raise_kafka(KafkaError._TIMED_OUT)
    attempts: list[weakref.ref] = []

    class TrackedAttempt(registry_module._Attempt):
        def __init__(self) -> None:
            super().__init__()
            attempts.append(weakref.ref(self))

    monkeypatch.setattr(registry_module, "_Attempt", TrackedAttempt)
    gc.collect()
    gc.disable()
    try:
        with contextlib.suppress(BrokerError):
            registry.get("dev")
        assert len(attempts) == 1
        assert attempts[0]() is None
    finally:
        gc.enable()


def test_failed_check_reports_the_cause_from_error_callbacks(
    store: ClusterStore, registry: ConnectionRegistry, fakes: Fakes
):
    store.create(plaintext())

    def auth_failure(admin):
        admin.conf["error_cb"](KafkaError(KafkaError._AUTHENTICATION, "SASL authentication error"))
        raise KafkaException(KafkaError(KafkaError._TRANSPORT, "Failed to get metadata"))

    fakes.on_list_topics = auth_failure
    with pytest.raises(Unauthorized) as info:
        registry.get("dev")
    assert info.value.message.startswith("Authentication failed:")
    assert "SASL authentication error" not in info.value.message


def test_cause_survives_a_flood_of_repeated_error_events(
    store: ClusterStore, registry: ConnectionRegistry, fakes: Fakes
):
    store.create(plaintext())

    def tls_failure_then_retries(admin):
        admin.conf["error_cb"](KafkaError(KafkaError._SSL, "SSL handshake failed"))
        for _ in range(200):  # librdkafka keeps retrying until list_topics times out
            admin.conf["error_cb"](KafkaError(KafkaError._ALL_BROKERS_DOWN, "1/1 brokers are down"))
        raise KafkaException(KafkaError(KafkaError._TRANSPORT, "Failed to get metadata"))

    fakes.on_list_topics = tls_failure_then_retries
    with pytest.raises(BrokerError) as info:
        registry.get("dev")
    assert info.value.code == "tls_error"


def test_client_constructor_failure_is_mapped(store: ClusterStore, fakes: Fakes):
    store.create(plaintext())

    def broken_factory(conf):
        raise KafkaException(KafkaError(KafkaError._INVALID_ARG, "No such property"))

    registry = ConnectionRegistry(
        store, admin_factory=broken_factory, producer_factory=fakes.producer
    )
    with pytest.raises(BrokerError):
        registry.get("dev")


def test_unusable_cluster_is_a_conflict(
    store: ClusterStore,
    registry: ConnectionRegistry,
    fakes: Fakes,
    memory_keyring: MemoryKeyring,
    certs: CertBundle,
):
    store.create(sasl_ssl(certs))
    memory_keyring.data.clear()

    with pytest.raises(Conflict) as info:
        registry.get("stg")
    assert info.value.code == "cluster_unusable"
    assert info.value.message == "SASL password missing from keyring"
    assert fakes.admins == []


def test_unknown_cluster_is_not_found(registry: ConnectionRegistry):
    with pytest.raises(NotFound) as info:
        registry.get("nope")
    assert info.value.code == "cluster_not_found"


def test_sasl_ssl_connection_uses_secret_and_truststore(
    store: ClusterStore, registry: ConnectionRegistry, fakes: Fakes, certs: CertBundle
):
    cfg = store.create(sasl_ssl(certs))
    registry.get("stg")
    [admin] = fakes.admins
    assert admin.conf["sasl.password"] == SASL_SECRET
    assert admin.conf["ssl.ca.location"] == str(store.truststore_path(cfg))


# --- disconnect / close ------------------------------------------------------------------------


def test_disconnect_closes_connection_and_stops_streams(
    store: ClusterStore, registry: ConnectionRegistry, fakes: Fakes
):
    store.create(plaintext())
    conn = registry.get("dev")
    stream_a, stream_b = threading.Event(), threading.Event()
    conn.streams.update({stream_a, stream_b})

    registry.disconnect("dev")

    assert not registry.is_connected("dev")
    assert stream_a.is_set()
    assert stream_b.is_set()
    assert fakes.producers[0].flush_timeouts == [5]
    registry.disconnect("dev")  # no-op when not connected
    registry.disconnect("never-existed")


def test_reconnect_after_disconnect_creates_new_clients(
    store: ClusterStore, registry: ConnectionRegistry, fakes: Fakes
):
    store.create(plaintext())
    first = registry.get("dev")
    registry.disconnect("dev")
    assert registry.get("dev") is not first
    assert len(fakes.admins) == 2


def test_active_lists_open_connections(store: ClusterStore, registry: ConnectionRegistry):
    store.create(plaintext("a"))
    store.create(plaintext("b"))
    store.create(plaintext("c"))
    registry.get("a")
    registry.get("c")
    assert sorted(conn.name for conn in registry.active()) == ["a", "c"]


def test_close_all(store: ClusterStore, registry: ConnectionRegistry, fakes: Fakes):
    store.create(plaintext("a"))
    store.create(plaintext("b"))
    registry.get("a")
    registry.get("b")
    registry.close_all()
    assert registry.active() == []
    assert all(p.flush_timeouts == [5] for p in fakes.producers)


def test_connection_close_sets_events_and_flushes(fakes: Fakes):
    producer = fakes.producer({})
    event = threading.Event()
    conn = ClusterConnection(
        name="x",
        client_config={},
        admin=fakes.admin({}),  # type: ignore[arg-type]
        producer=producer,  # type: ignore[arg-type]
        connected_at=dt.datetime.now(dt.UTC),
        streams={event},
    )
    conn.close()
    assert event.is_set()
    assert producer.flush_timeouts == [5]
    assert conn.streams == set()


# --- _client_config (used by _open only) ---------------------------------------------------------


def test_client_config_does_not_open_a_connection(
    store: ClusterStore, registry: ConnectionRegistry, fakes: Fakes, certs: CertBundle
):
    store.create(sasl_ssl(certs))
    conf = registry._client_config("stg")
    assert conf["sasl.password"] == SASL_SECRET
    assert conf["socket.connection.setup.timeout.ms"] == "10000"
    assert "error_cb" not in conf
    assert all(isinstance(v, str) for v in conf.values())
    assert fakes.admins == []
    assert not registry.is_connected("stg")


def test_client_config_forces_tls_verification_on_a_hand_edited_entry(
    store: ClusterStore, registry: ConnectionRegistry, tmp_path: Path, certs: CertBundle
):
    store.create(sasl_ssl(certs))
    yaml_path = tmp_path / "cfg" / "clusters.yaml"
    text = yaml_path.read_text()
    assert "extra: {}" in text
    yaml_path.write_text(
        text.replace(
            "extra: {}",
            "extra: {enable.ssl.certificate.verification: 'false', "
            "ssl.endpoint.identification.algorithm: none}",
        )
    )

    conf = registry._client_config("stg")

    assert conf["enable.ssl.certificate.verification"] == "true"
    assert conf["ssl.endpoint.identification.algorithm"] == "https"


def test_client_config_of_unusable_cluster_is_a_conflict(
    store: ClusterStore, registry: ConnectionRegistry, memory_keyring: MemoryKeyring, certs
):
    store.create(sasl_ssl(certs))
    memory_keyring.data.clear()
    with pytest.raises(Conflict) as info:
        registry._client_config("stg")
    assert info.value.code == "cluster_unusable"


# --- probe() -----------------------------------------------------------------------------------


def test_probe_runs_the_check_and_keeps_nothing(registry: ConnectionRegistry, fakes: Fakes):
    registry.probe({"bootstrap.servers": "b9:9092", "security.protocol": "PLAINTEXT"})

    [admin] = fakes.admins
    assert admin.conf["bootstrap.servers"] == "b9:9092"
    assert admin.conf["allow.auto.create.topics"] == "false"
    assert admin.list_topics_timeouts == [10.0]
    assert fakes.producers == []
    assert registry.active() == []


def test_probe_failure_is_explained(registry: ConnectionRegistry, fakes: Fakes):
    fakes.on_list_topics = raise_kafka(KafkaError._TRANSPORT, "down")

    with pytest.raises(BrokerError) as info:
        registry.probe({"bootstrap.servers": "b9:9092"})
    assert info.value.code == "broker_unreachable"
    assert registry.active() == []


# --- concurrency and lifecycle ---------------------------------------------------------------


def run_threads(n: int, target) -> list[Any]:
    """Start `n` threads at once on `target()`; return each result or exception (in order)."""
    barrier = threading.Barrier(n)
    results: list[Any] = [None] * n

    def worker(i: int) -> None:
        barrier.wait()
        try:
            results[i] = target()
        except BaseException as exc:
            results[i] = exc

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10)
    return results


def hold_attempt_until_waiters(monkeypatch: pytest.MonkeyPatch, waiters: int) -> threading.Event:
    """Returns an event set once `waiters` requests are blocked on the in-flight connect.

    A test holds the connect open until then, so the waiters share it however slowly its threads
    start, instead of sleeping and hoping they have all arrived.
    """
    all_waiting = threading.Event()
    lock = threading.Lock()
    count = 0

    class CountingEvent(threading.Event):
        def wait(self, timeout: float | None = None) -> bool:
            nonlocal count
            with lock:
                count += 1
                if count >= waiters:
                    all_waiting.set()
            return super().wait(timeout)

    class CountingAttempt(registry_module._Attempt):
        def __init__(self) -> None:
            super().__init__()
            self.done = CountingEvent()

    monkeypatch.setattr(registry_module, "_Attempt", CountingAttempt)
    return all_waiting


def test_concurrent_gets_on_a_dead_cluster_share_one_attempt(
    store: ClusterStore, registry: ConnectionRegistry, fakes: Fakes, monkeypatch: pytest.MonkeyPatch
):
    store.create(plaintext())
    all_waiting = hold_attempt_until_waiters(monkeypatch, 4)

    def slow_failure(admin):
        assert all_waiting.wait(timeout=10), "the other four requests never queued behind it"
        raise KafkaException(KafkaError(KafkaError._TIMED_OUT, "Failed to get metadata"))

    fakes.on_list_topics = slow_failure
    results = run_threads(5, lambda: registry.get("dev"))

    assert all(isinstance(r, BrokerError) for r in results), results
    assert len(fakes.admins) == 1  # one shared attempt, not five serialized ones
    assert len({id(r) for r in results}) == 5  # each waiter raises its own exception object
    assert all(r.code == "broker_unreachable" for r in results)

    # a request arriving after the failure completes retries
    with pytest.raises(BrokerError):
        registry.get("dev")
    assert len(fakes.admins) == 2


def test_waiters_receive_the_connection_of_the_shared_attempt(
    store: ClusterStore, registry: ConnectionRegistry, fakes: Fakes, monkeypatch: pytest.MonkeyPatch
):
    store.create(plaintext())
    all_waiting = hold_attempt_until_waiters(monkeypatch, 4)

    def slow(admin):
        assert all_waiting.wait(timeout=10), "the other four requests never queued behind it"
        return object()

    fakes.on_list_topics = slow
    results = run_threads(5, lambda: registry.get("dev"))
    assert all(isinstance(r, ClusterConnection) for r in results), results
    assert all(r is results[0] for r in results)
    assert len(fakes.admins) == 1


def test_disconnect_waits_for_an_in_flight_connect_and_closes_it(
    store: ClusterStore, registry: ConnectionRegistry, fakes: Fakes
):
    store.create(plaintext())
    entered, release = threading.Event(), threading.Event()

    def gated(admin):
        entered.set()
        release.wait(timeout=5)
        return object()

    fakes.on_list_topics = gated
    results: list[Any] = []
    connector = threading.Thread(target=lambda: results.append(registry.get("dev")))
    connector.start()
    assert entered.wait(timeout=5)

    disconnector = threading.Thread(target=registry.disconnect, args=("dev",))
    disconnector.start()
    time.sleep(0.05)
    assert disconnector.is_alive()  # waiting for the in-flight connect
    release.set()
    connector.join(timeout=5)
    disconnector.join(timeout=5)

    assert not disconnector.is_alive()
    assert not registry.is_connected("dev")
    [conn] = results
    assert conn.closed
    assert fakes.producers[0].flush_timeouts == [5]


def test_connection_repr_has_no_secrets(
    store: ClusterStore, registry: ConnectionRegistry, certs: CertBundle
):
    store.create(sasl_ssl(certs))
    conn = registry.get("stg")
    assert SASL_SECRET not in repr(conn)
    assert SASL_SECRET not in str(conn)
    assert "stg" in repr(conn)


def test_close_marks_connection_closed(store: ClusterStore, registry: ConnectionRegistry):
    store.create(plaintext())
    conn = registry.get("dev")
    assert not conn.closed
    registry.disconnect("dev")
    assert conn.closed


def test_register_stream_on_live_connection(store: ClusterStore, registry: ConnectionRegistry):
    store.create(plaintext())
    conn = registry.get("dev")
    stop = threading.Event()

    registry.register_stream("dev", stop)
    assert stop in conn.streams
    assert not stop.is_set()

    registry.unregister_stream("dev", stop)
    assert stop not in conn.streams
    registry.unregister_stream("dev", stop)  # idempotent


def test_register_stream_without_connection_stops_immediately(
    store: ClusterStore, registry: ConnectionRegistry
):
    store.create(plaintext())
    stop = threading.Event()
    registry.register_stream("dev", stop)  # never connected
    assert stop.is_set()

    registry.get("dev")
    registry.disconnect("dev")
    late = threading.Event()
    registry.register_stream("dev", late)  # connection closed by DELETE/PUT
    assert late.is_set()
    registry.unregister_stream("dev", late)
    registry.unregister_stream("nope", late)


def test_register_stream_on_closed_connection_stops_immediately(
    store: ClusterStore, registry: ConnectionRegistry
):
    store.create(plaintext())
    conn = registry.get("dev")
    conn.close()  # closed but (artificially) still cached
    stop = threading.Event()
    registry.register_stream("dev", stop)
    assert stop.is_set()
    assert stop not in conn.streams


def test_disconnect_stops_registered_streams(store: ClusterStore, registry: ConnectionRegistry):
    store.create(plaintext())
    registry.get("dev")
    stop = threading.Event()
    registry.register_stream("dev", stop)
    registry.disconnect("dev")
    assert stop.is_set()


def test_close_all_closes_every_connection_despite_failures(
    store: ClusterStore, registry: ConnectionRegistry, fakes: Fakes, caplog
):
    for name in ("a", "b", "c"):
        store.create(plaintext(name))
        registry.get(name)

    def broken_flush(timeout=None):
        raise RuntimeError("flush failed: sasl.password=hunter2")

    fakes.producers[0].flush = broken_flush  # type: ignore[method-assign]
    registry.close_all()

    assert registry.active() == []
    assert [p.flush_timeouts for p in fakes.producers[1:]] == [[5], [5]]
    assert "RuntimeError" in caplog.text
    assert "hunter2" not in caplog.text


def test_waiters_get_a_clone_of_errors_with_keyword_only_init(
    store: ClusterStore, fakes: Fakes, monkeypatch: pytest.MonkeyPatch
):
    from kafka_web.config.truststore import TruststoreError

    store.create(plaintext())
    all_waiting = hold_attempt_until_waiters(monkeypatch, 2)

    def check(admin):
        assert all_waiting.wait(timeout=10), "the other two requests never queued behind it"
        raise TruststoreError("bad truststore", code="truststore_invalid")

    registry = ConnectionRegistry(
        store, admin_factory=fakes.admin, producer_factory=fakes.producer, check=check
    )
    results = run_threads(3, lambda: registry.get("dev"))
    assert all(isinstance(r, TruststoreError) for r in results), results
    assert {r.code for r in results} == {"truststore_invalid"}
    assert len(fakes.admins) == 1
