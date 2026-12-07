"""Kafka containers (podman via the Docker API) and an API client for integration tests.

Every broker runs `apache/kafka:3.9.1` in KRaft combined mode, or the image named by the
`KAFKA_IT_IMAGE` environment variable (for example a 4.x tag, see the README) for the whole run;
`broker_major` gives tests the image's major version. Each listener's container port equals its
host port, so the broker can advertise `localhost:<port>` before the port mapping exists.

A test that should hold for both security setups takes the `broker` fixture through
`@over_every_broker`: it then runs once as `[plaintext]` and once as `[sasl_ssl]`, with `cluster`,
`topic_factory` and the setup producers following the chosen broker. Without the decorator
`broker` is the PLAINTEXT one.
"""

import os

from tests.integration.engine import default_docker_host

# Must be set before testcontainers is imported (it reads them at import time). CI points
# DOCKER_HOST at the runner's Docker socket; locally it defaults to the user's rootless podman.
os.environ.setdefault("DOCKER_HOST", default_docker_host())
os.environ.setdefault("TESTCONTAINERS_RYUK_DISABLED", "true")

import base64
import contextlib
import socket
import time
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, NamedTuple

import pytest
from confluent_kafka import Consumer, KafkaException, TopicPartition
from confluent_kafka.admin import (
    AdminClient,
    NewTopic,
    ScramCredentialInfo,
    ScramMechanism,
    UserScramCredentialUpsertion,
)
from cryptography import x509
from cryptography.hazmat.primitives import serialization
from fastapi.testclient import TestClient
from testcontainers.core.container import DockerContainer

from kafka_web.api.app import create_app
from kafka_web.config.secrets import SecretStore
from kafka_web.config.store import ClusterStore
from tests.conftest import CertBundle, MemoryKeyring, make_jks

IMAGE = os.environ.get("KAFKA_IT_IMAGE", "apache/kafka:3.9.1")
READY_TIMEOUT_S = 60
SASL_USERS = {"admin": "admin-secret", "app": "app-secret"}
SCRAM_USER, SCRAM_PASSWORD = "scram-app", "scram-secret"  # SCRAM-SHA-512, provisioned at start

BASE_ENV = {
    "KAFKA_NODE_ID": "1",
    "KAFKA_PROCESS_ROLES": "broker,controller",
    "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
    "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@localhost:9093",
    "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
    "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
    "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": "1",
    "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": "0",
    "KAFKA_NUM_PARTITIONS": "3",
    "KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false",
}


def image_major(image: str) -> int:
    """Major Kafka version from an image reference's tag: `apache/kafka:4.4.0` -> 4."""
    tag = image.rsplit("/", 1)[-1].partition(":")[2]
    major = tag.split(".", 1)[0]
    if not major.isdigit():
        raise ValueError(f"cannot read a Kafka version from image {image!r}; use a tag like 4.4.0")
    return int(major)


@pytest.fixture(scope="session")
def broker_major() -> int:
    """Major Kafka version of the brokers this run starts (from `IMAGE`'s tag)."""
    return image_major(IMAGE)


def _free_ports(count: int) -> list[int]:
    """`count` distinct free ports: all sockets stay bound until every port has been picked, so
    the OS cannot hand out the same port twice (picking them one by one could)."""
    with contextlib.ExitStack() as stack:
        ports = []
        for _ in range(count):
            sock = stack.enter_context(socket.socket())
            sock.bind(("127.0.0.1", 0))
            ports.append(sock.getsockname()[1])
    return ports


def _wait_ready(container: DockerContainer, conf: dict[str, Any]) -> None:
    """Poll `list_topics` until the broker answers; fail with the container log on timeout."""
    deadline = time.monotonic() + READY_TIMEOUT_S
    while True:
        try:
            AdminClient(conf).list_topics(timeout=2)
            return
        except KafkaException:
            pass
        container.reload()
        if container.status != "running" or time.monotonic() > deadline:
            stdout, stderr = container.get_logs()
            log = (stdout + stderr).decode(errors="replace")[-4000:]
            raise RuntimeError(f"Kafka container not ready ({container.status}):\n{log}")
        time.sleep(0.5)


def _start(env: dict[str, str], ports: list[int], files: dict[str, bytes]) -> DockerContainer:
    container = DockerContainer(IMAGE, env={**BASE_ENV, **env})
    for port in ports:
        container.with_bind_ports(port, port)
    for path, content in files.items():
        container.with_copy_into_container(content, path, 0o644)
    container.with_name(f"kafka-web-it-{ports[0]}")
    try:
        return container.start()
    except BaseException:
        with contextlib.suppress(Exception):  # remove a created-but-not-started container
            container.stop()
        raise


def _plaintext_env(port: int) -> dict[str, str]:
    return {
        "KAFKA_LISTENERS": f"PLAINTEXT://:{port},CONTROLLER://:9093",
        "KAFKA_ADVERTISED_LISTENERS": f"PLAINTEXT://localhost:{port}",
        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
    }


@pytest.fixture(scope="session")
def kafka_plaintext() -> Iterator[str]:
    """Bootstrap servers (`localhost:<port>`) of a PLAINTEXT broker."""
    [port] = _free_ports(1)
    container = _start(_plaintext_env(port), [port], {})
    try:
        bootstrap = f"localhost:{port}"
        _wait_ready(container, {"bootstrap.servers": bootstrap})
        yield bootstrap
    finally:
        container.stop()


@pytest.fixture
def auto_create_kafka() -> Iterator[str]:
    """Bootstrap of a broker of its own that *would* create a topic on first use."""
    [port] = _free_ports(1)
    env = {**_plaintext_env(port), "KAFKA_AUTO_CREATE_TOPICS_ENABLE": "true"}
    container = _start(env, [port], {})
    try:
        bootstrap = f"localhost:{port}"
        _wait_ready(container, {"bootstrap.servers": bootstrap})
        yield bootstrap
    finally:
        with contextlib.suppress(Exception):
            container.stop()


@pytest.fixture
def disposable_kafka() -> Iterator[tuple[str, DockerContainer]]:
    """`(bootstrap, container)` of a PLAINTEXT broker of the test's own, which it may stop."""
    [port] = _free_ports(1)
    container = _start(_plaintext_env(port), [port], {})
    try:
        bootstrap = f"localhost:{port}"
        _wait_ready(container, {"bootstrap.servers": bootstrap})
        yield bootstrap, container
    finally:
        with contextlib.suppress(Exception):  # already stopped and removed by the test
            container.stop()


def broker_pem(certs: CertBundle) -> bytes:
    """PEM keystore for Kafka: unencrypted PKCS#8 key, leaf certificate, CA certificate."""
    key = certs.leaf_key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
    chain = [c.public_bytes(serialization.Encoding.PEM) for c in (certs.leaf_cert, certs.ca_cert)]
    return key + b"".join(chain)


class SaslSslBroker(NamedTuple):
    bootstrap: str  # the SASL_SSL listener, what the app is pointed at
    plain_bootstrap: str  # the same broker's PLAINTEXT listener, for credential-free test setup
    certs: CertBundle


def _upsert_scram_user(plain_bootstrap: str) -> None:
    """Create the SCRAM-SHA-512 user `SCRAM_USER` over the broker's PLAINTEXT listener."""
    upsertion = UserScramCredentialUpsertion(
        SCRAM_USER,
        ScramCredentialInfo(ScramMechanism.SCRAM_SHA_512, 4096),
        SCRAM_PASSWORD.encode(),
    )
    admin = AdminClient({"bootstrap.servers": plain_bootstrap})
    admin.alter_user_scram_credentials([upsertion])[SCRAM_USER].result(timeout=10)


@pytest.fixture(scope="session")
def sasl_ssl_broker(
    certs: CertBundle, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[SaslSslBroker]:
    """A broker whose client listener is SASL_SSL with SASL/PLAIN and SCRAM-SHA-512, started once
    per session.

    PLAIN users: admin/admin-secret, app/app-secret (from the JAAS config). SCRAM-SHA-512 user:
    `SCRAM_USER`/`SCRAM_PASSWORD`, upserted through the admin API once the broker is up (KRaft
    keeps SCRAM credentials in the metadata log, so no storage-format step is needed).

    The broker certificate (CN/SAN localhost) is signed by `certs.ca_cert`; inter-broker traffic
    uses an internal PLAINTEXT listener, which is also advertised (as `localhost:<plain_port>`)
    so test setup can reach the broker without credentials.

    Two deliberate deviations from the obvious setup, both forced by the image's entrypoint:
    - The SASL_SSL listener is *named* EXTERNAL. The entrypoint greps the advertised listeners
      for `SSL://` / `SASL_` and then insists on JKS-style keystore credential files under
      /etc/kafka/secrets, which a PEM keystore (no keystore password) cannot satisfy.
    - The keystore is copied into the container before start (Docker API `put_archive`)
      instead of bind-mounted: no SELinux relabelling (`:Z`) and no rootless-podman UID
      mapping questions about who may read the file.
    """
    plain_port, sasl_port = _free_ports(2)
    jaas = (
        "org.apache.kafka.common.security.plain.PlainLoginModule required "
        'username="admin" password="admin-secret" '
        + " ".join(f'user_{user}="{password}"' for user, password in SASL_USERS.items())
        + ";"
    )
    container = _start(
        {
            "KAFKA_LISTENERS": (
                f"PLAINTEXT://:{plain_port},EXTERNAL://:{sasl_port},CONTROLLER://:9093"
            ),
            "KAFKA_ADVERTISED_LISTENERS": (
                f"PLAINTEXT://localhost:{plain_port},EXTERNAL://localhost:{sasl_port}"
            ),
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": (
                "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,EXTERNAL:SASL_SSL"
            ),
            "KAFKA_INTER_BROKER_LISTENER_NAME": "PLAINTEXT",
            "KAFKA_SASL_ENABLED_MECHANISMS": "PLAIN,SCRAM-SHA-512",
            "KAFKA_LISTENER_NAME_EXTERNAL_PLAIN_SASL_JAAS_CONFIG": jaas,
            # listener.name.external.scram-sha-512.sasl.jaas.config (`___` maps to `-`)
            "KAFKA_LISTENER_NAME_EXTERNAL_SCRAM___SHA___512_SASL_JAAS_CONFIG": (
                "org.apache.kafka.common.security.scram.ScramLoginModule required;"
            ),
            "KAFKA_SSL_KEYSTORE_TYPE": "PEM",
            "KAFKA_SSL_KEYSTORE_LOCATION": "/certs/broker.pem",
        },
        [plain_port, sasl_port],
        {"/certs/broker.pem": broker_pem(certs)},
    )
    try:
        ca_file = tmp_path_factory.mktemp("sasl-ssl") / "ca.pem"
        ca_file.write_bytes(certs.ca_cert.public_bytes(serialization.Encoding.PEM))
        bootstrap = f"localhost:{sasl_port}"
        sasl_ssl_conf = {
            "bootstrap.servers": bootstrap,
            "security.protocol": "SASL_SSL",
            "ssl.ca.location": str(ca_file),
        }
        _wait_ready(
            container,
            {
                **sasl_ssl_conf,
                "sasl.mechanism": "PLAIN",
                "sasl.username": "admin",
                "sasl.password": SASL_USERS["admin"],
            },
        )
        _upsert_scram_user(f"localhost:{plain_port}")
        _wait_ready(  # the credential reaches the SASL_SSL listener through the metadata log
            container,
            {
                **sasl_ssl_conf,
                "sasl.mechanism": "SCRAM-SHA-512",
                "sasl.username": SCRAM_USER,
                "sasl.password": SCRAM_PASSWORD,
            },
        )
        yield SaslSslBroker(bootstrap, f"localhost:{plain_port}", certs)
    finally:
        container.stop()


@pytest.fixture(scope="session")
def kafka_sasl_ssl(sasl_ssl_broker: SaslSslBroker) -> tuple[str, CertBundle]:
    """`(bootstrap, certs)` of the SASL_SSL listener of `sasl_ssl_broker`."""
    return sasl_ssl_broker.bootstrap, sasl_ssl_broker.certs


def plaintext_body(bootstrap: str, name: str = "local") -> dict[str, Any]:
    """`POST /api/clusters` body for a PLAINTEXT cluster."""
    return {"name": name, "env": "dev", "bootstrap_servers": bootstrap}


def sasl_ssl_body(
    bootstrap: str,
    ca_cert: x509.Certificate,
    *,
    name: str = "secure",
    mechanism: str = "PLAIN",
    username: str = "app",
    password: str = SASL_USERS["app"],
) -> dict[str, Any]:
    """`POST /api/clusters` body for a SASL_SSL cluster with a JKS truststore; by default
    SASL/PLAIN as user `app`."""
    return {
        "name": name,
        "env": "stg",
        "bootstrap_servers": bootstrap,
        "security_protocol": "SASL_SSL",
        "sasl_mechanism": mechanism,
        "sasl_username": username,
        "sasl_password": password,
        "truststore_base64": base64.b64encode(make_jks([ca_cert], "changeit")).decode(),
        "truststore_password": "changeit",
    }


@dataclass(frozen=True)
class Broker:
    """A broker as a test sees it: how the app registers it and how test setup reaches it."""

    kind: str  # one of BROKER_KINDS
    cluster_body: dict[str, Any]  # registered through the API, so the app's own config path runs
    setup_bootstrap: str  # PLAINTEXT listener for creating topics and producing fixtures

    @property
    def name(self) -> str:
        return self.cluster_body["name"]


BROKER_KINDS = ["plaintext", "sasl_ssl"]
over_every_broker = pytest.mark.parametrize("broker", BROKER_KINDS, indirect=True)


@pytest.fixture
def broker(request: pytest.FixtureRequest) -> Broker:
    """The PLAINTEXT broker, or the one `@over_every_broker` picked for this run of the test.

    The SASL_SSL container is requested lazily, so a run that never needs it never starts it.
    """
    kind = getattr(request, "param", "plaintext")
    if kind == "plaintext":
        bootstrap: str = request.getfixturevalue("kafka_plaintext")
        return Broker(kind, plaintext_body(bootstrap), bootstrap)
    if kind == "sasl_ssl":
        secure: SaslSslBroker = request.getfixturevalue("sasl_ssl_broker")
        body = sasl_ssl_body(secure.bootstrap, secure.certs.ca_cert)
        return Broker(kind, body, secure.plain_bootstrap)
    raise ValueError(f"unknown broker kind {kind!r}, expected one of {BROKER_KINDS}")


def _wait_partitions_serving(bootstrap: str, topic: str, partitions: int) -> None:
    """Block until every partition answers a watermark query.

    Right after `create_topics` resolves a leader may still answer NOT_LEADER_FOR_PARTITION.
    """
    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": f"it-wait-{uuid.uuid4()}"})
    deadline = time.monotonic() + READY_TIMEOUT_S
    try:
        for partition in range(partitions):
            while True:
                try:
                    consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=2)
                    break
                except KafkaException:
                    if time.monotonic() > deadline:
                        raise
                    time.sleep(0.1)
    finally:
        consumer.close()


@pytest.fixture
def topic_factory(broker: Broker) -> Iterator[Callable[..., str]]:
    """`create(partitions=3, config=None) -> name`: unique topics on `broker`, deleted after the
    test.

    Returns once every partition is serving, so tests never race the leader election.
    """
    bootstrap = broker.setup_bootstrap
    admin = AdminClient({"bootstrap.servers": bootstrap})
    created: list[str] = []

    def create(partitions: int = 3, config: dict[str, str] | None = None) -> str:
        name = f"it-{uuid.uuid4().hex[:12]}"
        future = admin.create_topics([NewTopic(name, partitions, 1, config=config or {})])[name]
        future.result(timeout=10)
        created.append(name)
        _wait_partitions_serving(bootstrap, name, partitions)
        return name

    yield create
    if created:
        for future in admin.delete_topics(created).values():
            future.result(timeout=10)


@pytest.fixture
def store(tmp_path: Path, memory_keyring: MemoryKeyring) -> ClusterStore:
    return ClusterStore(tmp_path / "cfg", SecretStore(memory_keyring))


@pytest.fixture
def api(store: ClusterStore) -> Iterator[TestClient]:
    """The real app (real registry, real Kafka clients) over a temp config dir + memory keyring."""
    with TestClient(create_app(store=store), base_url="http://127.0.0.1:8000") as client:
        yield client


@pytest.fixture
def cluster(api: TestClient, broker: Broker) -> str:
    """Name of `broker`, registered through the API (not connected yet)."""
    response = api.post("/api/clusters", json=broker.cluster_body)
    assert response.status_code == 201, response.text
    return broker.name
