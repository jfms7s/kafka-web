"""Every librdkafka property the app sets, for every client type it creates.

This module is the only place cluster config is translated into librdkafka config. Each layer
below overrides the ones before it:

1. Defaults: `CLIENT_DEFAULTS` for every client, plus `PRODUCER_DEFAULTS` for the producer.
2. Typed fields of the cluster (bootstrap servers, security protocol, SASL, CA location,
   `client.id`).
3. The user's `extra`, limited to `ALLOWED_EXTRA_KEYS` (others are dropped with a warning;
   properties that load code are refused, never applied).
4. TLS clusters only: `TLS_VERIFICATION`, so `extra` can't turn certificate checks off.
5. Per client type: the throwaway-group consumer keys, then `FORCED`, then callbacks.

Steps 1-4 produce the base dict (`base_config`); `admin_config`, `producer_config`,
`consumer_config`, `snapshot_consumer_config`, `stream_consumer_config` apply step 5 (and the
producer defaults, under the base) to it.
"""

import logging
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

from confluent_kafka import IsolationLevel

from kafka_web.config.models import ALLOWED_EXTRA_KEYS, ClusterConfig, loads_code
from kafka_web.kafka.timeouts import MESSAGE_TIMEOUT_MS, SOCKET_CONNECTION_SETUP_TIMEOUT_MS

logger = logging.getLogger(__name__)

CLIENT_ID = "kafka-web"
CLIENT_DEFAULTS = {"socket.connection.setup.timeout.ms": SOCKET_CONNECTION_SETUP_TIMEOUT_MS}
PRODUCER_DEFAULTS = {"message.timeout.ms": MESSAGE_TIMEOUT_MS}
# Forced over `extra`: no client of ours may ever create a topic (metadata requests auto-create).
FORCED = {"allow.auto.create.topics": "false"}
# Snapshot consumers only: bound librdkafka's prefetch queue; the message minimum follows `count`.
SNAPSHOT_MIN_QUEUED_MESSAGES = 1_000
SNAPSHOT_QUEUED_MAX_KBYTES = 4_096
# Stream consumers only: byte cap on the prefetch queue.
STREAM_QUEUED_MAX_KBYTES = 8_192
# Search consumers only: a larger prefetch queue keeps a long scan network-bound.
SEARCH_QUEUED_MAX_KBYTES = 32_768
TLS_VERIFICATION = {
    "enable.ssl.certificate.verification": "true",
    "ssl.endpoint.identification.algorithm": "https",
}


def build_client_config(
    cfg: ClusterConfig, *, sasl_password: str | None, ca_location: Path | None
) -> dict[str, str]:
    """Steps 2-4 for `cfg`: typed fields, `extra`, TLS verification (no defaults).

    Callers must check usability first: a missing CA file (TLS) or password (SASL) is a
    programming error here and raises `ValueError`.
    """
    if cfg.uses_tls and ca_location is None:
        raise ValueError(f"ca_location is required for {cfg.security_protocol}")
    if cfg.uses_sasl and sasl_password is None:
        raise ValueError(f"sasl_password is required for {cfg.security_protocol}")

    servers = ",".join(part.strip() for part in cfg.bootstrap_servers.split(","))
    conf = {"bootstrap.servers": servers, "security.protocol": cfg.security_protocol}
    if cfg.uses_sasl:
        conf["sasl.mechanism"] = cfg.sasl_mechanism
        conf["sasl.username"] = cfg.sasl_username
        conf["sasl.password"] = sasl_password
    if cfg.uses_tls:
        conf["ssl.ca.location"] = str(ca_location)
    conf["client.id"] = CLIENT_ID
    conf.update(_allowed_extra(cfg))
    if cfg.uses_tls:
        # After `extra`: TLS verification can't be turned off.
        conf.update(TLS_VERIFICATION)
    return conf


def _allowed_extra(cfg: ClusterConfig) -> dict[str, str]:
    """`cfg.extra` limited to `ALLOWED_EXTRA_KEYS`; refuses keys that load code."""
    # Validation already rejects these; refuse again so no path can hand them to librdkafka.
    if blocked := [key for key in cfg.extra if loads_code(key)]:
        raise ValueError(f"extra holds properties that load code: {', '.join(blocked)}")
    for key in cfg.extra:
        if key not in ALLOWED_EXTRA_KEYS:
            # Never log the value.
            logger.warning(
                "Ignoring extra property %r of cluster %r: not in the allowed list", key, cfg.name
            )
    return {k: v for k, v in cfg.extra.items() if k in ALLOWED_EXTRA_KEYS}


def base_config(
    cfg: ClusterConfig, *, sasl_password: str | None, ca_location: Path | None
) -> dict[str, str]:
    """Steps 1-4: the shared base every client type is built from."""
    built = build_client_config(cfg, sasl_password=sasl_password, ca_location=ca_location)
    return {**CLIENT_DEFAULTS, **built}


def admin_config(base: dict[str, str], *, error_cb: Callable[[Any], None]) -> dict[str, Any]:
    return {**base, **FORCED, "error_cb": error_cb}


def producer_config(base: dict[str, str]) -> dict[str, str]:
    return {**PRODUCER_DEFAULTS, **base, **FORCED}


def consumer_config(
    base: dict[str, str],
    *,
    partition_eof: bool,
    error_cb: Callable[[Any], None] | None = None,
) -> dict[str, Any]:
    """A throwaway-group consumer: a fresh group id, no commits, `assign()` only."""
    conf: dict[str, Any] = {
        **base,
        "group.id": f"kafka-web-{uuid.uuid4()}",
        "enable.auto.commit": "false",
        "enable.partition.eof": "true" if partition_eof else "false",
        "auto.offset.reset": "earliest",
        **FORCED,
    }
    if error_cb is not None:
        conf["error_cb"] = error_cb
    return conf


def consumer_isolation_level(conf: dict[str, Any]) -> IsolationLevel:
    """The isolation level a consumer built from `conf` reads at (librdkafka's default:
    read_committed), so offsets looked up for it through the admin client agree with what it
    can actually fetch."""
    level = str(conf.get("isolation.level", "read_committed")).strip().lower()
    if level == "read_uncommitted":
        return IsolationLevel.READ_UNCOMMITTED
    return IsolationLevel.READ_COMMITTED


def snapshot_consumer_config(base: dict[str, str], *, count: int) -> dict[str, Any]:
    """`consumer_config` for a snapshot of `count` messages, with the prefetch queue bounded."""
    return {
        **consumer_config(base, partition_eof=True),
        "queued.min.messages": str(max(count, SNAPSHOT_MIN_QUEUED_MESSAGES)),
        "queued.max.messages.kbytes": str(SNAPSHOT_QUEUED_MAX_KBYTES),
    }


def stream_consumer_config(
    base: dict[str, str], *, error_cb: Callable[[Any], None]
) -> dict[str, Any]:
    """`consumer_config` for a live stream (no EOF events), with the prefetch queue bounded."""
    return {
        **consumer_config(base, partition_eof=False, error_cb=error_cb),
        "queued.max.messages.kbytes": str(STREAM_QUEUED_MAX_KBYTES),
    }


def search_consumer_config(base: dict[str, str]) -> dict[str, Any]:
    """`consumer_config` for a message search (EOF events on), with a 32 MiB prefetch queue."""
    return {
        **consumer_config(base, partition_eof=True),
        "queued.max.messages.kbytes": str(SEARCH_QUEUED_MAX_KBYTES),
    }
