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
# Defaults under the user's `extra`: a TCP/TLS connect never waits longer than the admin calls.
CLIENT_DEFAULTS = {"socket.connection.setup.timeout.ms": SOCKET_CONNECTION_SETUP_TIMEOUT_MS}
PRODUCER_DEFAULTS = {"message.timeout.ms": MESSAGE_TIMEOUT_MS}
# Forced over the user's `extra`: no client of ours may ever create a topic. A metadata request
# for a missing topic would otherwise create it on a broker that allows auto-creation (read-only
# clusters included), and a topic deleted between publish's existence check and produce() would
# be silently re-created.
FORCED = {"allow.auto.create.topics": "false"}
# Snapshot consumers only: a snapshot reads about `count` messages and stops, so librdkafka must not
# prefetch its defaults (100,000 messages, 64 MiB, both for the consumer's whole fetch queue). The
# queue minimum follows `count` (never below SNAPSHOT_MIN_QUEUED_MESSAGES); the byte cap is per
# client, and lowers but never raises a smaller `queued.max.messages.kbytes` from `extra`.
SNAPSHOT_MIN_QUEUED_MESSAGES = 1_000
SNAPSHOT_QUEUED_MAX_KBYTES = 4_096
# Stream consumers only: a replay stops polling while the browser is behind and relies on
# librdkafka to stop fetching once its prefetch is full. The default 64 MiB would let a stalled
# replay hold far more than the stream's own queue. Only the byte cap is lowered: the message
# limit stays at 100,000, which binds first for tiny messages (measured: 1-byte messages, about
# 100,000 read ahead and ~48 MiB of librdkafka overhead), because lowering it slowed replays of
# small messages 2-3x. Like the snapshot cap it never raises a smaller value from `extra`. Smaller
# caps cost throughput, since every refill of an emptied prefetch waits a fetch round trip:
# against a mock cluster 1 MiB ran a replay at ~12k msg/s and 256 KiB at ~5k msg/s, while 4 MiB
# and more kept up with the drain (~27k msg/s) on that small topic; 8 MiB leaves headroom.
STREAM_QUEUED_MAX_KBYTES = 8_192
# Forced over `extra` on TLS clusters (step 4).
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
    # Validation already rejects these; refuse again so no path can hand them to librdkafka.
    if blocked := [key for key in cfg.extra if loads_code(key)]:
        raise ValueError(f"extra holds properties that load code: {', '.join(blocked)}")
    for key in cfg.extra:
        if key not in ALLOWED_EXTRA_KEYS:
            # Old clusters.yaml entries may predate the allowlist; never log the value.
            logger.warning(
                "Ignoring extra property %r of cluster %r: not in the allowed list", key, cfg.name
            )
    conf.update({k: v for k, v in cfg.extra.items() if k in ALLOWED_EXTRA_KEYS})
    if cfg.uses_tls:
        # Forced after `extra`, like FORCED: TLS verification can't be turned off.
        # Old clusters.yaml entries may still carry an opt-out; this value wins over it.
        conf.update(TLS_VERIFICATION)
    return conf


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


def _capped_kbytes(base: dict[str, str], cap: int) -> str:
    """`cap`, or the cluster's own `queued.max.messages.kbytes` (from `extra`) when smaller."""
    try:
        own = int(base["queued.max.messages.kbytes"])
    except (KeyError, ValueError):
        return str(cap)
    return str(min(own, cap)) if own > 0 else str(cap)


def snapshot_consumer_config(base: dict[str, str], *, count: int) -> dict[str, Any]:
    """`consumer_config` for a snapshot of `count` messages, with the prefetch queue bounded."""
    return {
        **consumer_config(base, partition_eof=True),
        "queued.min.messages": str(max(count, SNAPSHOT_MIN_QUEUED_MESSAGES)),
        "queued.max.messages.kbytes": _capped_kbytes(base, SNAPSHOT_QUEUED_MAX_KBYTES),
    }


def stream_consumer_config(
    base: dict[str, str], *, error_cb: Callable[[Any], None]
) -> dict[str, Any]:
    """`consumer_config` for a live stream (no EOF events), with the prefetch queue bounded."""
    return {
        **consumer_config(base, partition_eof=False, error_cb=error_cb),
        "queued.max.messages.kbytes": _capped_kbytes(base, STREAM_QUEUED_MAX_KBYTES),
    }
