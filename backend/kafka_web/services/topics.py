"""Topic listing and topic configuration (spec §2), over a confluent-kafka admin client."""

from dataclasses import dataclass
from typing import Any

from confluent_kafka.admin import (
    AdminClient,
    ConfigResource,
    ConfigSource,
    ResourceType,
)
from confluent_kafka.admin import (
    ConfigEntry as BrokerConfigEntry,
)

from kafka_web.kafka.errors import mapped_kafka_call
from kafka_web.kafka.timeouts import ADMIN_CALL_S
from kafka_web.kafka.topic_lookup import find_topic_with_partitions
from kafka_web.services.humanize import humanize_config_value


@dataclass(frozen=True)
class TopicSummary:
    name: str
    partitions: int
    replication_factor: int
    internal: bool


@dataclass(frozen=True)
class PartitionDetail:
    id: int
    leader: int  # -1 when the partition has no leader
    replicas: list[int]
    isr: list[int]
    error: str | None = None  # KafkaError name of the partition's metadata error, if any


@dataclass(frozen=True)
class ConfigEntry:
    name: str
    value: str | None
    display_value: str | None
    is_default: bool
    source: str
    sensitive: bool


@dataclass(frozen=True)
class TopicConfig:
    name: str
    partitions: list[PartitionDetail]
    replication_factor: int
    entries: list[ConfigEntry]


def _replication_factor(partitions: dict[int, Any]) -> int:
    """Replica count of the lowest-numbered partition (0 for a topic without partitions)."""
    if not partitions:
        return 0
    return len(partitions[min(partitions)].replicas)


def list_topics(admin: AdminClient, timeout: float = ADMIN_CALL_S) -> list[TopicSummary]:
    metadata = mapped_kafka_call(lambda: admin.list_topics(timeout=timeout))
    return [
        TopicSummary(
            name=name,
            partitions=len(topic.partitions),
            replication_factor=_replication_factor(topic.partitions),
            internal=name.startswith("__"),
        )
        for name, topic in sorted(metadata.topics.items())
    ]


def _partition_details(partitions: dict[int, Any]) -> list[PartitionDetail]:
    return [
        PartitionDetail(
            id=p.id,
            leader=p.leader,
            replicas=list(p.replicas),
            isr=list(p.isrs),
            error=p.error.name() if p.error is not None else None,
        )
        for _, p in sorted(partitions.items())
    ]


def _entry_view(entry: BrokerConfigEntry) -> ConfigEntry:
    value = None if entry.is_sensitive else entry.value
    return ConfigEntry(
        name=entry.name,
        value=value,
        display_value=humanize_config_value(entry.name, value),
        is_default=bool(entry.is_default),
        source=ConfigSource(entry.source).name,
        sensitive=bool(entry.is_sensitive),
    )


def _config_entries(admin: AdminClient, topic: str, timeout: float) -> list[ConfigEntry]:
    resource = ConfigResource(ResourceType.TOPIC, topic)

    def fetch() -> dict[str, BrokerConfigEntry]:
        return admin.describe_configs([resource])[resource].result(timeout=timeout)

    entries = [_entry_view(entry) for entry in mapped_kafka_call(fetch).values()]
    return sorted(entries, key=lambda e: (e.is_default, e.name))


def describe_topic(admin: AdminClient, topic: str, timeout: float = ADMIN_CALL_S) -> TopicConfig:
    found = find_topic_with_partitions(admin, topic, timeout)
    return TopicConfig(
        name=topic,
        partitions=_partition_details(found.partitions),
        replication_factor=_replication_factor(found.partitions),
        entries=_config_entries(admin, topic, timeout),
    )
