"""Existence checks for a topic that never ask the brokers about one topic by name."""

from typing import Any

from confluent_kafka.admin import TopicMetadata

from kafka_web.errors import NotFound
from kafka_web.kafka.errors import map_kafka_exception, mapped_kafka_call
from kafka_web.kafka.timeouts import ADMIN_CALL_S


def find_topic(admin: Any, topic: str, timeout: float = ADMIN_CALL_S) -> TopicMetadata:
    """Metadata of `topic`; 404 `topic_not_found` if the cluster has no such topic.

    Looks the topic up in the full listing, never by asking the brokers about that one name: a
    broker with `auto.create.topics.enable` may create a topic that is merely asked about, and
    viewing, publishing or resetting must never create one (a read-only cluster included). The
    throwaway consumers' `kafka/consumer.partition_ids` is the documented exception: it asks by
    name and relies on the forced `allow.auto.create.topics=false` (its docstring says why).
    """
    metadata = mapped_kafka_call(lambda: admin.list_topics(timeout=timeout))
    found = metadata.topics.get(topic)
    if found is None:
        raise NotFound(f"Topic {topic!r} does not exist", code="topic_not_found")
    if found.error is not None:
        raise map_kafka_exception(found.error)
    return found


def find_topic_with_partitions(
    admin: Any, topic: str, timeout: float = ADMIN_CALL_S
) -> TopicMetadata:
    """`find_topic`, and 404 `topic_not_found` as well if the topic has no partitions."""
    found = find_topic(admin, topic, timeout)
    if not found.partitions:
        raise NotFound(f"Topic {topic!r} does not exist", code="topic_not_found")
    return found


def topic_partition_ids(admin: Any, topic: str, timeout: float = ADMIN_CALL_S) -> list[int]:
    """Sorted partition ids of `topic`; 404 `topic_not_found` if it is missing or has none."""
    return sorted(find_topic_with_partitions(admin, topic, timeout).partitions)
