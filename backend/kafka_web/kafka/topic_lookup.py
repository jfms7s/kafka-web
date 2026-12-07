"""Existence checks for a topic: one Metadata request for that name, never the full listing."""

from typing import Any

from confluent_kafka.admin import TopicMetadata

from kafka_web.errors import NotFound
from kafka_web.kafka.errors import map_kafka_exception, mapped_kafka_call
from kafka_web.kafka.timeouts import ADMIN_CALL_S


def find_topic(admin: Any, topic: str, timeout: float = ADMIN_CALL_S) -> TopicMetadata:
    """Metadata of `topic`; 404 `topic_not_found` if the cluster has no such topic.

    Asks the brokers about that one name instead of listing every topic (a multi-megabyte answer
    on a large cluster). A broker with `auto.create.topics.enable` creates a topic that a client
    merely asks about, unless the client says it must not: the admin client sends
    `allow.auto.create.topics=false` because `admin_config` forces it (`FORCED` in
    `kafka/client_config.py`), and that setting, not the shape of the request, is what keeps
    viewing, publishing or resetting from creating a topic (a read-only cluster included). Drop
    that key and this call must go back to the full listing. `kafka/consumer.partition_ids` relies
    on the same rule for the throwaway consumers.
    """
    metadata = mapped_kafka_call(lambda: admin.list_topics(topic, timeout=timeout))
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
