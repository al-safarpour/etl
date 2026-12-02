"""Kafka AdminClient helpers: topic metadata/creation, consumer lag, Debezium signals."""

import json
import logging
from functools import lru_cache

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from app.config import get_settings
from app.errors import unavailable

logger = logging.getLogger(__name__)

DATA_TOPIC_CONFIG = {"cleanup.policy": "delete", "retention.ms": str(7 * 24 * 3600 * 1000)}
SCHEMA_TOPIC_CONFIG = {"cleanup.policy": "delete", "retention.ms": "-1"}


@lru_cache
def admin() -> AdminClient:
    return AdminClient({"bootstrap.servers": get_settings().kafka_bootstrap_servers})


def list_topics() -> set[str]:
    try:
        return set(admin().list_topics(timeout=10).topics)
    except KafkaException as exc:
        raise unavailable("Kafka", exc) from exc


def create_topics(names: list[str], config: dict[str, str]) -> None:
    """Create missing topics with one partition each (stable ordering; versions derive from offsets)."""
    if not names:
        return
    rf = get_settings().kafka_replication_factor
    futures = admin().create_topics([NewTopic(n, num_partitions=1, replication_factor=rf, config=config) for n in names])
    for name, future in futures.items():
        try:
            future.result(timeout=30)
            logger.info("Created Kafka topic %s", name)
        except KafkaException as exc:
            if exc.args[0].name() != "TOPIC_ALREADY_EXISTS":
                raise unavailable("Kafka", exc) from exc


def end_offsets(topics: list[str]) -> dict[str, int]:
    """High watermark of partition 0 for each existing topic."""
    consumer = Consumer({"bootstrap.servers": get_settings().kafka_bootstrap_servers, "group.id": "replication-admin-probe"})
    try:
        existing = set(consumer.list_topics(timeout=10).topics)
        return {t: consumer.get_watermark_offsets(TopicPartition(t, 0), timeout=10)[1] for t in topics if t in existing}
    finally:
        consumer.close()


def consumer_lag(topics: list[str]) -> dict[str, dict]:
    """Per-topic committed offset, end offset and lag of the replication consumer group."""
    settings = get_settings()
    consumer = Consumer({"bootstrap.servers": settings.kafka_bootstrap_servers, "group.id": settings.kafka_consumer_group})
    try:
        existing = set(consumer.list_topics(timeout=10).topics)
        partitions = [TopicPartition(t, 0) for t in topics if t in existing]
        committed = consumer.committed(partitions, timeout=10) if partitions else []
        result = {}
        for tp in committed:
            low, high = consumer.get_watermark_offsets(TopicPartition(tp.topic, 0), timeout=10)
            position = tp.offset if tp.offset >= 0 else low
            result[tp.topic] = {"committed_offset": tp.offset if tp.offset >= 0 else None, "end_offset": high,
                                "lag_events": max(high - position, 0)}
        return result
    except KafkaException as exc:
        raise unavailable("Kafka", exc) from exc
    finally:
        consumer.close()


def send_signal(topic: str, key: str, signal: dict) -> None:
    producer = Producer({"bootstrap.servers": get_settings().kafka_bootstrap_servers})
    producer.produce(topic, key=key.encode(), value=json.dumps(signal).encode())
    if producer.flush(15) != 0:
        raise unavailable("Kafka", RuntimeError("signal was not delivered"))
