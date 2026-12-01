"""Idempotent Kafka topic initializer for GridPulse (KRaft mode)."""

import logging
import sys
import time
from dataclasses import dataclass

from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from gridpulse.common.config import get_settings
from gridpulse.common.logging import configure_logging

logger = logging.getLogger("gridpulse.scripts.init_kafka_topics")


@dataclass(frozen=True)
class TopicSpec:
    """Configuration specification for a Kafka topic."""

    name: str
    num_partitions: int
    replication_factor: int = 1
    retention_ms: int = 86_400_000  # 24 hours


def get_topic_specs() -> list[TopicSpec]:
    """Return the required Kafka topics derived from application settings."""
    settings = get_settings()
    return [
        TopicSpec(
            name=settings.kafka_telemetry_topic,
            num_partitions=6,
            replication_factor=1,
            retention_ms=86_400_000,  # 24 hours
        ),
        TopicSpec(
            name=settings.kafka_dlq_topic,
            num_partitions=3,
            replication_factor=1,
            retention_ms=604_800_000,  # 7 days
        ),
        TopicSpec(
            name=settings.kafka_alerts_topic,
            num_partitions=3,
            replication_factor=1,
            retention_ms=604_800_000,  # 7 days
        ),
        TopicSpec(
            name=settings.kafka_commands_topic,
            num_partitions=3,
            replication_factor=1,
            retention_ms=604_800_000,  # 7 days
        ),
    ]


def wait_for_kafka(admin: AdminClient, timeout_seconds: float = 30.0) -> None:
    """Block until the Kafka broker answers a metadata request or raise TimeoutError."""
    deadline = time.monotonic() + timeout_seconds
    last_error: Exception | None = None

    while time.monotonic() < deadline:
        try:
            metadata = admin.list_topics(timeout=3.0)
            if metadata.brokers:
                logger.info(
                    "Connected to Kafka cluster",
                    extra={"broker_count": len(metadata.brokers)},
                )
                return
        except KafkaException as exc:
            last_error = exc
        time.sleep(1.0)

    raise TimeoutError(
        f"Kafka broker did not become ready within {timeout_seconds}s: {last_error}"
    )


def ensure_topics(bootstrap_servers: str | None = None) -> dict[str, int]:
    """Create all required GridPulse Kafka topics idempotently and return partition counts."""
    settings = get_settings()
    servers = bootstrap_servers or settings.kafka_bootstrap_servers
    admin = AdminClient({"bootstrap.servers": servers})

    wait_for_kafka(admin)
    existing = admin.list_topics(timeout=5.0).topics
    specs = get_topic_specs()

    to_create = [
        NewTopic(
            topic=spec.name,
            num_partitions=spec.num_partitions,
            replication_factor=spec.replication_factor,
            config={"retention.ms": str(spec.retention_ms)},
        )
        for spec in specs
        if spec.name not in existing
    ]

    if to_create:
        futures = admin.create_topics(to_create)
        for topic_name, future in futures.items():
            try:
                future.result(timeout=10.0)
                logger.info("Created Kafka topic", extra={"topic": topic_name})
            except KafkaException as exc:
                # Safe if another worker created the topic concurrently
                if "TOPIC_ALREADY_EXISTS" not in str(exc):
                    raise
                logger.info("Kafka topic already exists", extra={"topic": topic_name})
    else:
        logger.info("All GridPulse Kafka topics already exist")

    # Re-fetch metadata to confirm exact partition layout
    refreshed = admin.list_topics(timeout=5.0).topics
    result: dict[str, int] = {}
    for spec in specs:
        topic_meta = refreshed.get(spec.name)
        if topic_meta is None or topic_meta.error is not None:
            raise RuntimeError(f"Topic {spec.name} failed verification: {topic_meta}")
        result[spec.name] = len(topic_meta.partitions)

    return result


def main() -> int:
    settings = get_settings()
    configure_logging(settings.log_level)
    try:
        topics = ensure_topics()
        logger.info("Kafka topics verified", extra={"topics": topics})
        return 0
    except Exception:
        logger.exception("Failed to initialize Kafka topics")
        return 1


if __name__ == "__main__":
    sys.exit(main())
