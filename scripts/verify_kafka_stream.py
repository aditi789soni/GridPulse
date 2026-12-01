"""Inspect and verify live telemetry messages stored in Apache Kafka."""

import argparse
import logging
import sys
import uuid
from collections import Counter

from confluent_kafka import Consumer, TopicPartition
from pydantic import ValidationError

from gridpulse.common.config import get_settings
from gridpulse.common.logging import configure_logging
from gridpulse.common.schemas import TelemetryEvent

logger = logging.getLogger("gridpulse.scripts.verify_kafka_stream")


def inspect_topic(topic: str, sample_limit: int = 1000) -> dict[str, object]:
    """Read real messages from Kafka partitions and compute verified stream stats."""
    settings = get_settings()
    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": f"gridpulse-verifier-{uuid.uuid4().hex[:8]}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )

    try:
        metadata = consumer.list_topics(topic=topic, timeout=10.0)
        topic_meta = metadata.topics.get(topic)
        if topic_meta is None or topic_meta.error is not None:
            raise RuntimeError(f"Topic {topic} not found or unreachable")

        partition_counts: dict[int, int] = {}
        assigned: list[TopicPartition] = []
        total_stored = 0

        for part_id in sorted(topic_meta.partitions.keys()):
            tp = TopicPartition(topic, part_id)
            low, high = consumer.get_watermark_offsets(tp, timeout=5.0)
            count = max(0, high - low)
            partition_counts[part_id] = count
            total_stored += count
            if count > 0:
                start_offset = max(low, high - max(1, sample_limit // len(topic_meta.partitions)))
                assigned.append(TopicPartition(topic, part_id, start_offset))

        valid_count = 0
        invalid_count = 0
        unique_assets: set[str] = set()
        asset_type_counts: Counter[str] = Counter()
        frequencies: list[float] = []
        sample_event: dict[str, object] | None = None

        if assigned:
            consumer.assign(assigned)
            empty_polls = 0
            while (valid_count + invalid_count) < sample_limit and empty_polls < 5:
                msg = consumer.poll(timeout=0.5)
                if msg is None:
                    empty_polls += 1
                    continue
                if msg.error():
                    continue
                empty_polls = 0
                raw_bytes = msg.value() or b""
                try:
                    event = TelemetryEvent.model_validate_json(raw_bytes)
                    valid_count += 1
                    unique_assets.add(event.asset_id)
                    asset_type_counts[event.asset_type.value] += 1
                    frequencies.append(event.grid_frequency_hz)
                    if sample_event is None:
                        sample_event = event.model_dump(mode="json")
                except ValidationError:
                    invalid_count += 1

        return {
            "topic": topic,
            "total_messages_in_topic": total_stored,
            "partition_message_counts": partition_counts,
            "sampled_messages": valid_count + invalid_count,
            "valid_telemetry_messages": valid_count,
            "malformed_messages_caught_by_schema": invalid_count,
            "unique_assets_observed": len(unique_assets),
            "asset_type_breakdown": dict(asset_type_counts),
            "min_frequency_hz": round(min(frequencies), 4) if frequencies else None,
            "max_frequency_hz": round(max(frequencies), 4) if frequencies else None,
            "avg_frequency_hz": (
                round(sum(frequencies) / len(frequencies), 4) if frequencies else None
            ),
            "sample_valid_event": sample_event,
        }
    finally:
        consumer.close()


def main() -> int:
    settings = get_settings()
    parser = argparse.ArgumentParser(
        description="Verify real messages stored in a GridPulse Kafka topic."
    )
    parser.add_argument("--topic", default=settings.kafka_telemetry_topic)
    parser.add_argument("--sample-limit", type=int, default=1200)
    args = parser.parse_args()

    configure_logging(settings.log_level)
    report = inspect_topic(args.topic, sample_limit=args.sample_limit)
    logger.info("Kafka stream verification report", extra=report)
    return 0 if int(report["total_messages_in_topic"]) > 0 else 1


if __name__ == "__main__":
    sys.exit(main())
