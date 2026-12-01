"""Verify persisted PostgreSQL rows and downstream Kafka DLQ/alert topics."""

import logging
import sys
import uuid

from confluent_kafka import Consumer, TopicPartition

from gridpulse.common.config import get_settings
from gridpulse.common.logging import configure_logging
from gridpulse.storage.database import Database

logger = logging.getLogger("gridpulse.scripts.verify_ingestion")


def _count_kafka_topic(bootstrap_servers: str, topic: str) -> int:
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": f"gridpulse-verify-ing-{uuid.uuid4().hex[:8]}",
            "enable.auto.commit": False,
        }
    )
    try:
        metadata = consumer.list_topics(topic=topic, timeout=10.0)
        topic_meta = metadata.topics.get(topic)
        if topic_meta is None or topic_meta.error is not None:
            return 0
        total = 0
        for part_id in topic_meta.partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, part_id), timeout=5.0)
            total += max(0, high - low)
        return total
    finally:
        consumer.close()


def main() -> int:
    settings = get_settings()
    configure_logging(settings.log_level)

    with Database() as db, db.connection() as conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) AS cnt FROM assets")
        assets_count = cur.fetchone()["cnt"]

        cur.execute("SELECT COUNT(*) AS cnt FROM telemetry")
        telemetry_count = cur.fetchone()["cnt"]

        cur.execute("SELECT COUNT(*) AS cnt FROM alerts")
        alerts_count = cur.fetchone()["cnt"]

        cur.execute("SELECT COUNT(*) AS cnt FROM dlq_events")
        dlq_count = cur.fetchone()["cnt"]

        cur.execute(
            """
            SELECT rule_name, severity, COUNT(*) AS cnt
            FROM alerts
            GROUP BY rule_name, severity
            ORDER BY cnt DESC, rule_name
            """
        )
        alert_breakdown = [dict(row) for row in cur.fetchall()]

        cur.execute(
            """
            SELECT error_type, error_message, kafka_partition, kafka_offset
            FROM dlq_events
            ORDER BY received_at DESC
            LIMIT 3
            """
        )
        sample_dlq = [dict(row) for row in cur.fetchall()]

        cur.execute(
            """
            SELECT
                ROUND(AVG(EXTRACT(EPOCH FROM (ingested_at - event_timestamp)) * 1000)::numeric, 2)
                    AS avg_db_e2e_ms,
                ROUND(MIN(EXTRACT(EPOCH FROM (ingested_at - event_timestamp)) * 1000)::numeric, 2)
                    AS min_db_e2e_ms,
                ROUND(MAX(EXTRACT(EPOCH FROM (ingested_at - event_timestamp)) * 1000)::numeric, 2)
                    AS max_db_e2e_ms
            FROM telemetry
            WHERE ingested_at >= NOW() - INTERVAL '2 minutes'
            """
        )
        latency_row = dict(cur.fetchone() or {})

    kafka_dlq_count = _count_kafka_topic(
        settings.kafka_bootstrap_servers, settings.kafka_dlq_topic
    )
    kafka_alerts_count = _count_kafka_topic(
        settings.kafka_bootstrap_servers, settings.kafka_alerts_topic
    )

    logger.info(
        "Phase 4 ingestion verification report",
        extra={
            "postgres_assets": assets_count,
            "postgres_telemetry": telemetry_count,
            "postgres_alerts": alerts_count,
            "postgres_dlq_events": dlq_count,
            "kafka_dlq_messages": kafka_dlq_count,
            "kafka_alert_messages": kafka_alerts_count,
            "alert_breakdown": alert_breakdown,
            "sample_dlq_events": sample_dlq,
            "recent_db_latency_ms": latency_row,
        },
    )
    return 0 if telemetry_count > 0 else 1


if __name__ == "__main__":
    sys.exit(main())
