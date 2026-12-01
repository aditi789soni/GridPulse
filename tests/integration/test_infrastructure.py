"""Phase 2 integration tests verifying live Apache Kafka (KRaft) and PostgreSQL."""

import json
import time
import uuid

import pytest
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from gridpulse.common.config import get_settings
from gridpulse.storage.database import Database


@pytest.mark.integration
def test_postgres_health_and_schema_tables_exist() -> None:
    """Verify PostgreSQL is reachable and all required tables & indexes exist."""
    with Database() as db:
        assert db.health_check() is True

        with db.connection() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT table_name
                FROM information_schema.tables
                WHERE table_schema = 'public'
                """
            )
            tables = {row["table_name"] for row in cur.fetchall()}

            assert {"assets", "telemetry", "alerts", "dlq_events", "dispatch_commands"}.issubset(
                tables
            )

            cur.execute(
                """
                SELECT indexname
                FROM pg_indexes
                WHERE schemaname = 'public'
                """
            )
            indexes = {row["indexname"] for row in cur.fetchall()}

            assert "idx_telemetry_asset_time" in indexes
            assert "idx_telemetry_ingested_at" in indexes
            assert "idx_alerts_status_detected" in indexes
            assert "idx_alerts_asset_status" in indexes
            assert "idx_dlq_received_at" in indexes


@pytest.mark.integration
def test_postgres_asset_write_and_cleanup() -> None:
    """Verify real INSERT/SELECT/DELETE round-trip on the assets table."""
    test_asset_id = f"TEST-{uuid.uuid4().hex[:8].upper()}"

    with Database() as db, db.connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO assets (
                    asset_id, name, asset_type, region,
                    rated_capacity_mw, latitude, longitude, status
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    test_asset_id,
                    "Phase 2 Smoke Turbine",
                    "wind_turbine",
                    "us-west",
                    3.5,
                    37.7749,
                    -122.4194,
                    "online",
                ),
            )
        conn.commit()

        with conn.cursor() as cur:
            cur.execute(
                "SELECT asset_id, asset_type, rated_capacity_mw FROM assets WHERE asset_id = %s",
                (test_asset_id,),
            )
            row = cur.fetchone()
            assert row is not None
            assert row["asset_id"] == test_asset_id
            assert row["asset_type"] == "wind_turbine"
            assert row["rated_capacity_mw"] == pytest.approx(3.5)

            cur.execute("DELETE FROM assets WHERE asset_id = %s", (test_asset_id,))
        conn.commit()


@pytest.mark.integration
def test_kafka_kraft_topics_exist_with_expected_partitions() -> None:
    """Verify Kafka KRaft broker is reachable and GridPulse topics have proper partitions."""
    settings = get_settings()
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
    metadata = admin.list_topics(timeout=10.0)

    assert len(metadata.brokers) >= 1
    assert settings.kafka_telemetry_topic in metadata.topics
    assert settings.kafka_dlq_topic in metadata.topics
    assert settings.kafka_alerts_topic in metadata.topics
    assert settings.kafka_commands_topic in metadata.topics

    assert len(metadata.topics[settings.kafka_telemetry_topic].partitions) == 6
    assert len(metadata.topics[settings.kafka_dlq_topic].partitions) == 3
    assert len(metadata.topics[settings.kafka_alerts_topic].partitions) == 3
    assert len(metadata.topics[settings.kafka_commands_topic].partitions) == 3


@pytest.mark.integration
def test_kafka_produce_and_consume_round_trip() -> None:
    """Produce a real JSON message to Kafka and verify a consumer reads it back."""
    settings = get_settings()
    probe_id = str(uuid.uuid4())
    probe_topic = f"grid.test.probe.{probe_id[:8]}"
    payload = {
        "probe_id": probe_id,
        "source": "phase2_integration_test",
        "power_output_mw": 4.2,
    }

    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
    create_futures = admin.create_topics(
        [NewTopic(topic=probe_topic, num_partitions=1, replication_factor=1)]
    )
    create_futures[probe_topic].result(timeout=10.0)

    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": f"gridpulse-phase2-test-{probe_id}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    producer = Producer({"bootstrap.servers": settings.kafka_bootstrap_servers})

    delivery_errors: list[str] = []
    delivered_location: dict[str, int] = {}

    def on_delivery(err, msg) -> None:
        if err is not None:
            delivery_errors.append(str(err))
        else:
            delivered_location["partition"] = msg.partition()
            delivered_location["offset"] = msg.offset()

    try:
        producer.produce(
            topic=probe_topic,
            key=probe_id.encode("utf-8"),
            value=json.dumps(payload).encode("utf-8"),
            on_delivery=on_delivery,
        )
        remaining = producer.flush(timeout=10.0)
        assert remaining == 0
        assert not delivery_errors
        assert "partition" in delivered_location and "offset" in delivered_location

        consumer.assign(
            [
                TopicPartition(
                    probe_topic,
                    delivered_location["partition"],
                    delivered_location["offset"],
                )
            ]
        )

        deadline = time.monotonic() + 10.0
        matched = None
        while time.monotonic() < deadline:
            msg = consumer.poll(timeout=1.0)
            if msg is None or msg.error():
                continue
            if msg.key() and msg.key().decode("utf-8") == probe_id:
                matched = json.loads(msg.value().decode("utf-8"))
                break

        assert matched is not None, "Did not receive produced probe message from Kafka"
        assert matched["probe_id"] == probe_id
        assert matched["power_output_mw"] == pytest.approx(4.2)
    finally:
        consumer.close()
        delete_futures = admin.delete_topics([probe_topic])
        delete_futures[probe_topic].result(timeout=10.0)
