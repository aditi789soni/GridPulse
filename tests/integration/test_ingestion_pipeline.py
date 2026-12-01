"""Phase 4 live Kafka + PostgreSQL integration tests for the real-time ingestion engine."""

import time
import uuid
from datetime import UTC, datetime

import pytest
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from gridpulse.common.config import get_settings
from gridpulse.common.schemas import (
    AlertEvent,
    AssetMetadata,
    AssetType,
    DLQEvent,
    TelemetryEvent,
)
from gridpulse.ingestion.worker import IngestionWorker
from gridpulse.storage.database import Database
from gridpulse.storage.repositories import GridPulseRepository


def _create_topics(bootstrap_servers: str, names: list[str], partitions: int = 3) -> AdminClient:
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    futures = admin.create_topics(
        [NewTopic(topic=name, num_partitions=partitions, replication_factor=1) for name in names]
    )
    for future in futures.values():
        future.result(timeout=10.0)
    return admin


def _consume_all(
    bootstrap_servers: str, topic: str, partitions: int, expected: int
) -> list[bytes]:
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": f"gridpulse-ing-verify-{uuid.uuid4().hex[:8]}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    results: list[bytes] = []
    try:
        consumer.assign([TopicPartition(topic, p, 0) for p in range(partitions)])
        deadline = time.monotonic() + 10.0
        while len(results) < expected and time.monotonic() < deadline:
            msg = consumer.poll(timeout=0.5)
            if msg is None or msg.error():
                continue
            results.append(msg.value() or b"")
    finally:
        consumer.close()
    return results


@pytest.mark.integration
def test_ingestion_end_to_end_validation_dlq_anomalies_dedup_and_postgres() -> None:
    """Verify real Kafka -> IngestionWorker -> PostgreSQL + DLQ + Alerts topics end to end."""
    settings = get_settings()
    run_id = uuid.uuid4().hex[:8]
    raw_topic = f"grid.test.raw.{run_id}"
    dlq_topic = f"grid.test.dlq.{run_id}"
    alerts_topic = f"grid.test.alerts.{run_id}"
    group_id = f"gridpulse-test-group-{run_id}"

    # Isolated test asset IDs that conform to ^[A-Z]+-\d{3}$ and are cleaned up in finally
    wind_id = "TWI-901"
    solar_id = "TSO-902"
    bess_id = "TBE-903"
    test_asset_ids = [wind_id, solar_id, bess_id]

    admin = _create_topics(
        settings.kafka_bootstrap_servers, [raw_topic, dlq_topic, alerts_topic], partitions=3
    )

    test_assets = [
        AssetMetadata(
            asset_id=wind_id,
            name="Integration Test Wind",
            asset_type=AssetType.WIND_TURBINE,
            region="in-west",
            rated_capacity_mw=5.0,
            latitude=23.0,
            longitude=72.5,
        ),
        AssetMetadata(
            asset_id=solar_id,
            name="Integration Test Solar",
            asset_type=AssetType.SOLAR_INVERTER,
            region="in-south",
            rated_capacity_mw=4.0,
            latitude=11.1,
            longitude=78.6,
        ),
        AssetMetadata(
            asset_id=bess_id,
            name="Integration Test Battery",
            asset_type=AssetType.BATTERY_STORAGE,
            region="eu-central",
            rated_capacity_mw=8.0,
            latitude=51.1,
            longitude=10.4,
        ),
    ]

    with Database() as db:
        GridPulseRepository(db).upsert_assets(test_assets)

    try:
        now = datetime.now(tz=UTC)
        healthy_wind = TelemetryEvent(
            event_id=uuid.uuid4(),
            asset_id=wind_id,
            asset_type=AssetType.WIND_TURBINE,
            event_timestamp=now,
            power_output_mw=4.4,
            voltage_kv=33.0,
            grid_frequency_hz=50.01,
            temperature_c=53.0,
            wind_speed_mps=11.2,
        )
        freq_drift = TelemetryEvent(
            event_id=uuid.uuid4(),
            asset_id=solar_id,
            asset_type=AssetType.SOLAR_INVERTER,
            event_timestamp=now,
            power_output_mw=3.1,
            voltage_kv=33.0,
            grid_frequency_hz=49.12,  # Critical under-frequency (< 49.2 Hz)
            temperature_c=50.0,
            irradiance_wm2=800.0,
        )
        hot_and_sag = TelemetryEvent(
            event_id=uuid.uuid4(),
            asset_id=solar_id,
            asset_type=AssetType.SOLAR_INVERTER,
            event_timestamp=now,
            power_output_mw=2.9,
            voltage_kv=27.4,  # Critical voltage sag (< 28.0 kV)
            grid_frequency_hz=50.0,
            temperature_c=97.5,  # Critical over-temperature (>= 95.0 C)
            irradiance_wm2=780.0,
        )
        power_drop = TelemetryEvent(
            event_id=uuid.uuid4(),
            asset_id=wind_id,
            asset_type=AssetType.WIND_TURBINE,
            event_timestamp=now,
            power_output_mw=0.03,  # Sudden drop despite strong wind
            voltage_kv=33.0,
            grid_frequency_hz=50.0,
            temperature_c=54.0,
            wind_speed_mps=11.5,
        )
        low_soc = TelemetryEvent(
            event_id=uuid.uuid4(),
            asset_id=bess_id,
            asset_type=AssetType.BATTERY_STORAGE,
            event_timestamp=now,
            power_output_mw=3.0,
            voltage_kv=33.0,
            grid_frequency_hz=50.0,
            temperature_c=34.0,
            state_of_charge_pct=6.8,  # Critical low battery (< 10%)
        )

        raw_messages: list[tuple[str, bytes]] = [
            (wind_id, healthy_wind.model_dump_json().encode("utf-8")),
            (wind_id, healthy_wind.model_dump_json().encode("utf-8")),  # Exact duplicate event_id
            (solar_id, freq_drift.model_dump_json().encode("utf-8")),
            (solar_id, hot_and_sag.model_dump_json().encode("utf-8")),
            (wind_id, power_drop.model_dump_json().encode("utf-8")),
            (bess_id, low_soc.model_dump_json().encode("utf-8")),
            (wind_id, b'{"asset_id":"TWI-901","broken":'),  # Malformed JSON
            (
                solar_id,
                b'{"asset_id":"TSO-902","asset_type":"solar_inverter","event_timestamp":"2026-11-30T12:00:00Z","power_output_mw":2.0,"voltage_kv":33.0,"grid_frequency_hz":99.9,"temperature_c":40.0,"irradiance_wm2":600.0}',
            ),
        ]

        producer = Producer({"bootstrap.servers": settings.kafka_bootstrap_servers})
        for key, payload in raw_messages:
            producer.produce(topic=raw_topic, key=key.encode("utf-8"), value=payload)
        assert producer.flush(timeout=10.0) == 0

        worker = IngestionWorker(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            telemetry_topic=raw_topic,
            dlq_topic=dlq_topic,
            alerts_topic=alerts_topic,
            consumer_group=group_id,
            batch_size=4,
            batch_flush_interval_seconds=0.2,
            seed_fleet=False,
        )
        stats = worker.run(max_messages=8, duration_seconds=20.0)

        assert stats.messages_consumed == 8
        assert stats.valid_messages == 6
        assert stats.telemetry_rows_inserted == 5  # 6 valid minus 1 duplicate event_id
        assert stats.duplicate_messages_skipped == 1
        assert stats.dlq_messages_routed == 2
        assert stats.alerts_detected == 5
        assert stats.alerts_persisted == 5
        assert stats.processing_throughput_msg_per_sec > 0

        # Verify actual PostgreSQL rows
        with Database() as db, db.connection() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*) AS cnt FROM telemetry WHERE asset_id = ANY(%s)",
                (test_asset_ids,),
            )
            assert cur.fetchone()["cnt"] == 5

            cur.execute(
                "SELECT rule_name, severity FROM alerts WHERE asset_id = ANY(%s)",
                (test_asset_ids,),
            )
            alert_rows = cur.fetchall()
            assert len(alert_rows) == 5
            assert {r["rule_name"] for r in alert_rows} == {
                "grid_frequency_drift",
                "over_temperature",
                "voltage_sag",
                "sudden_power_drop",
                "battery_low_soc",
            }

            cur.execute(
                "SELECT error_type, error_message FROM dlq_events WHERE source_topic = %s",
                (raw_topic,),
            )
            dlq_rows = cur.fetchall()
            assert len(dlq_rows) == 2
            assert all(r["error_type"] == "ValidationError" for r in dlq_rows)
            assert any("grid_frequency_hz" in r["error_message"] for r in dlq_rows)

            cur.execute(
                "SELECT asset_id, status FROM assets WHERE asset_id = ANY(%s)",
                (test_asset_ids,),
            )
            statuses = {r["asset_id"]: r["status"] for r in cur.fetchall()}
            assert statuses[wind_id] == "degraded"
            assert statuses[solar_id] == "degraded"
            assert statuses[bess_id] == "degraded"

        # Verify actual Kafka DLQ and Alerts topics received all envelopes
        kafka_dlq_bytes = _consume_all(settings.kafka_bootstrap_servers, dlq_topic, 3, expected=2)
        assert len(kafka_dlq_bytes) == 2
        parsed_dlq = [DLQEvent.model_validate_json(b) for b in kafka_dlq_bytes]
        assert all(evt.source_topic == raw_topic for evt in parsed_dlq)

        kafka_alert_bytes = _consume_all(
            settings.kafka_bootstrap_servers, alerts_topic, 3, expected=5
        )
        assert len(kafka_alert_bytes) == 5
        parsed_alerts = [AlertEvent.model_validate_json(b) for b in kafka_alert_bytes]
        assert {a.rule_name for a in parsed_alerts} == {
            "grid_frequency_drift",
            "over_temperature",
            "voltage_sag",
            "sudden_power_drop",
            "battery_low_soc",
        }
    finally:
        # Clean up isolated test rows & topics so production data remains untouched
        with Database() as db, db.connection() as conn, conn.cursor() as cur:
            cur.execute("DELETE FROM dlq_events WHERE source_topic = %s", (raw_topic,))
            cur.execute("DELETE FROM assets WHERE asset_id = ANY(%s)", (test_asset_ids,))
            conn.commit()
        for future in admin.delete_topics([raw_topic, dlq_topic, alerts_topic]).values():
            future.result(timeout=10.0)


@pytest.mark.integration
def test_ingestion_duplicate_replay_and_graceful_shutdown() -> None:
    """Verify cross-run event_id deduplication and graceful stop via request_stop()."""
    settings = get_settings()
    run_id = uuid.uuid4().hex[:8]
    raw_topic = f"grid.test.replay.raw.{run_id}"
    dlq_topic = f"grid.test.replay.dlq.{run_id}"
    alerts_topic = f"grid.test.replay.alerts.{run_id}"
    asset_id = "TWI-909"

    admin = _create_topics(
        settings.kafka_bootstrap_servers, [raw_topic, dlq_topic, alerts_topic], partitions=1
    )

    with Database() as db:
        GridPulseRepository(db).upsert_assets(
            [
                AssetMetadata(
                    asset_id=asset_id,
                    name="Replay Test Wind",
                    asset_type=AssetType.WIND_TURBINE,
                    region="eu-north",
                    rated_capacity_mw=5.0,
                    latitude=55.6,
                    longitude=12.5,
                )
            ]
        )

    try:
        events = [
            TelemetryEvent(
                event_id=uuid.uuid4(),
                asset_id=asset_id,
                asset_type=AssetType.WIND_TURBINE,
                event_timestamp=datetime.now(tz=UTC),
                power_output_mw=4.0,
                voltage_kv=33.0,
                grid_frequency_hz=49.10,  # Triggers critical alert
                temperature_c=50.0,
                wind_speed_mps=10.5,
            )
            for _ in range(5)
        ]

        producer = Producer({"bootstrap.servers": settings.kafka_bootstrap_servers})
        for evt in events:
            producer.produce(
                topic=raw_topic,
                key=asset_id.encode("utf-8"),
                value=evt.model_dump_json().encode("utf-8"),
            )
        assert producer.flush(timeout=10.0) == 0

        # First consumer ingests all 5 events and exits cleanly after idle timeout
        worker1 = IngestionWorker(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            telemetry_topic=raw_topic,
            dlq_topic=dlq_topic,
            alerts_topic=alerts_topic,
            consumer_group=f"gridpulse-replay-g1-{run_id}",
            batch_size=10,
            batch_flush_interval_seconds=0.2,
            seed_fleet=False,
        )
        stats1 = worker1.run(idle_timeout_seconds=1.5, duration_seconds=15.0)
        assert stats1.messages_consumed == 5
        assert stats1.telemetry_rows_inserted == 5
        assert stats1.duplicate_messages_skipped == 0
        assert stats1.alerts_persisted == 5

        # Second consumer group replays the exact same 5 Kafka messages -> 0 duplicate DB rows!
        worker2 = IngestionWorker(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            telemetry_topic=raw_topic,
            dlq_topic=dlq_topic,
            alerts_topic=alerts_topic,
            consumer_group=f"gridpulse-replay-g2-{run_id}",
            batch_size=10,
            batch_flush_interval_seconds=0.2,
            seed_fleet=False,
        )
        stats2 = worker2.run(max_messages=5, duration_seconds=15.0)
        assert stats2.messages_consumed == 5
        assert stats2.telemetry_rows_inserted == 0
        assert stats2.duplicate_messages_skipped == 5
        assert stats2.alerts_persisted == 0

        with Database() as db, db.connection() as conn, conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) AS cnt FROM telemetry WHERE asset_id = %s", (asset_id,))
            assert cur.fetchone()["cnt"] == 5
            cur.execute("SELECT COUNT(*) AS cnt FROM alerts WHERE asset_id = %s", (asset_id,))
            assert cur.fetchone()["cnt"] == 5
    finally:
        with Database() as db, db.connection() as conn, conn.cursor() as cur:
            cur.execute("DELETE FROM assets WHERE asset_id = %s", (asset_id,))
            conn.commit()
        for future in admin.delete_topics([raw_topic, dlq_topic, alerts_topic]).values():
            future.result(timeout=10.0)
