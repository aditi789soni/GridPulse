"""Phase 3 live Kafka integration tests for the 100-asset telemetry simulator."""

import threading
import time
import uuid

import pytest
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from pydantic import ValidationError

from gridpulse.common.config import get_settings
from gridpulse.common.schemas import TelemetryEvent
from gridpulse.simulator.producer import TelemetrySimulator


def _create_temp_topic(bootstrap_servers: str, partitions: int = 6) -> tuple[AdminClient, str]:
    topic = f"grid.test.sim.{uuid.uuid4().hex[:8]}"
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    futures = admin.create_topics(
        [NewTopic(topic=topic, num_partitions=partitions, replication_factor=1)]
    )
    futures[topic].result(timeout=10.0)
    return admin, topic


def _consume_exact_messages(
    bootstrap_servers: str, topic: str, partitions: int, expected_count: int
) -> list[tuple[int, str, bytes]]:
    """Read messages across all partitions from offset 0 until expected_count or timeout."""
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": f"gridpulse-sim-test-{uuid.uuid4().hex[:8]}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    collected: list[tuple[int, str, bytes]] = []
    try:
        consumer.assign([TopicPartition(topic, p, 0) for p in range(partitions)])
        deadline = time.monotonic() + 15.0
        while len(collected) < expected_count and time.monotonic() < deadline:
            msg = consumer.poll(timeout=0.5)
            if msg is None or msg.error():
                continue
            key = msg.key().decode("utf-8") if msg.key() else ""
            collected.append((msg.partition(), key, msg.value() or b""))
    finally:
        consumer.close()
    return collected


@pytest.mark.integration
def test_100_asset_simulator_publishes_real_kafka_stream_with_partition_affinity() -> None:
    """Run the 100-asset simulator for 3 seconds against real Kafka and verify all 300 messages."""
    settings = get_settings()
    admin, topic = _create_temp_topic(settings.kafka_bootstrap_servers, partitions=6)

    try:
        simulator = TelemetrySimulator(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            topic=topic,
            asset_count=100,
            interval_seconds=1.0,
            nominal_frequency_hz=50.0,
            anomaly_rate=0.05,
            malformed_rate=0.02,
            seed=123,
        )
        stats = simulator.run(duration_seconds=3.0)

        assert stats.asset_count == 100
        assert stats.ticks_completed == 3
        assert stats.messages_attempted == 300
        assert stats.messages_delivered == 300
        assert stats.delivery_errors == 0
        assert 2.8 <= stats.elapsed_seconds <= 4.5
        assert stats.actual_throughput_msg_per_sec > 65.0

        records = _consume_exact_messages(
            settings.kafka_bootstrap_servers,
            topic=topic,
            partitions=6,
            expected_count=300,
        )
        assert len(records) == 300

        asset_partitions: dict[str, set[int]] = {}
        valid_events: list[TelemetryEvent] = []
        invalid_count = 0

        for partition, key, raw_bytes in records:
            asset_partitions.setdefault(key, set()).add(partition)
            try:
                valid_events.append(TelemetryEvent.model_validate_json(raw_bytes))
            except ValidationError:
                invalid_count += 1

        # All 100 unique assets published and each asset pinned to exactly 1 partition
        assert len(asset_partitions) == 100
        assert all(len(parts) == 1 for parts in asset_partitions.values())
        # Spread across multiple partitions
        used_partitions = {next(iter(parts)) for parts in asset_partitions.values()}
        assert len(used_partitions) >= 4

        assert invalid_count == stats.malformed_injected
        assert len(valid_events) == 300 - stats.malformed_injected
        avg_freq = sum(e.grid_frequency_hz for e in valid_events) / len(valid_events)
        assert 49.5 <= avg_freq <= 50.5
    finally:
        admin.delete_topics([topic])[topic].result(timeout=10.0)


@pytest.mark.integration
def test_simulator_graceful_shutdown_flushes_all_messages() -> None:
    """Verify request_stop() stops the simulator promptly and flushes without errors."""
    settings = get_settings()
    admin, topic = _create_temp_topic(settings.kafka_bootstrap_servers, partitions=3)

    try:
        simulator = TelemetrySimulator(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            topic=topic,
            asset_count=100,
            interval_seconds=1.0,
            nominal_frequency_hz=50.0,
            anomaly_rate=0.0,
            malformed_rate=0.0,
            seed=456,
        )

        timer = threading.Timer(1.4, simulator.request_stop)
        timer.start()
        try:
            stats = simulator.run()
        finally:
            timer.cancel()

        assert stats.ticks_completed in (2, 3)
        assert stats.messages_delivered == stats.messages_attempted
        assert stats.delivery_errors == 0
        assert stats.elapsed_seconds < 3.0
    finally:
        admin.delete_topics([topic])[topic].result(timeout=10.0)
