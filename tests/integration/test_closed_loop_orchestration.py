"""Live end-to-end integration test for Closed-Loop Autonomous BESS Orchestration."""

import threading
import time
import uuid

import pytest
from confluent_kafka.admin import AdminClient, NewTopic
from fastapi.testclient import TestClient

from gridpulse.api.app import create_app
from gridpulse.common.config import get_settings
from gridpulse.common.schemas import AssetMetadata, AssetStatus, AssetType
from gridpulse.ingestion.orchestrator import OrchestratorConfig
from gridpulse.ingestion.worker import IngestionWorker
from gridpulse.simulator.generator import TelemetryGenerator
from gridpulse.simulator.producer import TelemetrySimulator
from gridpulse.storage.database import Database
from gridpulse.storage.repositories import GridPulseRepository


def _build_isolated_fleet() -> list[AssetMetadata]:
    """Build 30 isolated assets (20 wind + 10 BESS) cleanly removed after test."""
    assets: list[AssetMetadata] = []
    for i in range(1, 21):
        assets.append(
            AssetMetadata(
                asset_id=f"OWI-{i:03d}",
                name=f"Orch Test Wind {i:03d}",
                asset_type=AssetType.WIND_TURBINE,
                region="in-west",
                rated_capacity_mw=5.0,
                latitude=23.0,
                longitude=72.5,
                status=AssetStatus.ONLINE,
            )
        )
    for i in range(1, 11):
        assets.append(
            AssetMetadata(
                asset_id=f"OBE-{i:03d}",
                name=f"Orch Test BESS {i:03d}",
                asset_type=AssetType.BATTERY_STORAGE,
                region="in-west",
                rated_capacity_mw=8.0,
                latitude=23.0,
                longitude=72.5,
                status=AssetStatus.ONLINE,
            )
        )
    return assets


@pytest.mark.integration
def test_closed_loop_autonomous_bess_orchestration_heals_under_frequency() -> None:
    """Prove end-to-end: Simulator sag -> Ingestion/Orchestrator -> grid.commands -> Simulator heals."""
    settings = get_settings()
    run_id = uuid.uuid4().hex[:8]
    raw_topic = f"grid.test.orch.raw.{run_id}"
    dlq_topic = f"grid.test.orch.dlq.{run_id}"
    alerts_topic = f"grid.test.orch.alerts.{run_id}"
    cmd_topic = f"grid.test.orch.cmd.{run_id}"

    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
    for future in admin.create_topics(
        [
            NewTopic(topic=raw_topic, num_partitions=3, replication_factor=1),
            NewTopic(topic=dlq_topic, num_partitions=1, replication_factor=1),
            NewTopic(topic=alerts_topic, num_partitions=1, replication_factor=1),
            NewTopic(topic=cmd_topic, num_partitions=1, replication_factor=1),
        ]
    ).values():
        future.result(timeout=10.0)

    fleet = _build_isolated_fleet()
    asset_ids = [a.asset_id for a in fleet]
    with Database() as db:
        GridPulseRepository(db).upsert_assets(fleet)

    worker = IngestionWorker(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        telemetry_topic=raw_topic,
        dlq_topic=dlq_topic,
        alerts_topic=alerts_topic,
        commands_topic=cmd_topic,
        consumer_group=f"gridpulse-orch-test-{run_id}",
        batch_size=30,
        batch_flush_interval_seconds=0.3,
        seed_fleet=False,
        orchestrator_config=OrchestratorConfig(
            under_freq_threshold_hz=49.5,
            min_discharge_soc_pct=30.0,
            max_assets_per_dispatch=5,
            dispatch_duration_seconds=10,
            cooldown_seconds=8.0,
            min_batch_samples=20,
        ),
    )

    simulator = TelemetrySimulator(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        topic=raw_topic,
        commands_topic=cmd_topic,
        asset_count=len(fleet),
        interval_seconds=0.5,
        nominal_frequency_hz=50.0,
        anomaly_rate=0.0,
        malformed_rate=0.0,
        grid_event_probability=0.0,
        enable_command_listener=True,
        command_offset_reset="earliest",
        seed=55,
    )
    simulator.fleet = fleet
    simulator.generator = TelemetryGenerator(
        fleet=fleet,
        nominal_frequency_hz=50.0,
        anomaly_rate=0.0,
        malformed_rate=0.0,
        grid_event_probability=0.0,
        seed=55,
    )

    worker_stats_box: dict[str, object] = {}

    def _run_worker() -> None:
        worker_stats_box["stats"] = worker.run(duration_seconds=12.0)

    try:
        worker_thread = threading.Thread(target=_run_worker, daemon=True)
        worker_thread.start()
        time.sleep(1.5)

        # Inject a real under-frequency grid sag (-0.75 Hz -> 49.25 Hz)
        simulator.generator.trigger_grid_disturbance(-0.75)
        initial_offset = simulator.generator.get_grid_frequency_offset()
        assert initial_offset <= -0.70

        sim_stats = simulator.run(duration_seconds=7.0)
        worker.request_stop()
        worker_thread.join(timeout=10.0)

        ing_stats = worker_stats_box["stats"]

        # 1. Orchestrator detected under-frequency and dispatched BESS commands over Kafka
        assert ing_stats.commands_dispatched >= 1
        # 2. Simulator actually consumed grid.commands from Kafka and executed them
        assert sim_stats.commands_executed >= 1
        # 3. Closed-loop BESS discharge actively healed grid frequency back toward 50.0 Hz!
        final_freq = 50.0 + simulator.generator.get_grid_frequency_offset()
        assert final_freq > 49.60, f"Expected grid frequency to recover above 49.6 Hz, got {final_freq}"

        # 4. Verify FastAPI /commands endpoint serves the real persisted dispatch commands
        with TestClient(create_app()) as client:
            resp = client.get("/commands", params={"action": "discharge", "limit": 20})
            assert resp.status_code == 200
            items = resp.json()["items"]
            matched = [item for item in items if item["asset_id"].startswith("OBE-")]
            assert len(matched) >= 1
            assert matched[0]["action"] == "discharge"
            assert matched[0]["target_power_mw"] > 0.0
            assert matched[0]["trigger_frequency_hz"] < 49.5
    finally:
        with Database() as db, db.connection() as conn, conn.cursor() as cur:
            cur.execute("DELETE FROM assets WHERE asset_id = ANY(%s)", (asset_ids,))
            conn.commit()
        for future in admin.delete_topics(
            [raw_topic, dlq_topic, alerts_topic, cmd_topic]
        ).values():
            future.result(timeout=10.0)
