"""Real performance benchmark harness for GridPulse.

Measures actual observed performance against live Kafka (KRaft), PostgreSQL,
and FastAPI/Dashboard containers without synthetic or fabricated numbers:
  1. Kafka publishing throughput (steady 100-asset 1 Hz + unthrottled burst)
  2. Ingestion engine throughput (validation + DLQ + anomaly detection + Postgres commit)
  3. Live end-to-end streaming latency (asset emission -> Kafka -> ingestion -> Postgres)
  4. Containerized REST API & SSE response latency under live streaming load
"""

import argparse
import json
import logging
import os
import platform
import sys
import threading
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from gridpulse.common.config import REPO_ROOT, get_settings
from gridpulse.common.logging import configure_logging
from gridpulse.common.schemas import AssetMetadata, AssetStatus, AssetType
from gridpulse.ingestion.worker import IngestionWorker
from gridpulse.simulator.generator import TelemetryGenerator
from gridpulse.simulator.producer import TelemetrySimulator
from gridpulse.storage.database import Database
from gridpulse.storage.repositories import GridPulseRepository

logger = logging.getLogger("gridpulse.scripts.benchmark")


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = round((pct / 100.0) * (len(ordered) - 1))
    return round(ordered[max(0, min(len(ordered) - 1, idx))], 2)


def _create_bench_topics(bootstrap_servers: str, run_id: str) -> tuple[AdminClient, str, str, str]:
    raw_t = f"grid.bench.raw.{run_id}"
    dlq_t = f"grid.bench.dlq.{run_id}"
    alt_t = f"grid.bench.alerts.{run_id}"
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    futures = admin.create_topics(
        [
            NewTopic(topic=raw_t, num_partitions=6, replication_factor=1),
            NewTopic(topic=dlq_t, num_partitions=3, replication_factor=1),
            NewTopic(topic=alt_t, num_partitions=3, replication_factor=1),
        ]
    )
    for future in futures.values():
        future.result(timeout=10.0)
    return admin, raw_t, dlq_t, alt_t


def _build_bench_fleet(count: int = 100) -> list[AssetMetadata]:
    """Create isolated benchmark assets (BWI/BSO/BBE prefixes) safely cleaned up after run."""
    assets: list[AssetMetadata] = []
    for i in range(1, count + 1):
        if i <= 40:
            aid, atype, cap = f"BWI-{i:03d}", AssetType.WIND_TURBINE, 5.0
        elif i <= 80:
            aid, atype, cap = f"BSO-{i - 40:03d}", AssetType.SOLAR_INVERTER, 4.0
        else:
            aid, atype, cap = f"BBE-{i - 80:03d}", AssetType.BATTERY_STORAGE, 8.0
        assets.append(
            AssetMetadata(
                asset_id=aid,
                name=f"Benchmark Asset {aid}",
                asset_type=atype,
                region="in-west",
                rated_capacity_mw=cap,
                latitude=23.0,
                longitude=72.5,
                status=AssetStatus.ONLINE,
            )
        )
    return assets


def benchmark_kafka_and_ingestion(
    bootstrap_servers: str, burst_messages: int = 1000
) -> dict[str, Any]:
    """Measure real Kafka burst + steady publish, ingestion catch-up, and live E2E latency."""
    run_id = uuid.uuid4().hex[:8]
    admin, raw_topic, dlq_topic, alerts_topic = _create_bench_topics(bootstrap_servers, run_id)
    bench_fleet = _build_bench_fleet(100)
    bench_asset_ids = [a.asset_id for a in bench_fleet]

    with Database() as db:
        GridPulseRepository(db).upsert_assets(bench_fleet)

    try:
        # 1a. Unthrottled Kafka producer burst throughput (1,000 real Pydantic-validated messages)
        gen = TelemetryGenerator(
            fleet=bench_fleet,
            nominal_frequency_hz=50.0,
            anomaly_rate=0.03,
            malformed_rate=0.01,
            seed=2026,
        )
        ticks_needed = max(1, burst_messages // len(bench_fleet))
        pregenerated = [msg for _ in range(ticks_needed) for msg in gen.generate_tick()]

        producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "client.id": f"gridpulse-bench-{run_id}",
                "acks": "all",
                "enable.idempotence": True,
                "linger.ms": 10,
                "compression.type": "lz4",
            }
        )
        delivered = 0
        errors = 0

        def _on_deliv(err: Any, _msg: Any) -> None:
            nonlocal delivered, errors
            if err is not None:
                errors += 1
            else:
                delivered += 1

        t0 = time.perf_counter()
        for item in pregenerated:
            while True:
                try:
                    producer.produce(
                        topic=raw_topic,
                        key=item.asset_id.encode("utf-8"),
                        value=item.payload_bytes,
                        on_delivery=_on_deliv,
                    )
                    break
                except BufferError:
                    producer.poll(0.05)
        unflushed = producer.flush(timeout=15.0)
        burst_elapsed = max(time.perf_counter() - t0, 1e-6)
        assert unflushed == 0 and errors == 0

        # 2. Measure real ingestion engine catch-up throughput on those exact Kafka messages
        catchup_worker = IngestionWorker(
            bootstrap_servers=bootstrap_servers,
            telemetry_topic=raw_topic,
            dlq_topic=dlq_topic,
            alerts_topic=alerts_topic,
            consumer_group=f"gridpulse-bench-catchup-{run_id}",
            batch_size=100,
            batch_flush_interval_seconds=0.3,
            seed_fleet=False,
        )
        catchup_stats = catchup_worker.run(
            max_messages=len(pregenerated), duration_seconds=30.0
        )

        # 3. Measure steady-state 100-asset 1 Hz publishing + live simultaneous E2E latency
        live_run_id = uuid.uuid4().hex[:8]
        live_admin, live_raw, live_dlq, live_alt = _create_bench_topics(
            bootstrap_servers, live_run_id
        )
        try:
            live_worker = IngestionWorker(
                bootstrap_servers=bootstrap_servers,
                telemetry_topic=live_raw,
                dlq_topic=live_dlq,
                alerts_topic=live_alt,
                consumer_group=f"gridpulse-bench-live-{live_run_id}",
                batch_size=100,
                batch_flush_interval_seconds=0.25,
                seed_fleet=False,
            )
            live_stats_holder: dict[str, Any] = {}

            def _run_worker() -> None:
                live_stats_holder["stats"] = live_worker.run(
                    max_messages=500, duration_seconds=18.0
                )

            worker_thread = threading.Thread(target=_run_worker, daemon=True)
            worker_thread.start()
            # Give Kafka consumer group a moment to complete initial partition assignment
            time.sleep(1.5)

            steady_sim = TelemetrySimulator(
                bootstrap_servers=bootstrap_servers,
                topic=live_raw,
                asset_count=100,
                interval_seconds=1.0,
                nominal_frequency_hz=50.0,
                anomaly_rate=0.03,
                malformed_rate=0.01,
                seed=77,
            )
            steady_sim.fleet = bench_fleet
            steady_sim.generator = TelemetryGenerator(
                fleet=bench_fleet,
                nominal_frequency_hz=50.0,
                anomaly_rate=0.03,
                malformed_rate=0.01,
                seed=77,
            )
            steady_stats = steady_sim.run(duration_seconds=5.0)
            worker_thread.join(timeout=15.0)
            live_ing_stats = live_stats_holder["stats"]
        finally:
            with Database() as db, db.connection() as conn, conn.cursor() as cur:
                cur.execute("DELETE FROM dlq_events WHERE source_topic = %s", (live_raw,))
                conn.commit()
            for f in live_admin.delete_topics([live_raw, live_dlq, live_alt]).values():
                f.result(timeout=10.0)

        return {
            "kafka_burst_publish": {
                "messages_delivered": delivered,
                "elapsed_seconds": round(burst_elapsed, 4),
                "throughput_msg_per_sec": round(delivered / burst_elapsed, 2),
            },
            "kafka_steady_100_asset_publish": {
                "asset_count": steady_stats.asset_count,
                "messages_delivered": steady_stats.messages_delivered,
                "delivery_errors": steady_stats.delivery_errors,
                "elapsed_seconds": steady_stats.elapsed_seconds,
                "throughput_msg_per_sec": steady_stats.actual_throughput_msg_per_sec,
            },
            "ingestion_catchup": {
                "messages_consumed": catchup_stats.messages_consumed,
                "telemetry_rows_inserted": catchup_stats.telemetry_rows_inserted,
                "alerts_persisted": catchup_stats.alerts_persisted,
                "dlq_routed": catchup_stats.dlq_messages_routed,
                "elapsed_seconds": catchup_stats.elapsed_seconds,
                "throughput_msg_per_sec": catchup_stats.processing_throughput_msg_per_sec,
                "worker_latency_ms_avg": catchup_stats.processing_latency_ms_avg,
                "worker_latency_ms_p50": catchup_stats.processing_latency_ms_p50,
                "worker_latency_ms_p95": catchup_stats.processing_latency_ms_p95,
                "worker_latency_ms_p99": catchup_stats.processing_latency_ms_p99,
            },
            "live_end_to_end_streaming": {
                "messages_consumed": live_ing_stats.messages_consumed,
                "telemetry_rows_inserted": live_ing_stats.telemetry_rows_inserted,
                "alerts_persisted": live_ing_stats.alerts_persisted,
                "dlq_routed": live_ing_stats.dlq_messages_routed,
                "worker_latency_ms_avg": live_ing_stats.processing_latency_ms_avg,
                "worker_latency_ms_p50": live_ing_stats.processing_latency_ms_p50,
                "worker_latency_ms_p95": live_ing_stats.processing_latency_ms_p95,
                "e2e_latency_ms_avg": live_ing_stats.e2e_latency_ms_avg,
                "e2e_latency_ms_p50": live_ing_stats.e2e_latency_ms_p50,
                "e2e_latency_ms_p95": live_ing_stats.e2e_latency_ms_p95,
            },
        }
    finally:
        with Database() as db, db.connection() as conn, conn.cursor() as cur:
            cur.execute("DELETE FROM dlq_events WHERE source_topic = %s", (raw_topic,))
            cur.execute("DELETE FROM assets WHERE asset_id = ANY(%s)", (bench_asset_ids,))
            conn.commit()
        for future in admin.delete_topics([raw_topic, dlq_topic, alerts_topic]).values():
            future.result(timeout=10.0)


def benchmark_api(base_url: str, iterations: int = 20) -> dict[str, Any]:
    """Measure real HTTP response times against the running FastAPI/Dashboard service."""
    endpoints = [
        ("GET / (Dashboard HTML)", "/", {}),
        ("GET /health", "/health", {}),
        ("GET /metrics", "/metrics", {}),
        ("GET /assets?limit=50", "/assets", {"limit": 50, "offset": 0}),
        ("GET /assets/WIND-001", "/assets/WIND-001", {}),
        ("GET /assets/WIND-001/telemetry?limit=50", "/assets/WIND-001/telemetry", {"limit": 50}),
        ("GET /alerts/active?limit=50", "/alerts/active", {"limit": 50}),
        ("GET /dlq?limit=20", "/dlq", {"limit": 20}),
    ]

    results: dict[str, dict[str, Any]] = {}
    with httpx.Client(base_url=base_url, timeout=10.0) as client:
        for label, path, params in endpoints:
            samples: list[float] = []
            for _ in range(iterations):
                t0 = time.perf_counter()
                resp = client.get(path, params=params)
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                assert resp.status_code == 200, f"{label} returned {resp.status_code}"
                samples.append(elapsed_ms)

            results[label] = {
                "iterations": iterations,
                "min_ms": round(min(samples), 2),
                "avg_ms": round(sum(samples) / len(samples), 2),
                "p50_ms": _percentile(samples, 50),
                "p95_ms": _percentile(samples, 95),
                "max_ms": round(max(samples), 2),
            }

        # Verify live SSE stream on the containerized server
        sse_events: dict[str, int] = {}
        t_sse = time.perf_counter()
        with client.stream(
            "GET",
            "/stream/live",
            params={"poll_interval_ms": 300, "max_events": 15},
            timeout=15.0,
        ) as stream:
            assert stream.status_code == 200
            current_event = ""
            for line in stream.iter_lines():
                if line.startswith("event: "):
                    current_event = line.removeprefix("event: ").strip()
                elif line.startswith("data: "):
                    json.loads(line.removeprefix("data: "))
                    sse_events[current_event] = sse_events.get(current_event, 0) + 1
        sse_ms = round((time.perf_counter() - t_sse) * 1000.0, 2)

    return {
        "base_url": base_url,
        "endpoints": results,
        "sse_live_stream": {
            "events_received": sse_events,
            "total_events": sum(sse_events.values()),
            "duration_ms": sse_ms,
        },
    }


def main() -> int:
    settings = get_settings()
    parser = argparse.ArgumentParser(description="Run real GridPulse performance benchmarks.")
    parser.add_argument("--api-url", default="http://127.0.0.1:8000")
    parser.add_argument("--api-iterations", type=int, default=20)
    parser.add_argument("--burst-messages", type=int, default=1000)
    parser.add_argument(
        "--output",
        default=str(REPO_ROOT / "logs" / "benchmark_report.json"),
        help="Path to write JSON benchmark report",
    )
    args = parser.parse_args()

    configure_logging("INFO")

    streaming_metrics = benchmark_kafka_and_ingestion(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        burst_messages=args.burst_messages,
    )
    api_metrics = benchmark_api(base_url=args.api_url, iterations=args.api_iterations)

    report = {
        "measured_at_utc": datetime.now(tz=UTC).isoformat(),
        "environment": {
            "python_version": platform.python_version(),
            "platform": platform.platform(),
            "cpu_count": os.cpu_count(),
        },
        "streaming_and_ingestion": streaming_metrics,
        "api_and_dashboard": api_metrics,
    }

    output_path = Path(args.output)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(report, indent=2), encoding="utf-8")

    logger.info("GridPulse real performance benchmark complete", extra=report)
    return 0


if __name__ == "__main__":
    sys.exit(main())
