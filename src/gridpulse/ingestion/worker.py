"""Real-time Kafka telemetry ingestion worker with validation, DLQ, anomaly detection, and DB sink."""

import logging
import signal
import threading
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import psycopg
from confluent_kafka import Consumer, KafkaError, KafkaException, Message, Producer

from gridpulse.common.config import Settings, get_settings
from gridpulse.common.schemas import AlertEvent, DispatchCommand, DLQEvent
from gridpulse.ingestion.anomaly import AnomalyDetector, AnomalyThresholds
from gridpulse.ingestion.orchestrator import BatteryOrchestrator, OrchestratorConfig
from gridpulse.ingestion.validator import validate_raw_message
from gridpulse.simulator.fleet import build_fleet
from gridpulse.storage.database import Database
from gridpulse.storage.repositories import GridPulseRepository, TelemetryWriteRecord

logger = logging.getLogger("gridpulse.ingestion.worker")


@dataclass(frozen=True)
class IngestionStats:
    """Measured runtime metrics from an ingestion worker execution."""

    messages_consumed: int
    valid_messages: int
    telemetry_rows_inserted: int
    duplicate_messages_skipped: int
    dlq_messages_routed: int
    alerts_detected: int
    alerts_persisted: int
    batches_committed: int
    db_retries: int
    elapsed_seconds: float
    processing_throughput_msg_per_sec: float
    processing_latency_ms_avg: float
    processing_latency_ms_p50: float
    processing_latency_ms_p95: float
    processing_latency_ms_p99: float
    e2e_latency_ms_avg: float | None
    e2e_latency_ms_p50: float | None
    e2e_latency_ms_p95: float | None
    commands_dispatched: int = 0


def _percentile(sorted_values: list[float], pct: float) -> float:
    if not sorted_values:
        return 0.0
    index = round((pct / 100.0) * (len(sorted_values) - 1))
    index = max(0, min(len(sorted_values) - 1, index))
    return round(sorted_values[index], 2)


class IngestionWorker:
    """Consumes Kafka telemetry, validates, detects anomalies, routes DLQ/alerts, and saves to DB."""

    def __init__(
        self,
        bootstrap_servers: str | None = None,
        telemetry_topic: str | None = None,
        dlq_topic: str | None = None,
        alerts_topic: str | None = None,
        commands_topic: str | None = None,
        consumer_group: str | None = None,
        postgres_dsn: str | None = None,
        batch_size: int = 100,
        batch_flush_interval_seconds: float = 0.5,
        max_db_retries: int = 3,
        seed_fleet: bool = True,
        thresholds: AnomalyThresholds | None = None,
        orchestrator_config: OrchestratorConfig | None = None,
        enable_orchestration: bool = True,
    ) -> None:
        settings: Settings = get_settings()
        self.bootstrap_servers = bootstrap_servers or settings.kafka_bootstrap_servers
        self.telemetry_topic = telemetry_topic or settings.kafka_telemetry_topic
        self.dlq_topic = dlq_topic or settings.kafka_dlq_topic
        self.alerts_topic = alerts_topic or settings.kafka_alerts_topic
        self.commands_topic = commands_topic or settings.kafka_commands_topic
        self.consumer_group = consumer_group or settings.kafka_consumer_group
        self.postgres_dsn = postgres_dsn or settings.postgres_dsn
        self.batch_size = max(1, batch_size)
        self.batch_flush_interval_seconds = max(0.05, batch_flush_interval_seconds)
        self.max_db_retries = max(1, max_db_retries)
        self.seed_fleet = seed_fleet
        self.asset_count = settings.simulator_asset_count
        self.enable_orchestration = enable_orchestration

        self._detector = AnomalyDetector(thresholds=thresholds)
        self._orchestrator = BatteryOrchestrator(
            fleet=build_fleet(self.asset_count),
            config=orchestrator_config,
        )
        self._stop_event = threading.Event()

        self._consumer = Consumer(
            {
                "bootstrap.servers": self.bootstrap_servers,
                "group.id": self.consumer_group,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
                "session.timeout.ms": 30000,
            }
        )
        self._producer = Producer(
            {
                "bootstrap.servers": self.bootstrap_servers,
                "client.id": "gridpulse-ingestion-producer",
                "acks": "all",
                "enable.idempotence": True,
                "retries": 5,
            }
        )
        self._db = Database(dsn=self.postgres_dsn)
        self._repo = GridPulseRepository(self._db)
        self._known_asset_ids: set[str] = set()

        self._batch_delivery_errors: list[str] = []

    def request_stop(self) -> None:
        """Signal the worker to finish its current batch, commit offsets, and stop."""
        self._stop_event.set()

    def _on_delivery(self, err: KafkaError | None, msg: Message) -> None:
        if err is not None:
            topic = msg.topic() if msg else "unknown"
            self._batch_delivery_errors.append(f"{topic}: {err}")
            logger.error(
                "Downstream Kafka delivery failed",
                extra={"topic": topic, "error": str(err)},
            )

    def _produce_downstream(self, topic: str, key: str, payload: bytes) -> None:
        """Publish an alert or DLQ envelope to Kafka with backpressure handling."""
        while True:
            try:
                self._producer.produce(
                    topic=topic,
                    key=key.encode("utf-8"),
                    value=payload,
                    on_delivery=self._on_delivery,
                )
                return
            except BufferError:
                self._producer.poll(0.1)

    def _install_signal_handlers(self) -> dict[int, Any]:
        if threading.current_thread() is not threading.main_thread():
            return {}

        previous: dict[int, Any] = {}

        def _handle_signal(signum: int, _frame: Any) -> None:
            logger.info(
                "Shutdown signal received; flushing pending batch and committing offsets",
                extra={"signal": signum},
            )
            self.request_stop()

        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                previous[sig] = signal.getsignal(sig)
                signal.signal(sig, _handle_signal)
            except (ValueError, OSError):
                continue
        return previous

    def _restore_signal_handlers(self, previous: dict[int, Any]) -> None:
        for sig, handler in previous.items():
            try:
                signal.signal(sig, handler)
            except (ValueError, OSError):
                continue

    def _flush_batch(
        self,
        telemetry_records: list[TelemetryWriteRecord],
        alerts: list[AlertEvent],
        dlq_events: list[DLQEvent],
        poll_timestamps: list[float],
        processing_latencies_ms: list[float],
        e2e_latencies_ms: list[float],
    ) -> tuple[int, int, int, int, int]:
        """Evaluate orchestration, publish downstream Kafka events, commit DB, then commit offsets.

        Returns:
            (telemetry_inserted, duplicates_skipped, alerts_inserted, commands_dispatched, db_retries)
        """
        self._batch_delivery_errors.clear()

        dispatch_commands: list[DispatchCommand] = []
        if self.enable_orchestration and telemetry_records:
            dispatch_commands = self._orchestrator.evaluate_batch(
                [rec.event for rec in telemetry_records]
            )
            for cmd in dispatch_commands:
                logger.warning(
                    "Autonomous BESS dispatch command issued",
                    extra={
                        "command_id": str(cmd.command_id),
                        "asset_id": cmd.asset_id,
                        "action": cmd.action.value,
                        "target_power_mw": cmd.target_power_mw,
                        "trigger_frequency_hz": cmd.trigger_frequency_hz,
                        "duration_seconds": cmd.duration_seconds,
                    },
                )

        for dlq in dlq_events:
            dlq_key = dlq.raw_key or str(dlq.dlq_id)
            self._produce_downstream(
                topic=self.dlq_topic,
                key=dlq_key,
                payload=dlq.model_dump_json().encode("utf-8"),
            )

        for alert in alerts:
            self._produce_downstream(
                topic=self.alerts_topic,
                key=alert.asset_id,
                payload=alert.model_dump_json().encode("utf-8"),
            )

        for cmd in dispatch_commands:
            self._produce_downstream(
                topic=self.commands_topic,
                key=cmd.asset_id,
                payload=cmd.model_dump_json().encode("utf-8"),
            )

        if dlq_events or alerts or dispatch_commands:
            unflushed = self._producer.flush(timeout=15.0)
            if unflushed > 0 or self._batch_delivery_errors:
                raise KafkaException(
                    f"Failed to publish downstream Kafka events "
                    f"(unflushed={unflushed}, errors={self._batch_delivery_errors})"
                )

        db_retries_used = 0
        persist_result = None
        for attempt in range(1, self.max_db_retries + 1):
            try:
                persist_result = self._repo.persist_batch(
                    telemetry_records=telemetry_records,
                    alerts=alerts,
                    dlq_events=dlq_events,
                    known_asset_ids=self._known_asset_ids,
                    dispatch_commands=dispatch_commands,
                )
                break
            except psycopg.Error as exc:
                db_retries_used += 1
                logger.error(
                    "PostgreSQL batch write failed",
                    extra={
                        "attempt": attempt,
                        "max_retries": self.max_db_retries,
                        "error": str(exc),
                    },
                )
                if attempt == self.max_db_retries:
                    raise
                time.sleep(0.25 * (2 ** (attempt - 1)))

        assert persist_result is not None

        # Commit Kafka consumer offsets ONLY after downstream Kafka & PostgreSQL commit succeed
        self._consumer.commit(asynchronous=False)

        commit_mono = time.monotonic()
        commit_utc = datetime.now(tz=UTC)
        for polled_at in poll_timestamps:
            processing_latencies_ms.append((commit_mono - polled_at) * 1000.0)
        for rec in telemetry_records:
            e2e_ms = (commit_utc - rec.event.event_timestamp).total_seconds() * 1000.0
            e2e_latencies_ms.append(max(0.0, e2e_ms))

        return (
            persist_result.telemetry_inserted,
            persist_result.telemetry_duplicates_skipped,
            persist_result.alerts_inserted,
            persist_result.commands_inserted,
            db_retries_used,
        )

    def run(
        self,
        duration_seconds: float | None = None,
        max_messages: int | None = None,
        idle_timeout_seconds: float | None = None,
    ) -> IngestionStats:
        """Start consuming telemetry until stop requested or optional limit reached."""
        if self.seed_fleet:
            fleet = build_fleet(self.asset_count)
            self._repo.upsert_assets(fleet)
        self._known_asset_ids = self._repo.get_registered_asset_ids()

        self._stop_event.clear()
        previous_handlers = self._install_signal_handlers()

        messages_consumed = 0
        valid_messages = 0
        telemetry_inserted = 0
        duplicates_skipped = 0
        dlq_routed = 0
        alerts_detected = 0
        alerts_persisted = 0
        commands_dispatched = 0
        batches_committed = 0
        db_retries = 0

        pending_telemetry: list[TelemetryWriteRecord] = []
        pending_alerts: list[AlertEvent] = []
        pending_dlq: list[DLQEvent] = []
        pending_poll_times: list[float] = []
        pending_count = 0
        batch_started_at: float | None = None

        processing_latencies_ms: list[float] = []
        e2e_latencies_ms: list[float] = []

        start_mono = time.monotonic()
        last_message_at = start_mono
        end_deadline = start_mono + duration_seconds if duration_seconds is not None else None

        logger.info(
            "Starting GridPulse real-time ingestion worker",
            extra={
                "bootstrap_servers": self.bootstrap_servers,
                "telemetry_topic": self.telemetry_topic,
                "dlq_topic": self.dlq_topic,
                "alerts_topic": self.alerts_topic,
                "consumer_group": self.consumer_group,
                "batch_size": self.batch_size,
                "registered_assets": len(self._known_asset_ids),
            },
        )

        def _commit_if_pending() -> None:
            nonlocal telemetry_inserted, duplicates_skipped, alerts_persisted
            nonlocal commands_dispatched, batches_committed, db_retries, pending_count
            nonlocal batch_started_at
            if pending_count == 0:
                return
            t_ins, t_dup, a_ins, c_ins, retries = self._flush_batch(
                telemetry_records=pending_telemetry,
                alerts=pending_alerts,
                dlq_events=pending_dlq,
                poll_timestamps=pending_poll_times,
                processing_latencies_ms=processing_latencies_ms,
                e2e_latencies_ms=e2e_latencies_ms,
            )
            telemetry_inserted += t_ins
            duplicates_skipped += t_dup
            alerts_persisted += a_ins
            commands_dispatched += c_ins
            db_retries += retries
            batches_committed += 1

            pending_telemetry.clear()
            pending_alerts.clear()
            pending_dlq.clear()
            pending_poll_times.clear()
            pending_count = 0
            batch_started_at = None

            if batches_committed == 1 or batches_committed % 5 == 0:
                elapsed_now = max(time.monotonic() - start_mono, 1e-6)
                logger.info(
                    "Ingestion batch committed",
                    extra={
                        "batches_committed": batches_committed,
                        "messages_consumed": messages_consumed,
                        "telemetry_rows_inserted": telemetry_inserted,
                        "duplicates_skipped": duplicates_skipped,
                        "alerts_detected": alerts_detected,
                        "dlq_messages_routed": dlq_routed,
                        "observed_msg_per_sec": round(messages_consumed / elapsed_now, 2),
                    },
                )

        try:
            self._consumer.subscribe([self.telemetry_topic])

            while not self._stop_event.is_set():
                now = time.monotonic()
                if end_deadline is not None and now >= end_deadline:
                    break
                if max_messages is not None and messages_consumed >= max_messages:
                    break
                if (
                    idle_timeout_seconds is not None
                    and messages_consumed > 0
                    and (now - last_message_at) >= idle_timeout_seconds
                ):
                    break

                msg = self._consumer.poll(timeout=0.1)
                if msg is None:
                    if (
                        pending_count > 0
                        and batch_started_at is not None
                        and (time.monotonic() - batch_started_at)
                        >= self.batch_flush_interval_seconds
                    ):
                        _commit_if_pending()
                    continue

                if msg.error():
                    err = msg.error()
                    if err.code() == KafkaError._PARTITION_EOF:
                        continue
                    logger.error("Kafka consumer error", extra={"error": str(err)})
                    raise KafkaException(err)

                polled_at = time.monotonic()
                last_message_at = polled_at
                if batch_started_at is None:
                    batch_started_at = polled_at

                raw_key = msg.key().decode("utf-8", errors="replace") if msg.key() else None
                outcome = validate_raw_message(
                    raw_payload=msg.value(),
                    source_topic=msg.topic() or self.telemetry_topic,
                    kafka_partition=msg.partition(),
                    kafka_offset=msg.offset(),
                    raw_key=raw_key,
                )

                messages_consumed += 1
                pending_count += 1
                pending_poll_times.append(polled_at)

                if outcome.is_valid and outcome.event is not None:
                    valid_messages += 1
                    pending_telemetry.append(
                        TelemetryWriteRecord(
                            event=outcome.event,
                            kafka_partition=msg.partition(),
                            kafka_offset=msg.offset(),
                        )
                    )
                    detected = self._detector.evaluate(outcome.event)
                    if detected:
                        alerts_detected += len(detected)
                        pending_alerts.extend(detected)
                elif outcome.dlq_event is not None:
                    dlq_routed += 1
                    pending_dlq.append(outcome.dlq_event)
                    logger.warning(
                        "Routed malformed telemetry message to DLQ",
                        extra={
                            "dlq_id": str(outcome.dlq_event.dlq_id),
                            "partition": msg.partition(),
                            "offset": msg.offset(),
                            "error_type": outcome.dlq_event.error_type,
                            "error_message": outcome.dlq_event.error_message,
                        },
                    )

                should_flush = pending_count >= self.batch_size or (
                    batch_started_at is not None
                    and (time.monotonic() - batch_started_at) >= self.batch_flush_interval_seconds
                )
                if should_flush:
                    _commit_if_pending()

            # Flush any remaining buffered messages before closing
            _commit_if_pending()
        finally:
            self._restore_signal_handlers(previous_handlers)
            self._producer.flush(timeout=10.0)
            self._consumer.close()
            self._db.close()

        elapsed = max(time.monotonic() - start_mono, 1e-6)
        throughput = round(messages_consumed / elapsed, 2)
        sorted_proc = sorted(processing_latencies_ms)
        sorted_e2e = sorted(e2e_latencies_ms)

        stats = IngestionStats(
            messages_consumed=messages_consumed,
            valid_messages=valid_messages,
            telemetry_rows_inserted=telemetry_inserted,
            duplicate_messages_skipped=duplicates_skipped,
            dlq_messages_routed=dlq_routed,
            alerts_detected=alerts_detected,
            alerts_persisted=alerts_persisted,
            batches_committed=batches_committed,
            db_retries=db_retries,
            elapsed_seconds=round(elapsed, 3),
            processing_throughput_msg_per_sec=throughput,
            processing_latency_ms_avg=(
                round(sum(sorted_proc) / len(sorted_proc), 2) if sorted_proc else 0.0
            ),
            processing_latency_ms_p50=_percentile(sorted_proc, 50),
            processing_latency_ms_p95=_percentile(sorted_proc, 95),
            processing_latency_ms_p99=_percentile(sorted_proc, 99),
            e2e_latency_ms_avg=(
                round(sum(sorted_e2e) / len(sorted_e2e), 2) if sorted_e2e else None
            ),
            e2e_latency_ms_p50=_percentile(sorted_e2e, 50) if sorted_e2e else None,
            e2e_latency_ms_p95=_percentile(sorted_e2e, 95) if sorted_e2e else None,
            commands_dispatched=commands_dispatched,
        )

        logger.info(
            "GridPulse ingestion worker stopped cleanly",
            extra={
                "messages_consumed": stats.messages_consumed,
                "valid_messages": stats.valid_messages,
                "telemetry_rows_inserted": stats.telemetry_rows_inserted,
                "duplicate_messages_skipped": stats.duplicate_messages_skipped,
                "dlq_messages_routed": stats.dlq_messages_routed,
                "alerts_detected": stats.alerts_detected,
                "alerts_persisted": stats.alerts_persisted,
                "batches_committed": stats.batches_committed,
                "elapsed_seconds": stats.elapsed_seconds,
                "processing_throughput_msg_per_sec": stats.processing_throughput_msg_per_sec,
                "processing_latency_ms_avg": stats.processing_latency_ms_avg,
                "processing_latency_ms_p50": stats.processing_latency_ms_p50,
                "processing_latency_ms_p95": stats.processing_latency_ms_p95,
                "processing_latency_ms_p99": stats.processing_latency_ms_p99,
                "e2e_latency_ms_avg": stats.e2e_latency_ms_avg,
                "e2e_latency_ms_p50": stats.e2e_latency_ms_p50,
                "e2e_latency_ms_p95": stats.e2e_latency_ms_p95,
            },
        )
        return stats
