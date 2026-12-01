"""Real Apache Kafka telemetry producer for the 100-asset renewable simulator."""

import json
import logging
import signal
import threading
import time
import uuid
from dataclasses import dataclass
from typing import Any

from confluent_kafka import Consumer, KafkaError, KafkaException, Message, Producer
from pydantic import ValidationError

from gridpulse.common.config import Settings, get_settings
from gridpulse.common.schemas import DispatchCommand, GridDisturbanceCommand
from gridpulse.simulator.fleet import build_fleet
from gridpulse.simulator.generator import GeneratedMessage, TelemetryGenerator

logger = logging.getLogger("gridpulse.simulator.producer")


@dataclass(frozen=True)
class SimulatorStats:
    """Measured runtime statistics from a simulator execution."""

    asset_count: int
    ticks_completed: int
    messages_attempted: int
    messages_delivered: int
    delivery_errors: int
    anomalies_injected: int
    malformed_injected: int
    elapsed_seconds: float
    actual_throughput_msg_per_sec: float
    commands_executed: int = 0


class TelemetrySimulator:
    """Publishes 1 Hz renewable energy telemetry for N assets directly to Kafka."""

    def __init__(
        self,
        bootstrap_servers: str | None = None,
        topic: str | None = None,
        commands_topic: str | None = None,
        asset_count: int | None = None,
        interval_seconds: float | None = None,
        nominal_frequency_hz: float | None = None,
        anomaly_rate: float | None = None,
        malformed_rate: float | None = None,
        grid_event_probability: float | None = None,
        enable_command_listener: bool = True,
        command_offset_reset: str = "latest",
        seed: int | None = None,
    ) -> None:
        settings: Settings = get_settings()
        self.bootstrap_servers = bootstrap_servers or settings.kafka_bootstrap_servers
        self.topic = topic or settings.kafka_telemetry_topic
        self.commands_topic = commands_topic or settings.kafka_commands_topic
        self.enable_command_listener = enable_command_listener
        self.command_offset_reset = command_offset_reset
        self.asset_count = (
            asset_count if asset_count is not None else settings.simulator_asset_count
        )
        self.interval_seconds = (
            interval_seconds
            if interval_seconds is not None
            else settings.simulator_interval_seconds
        )
        self.nominal_frequency_hz = (
            nominal_frequency_hz
            if nominal_frequency_hz is not None
            else settings.grid_nominal_frequency_hz
        )
        self.anomaly_rate = (
            anomaly_rate if anomaly_rate is not None else settings.simulator_anomaly_rate
        )
        self.malformed_rate = (
            malformed_rate
            if malformed_rate is not None
            else settings.simulator_malformed_rate
        )
        self.grid_event_probability = (
            grid_event_probability
            if grid_event_probability is not None
            else settings.simulator_grid_event_probability
        )

        self.fleet = build_fleet(self.asset_count)
        self.generator = TelemetryGenerator(
            fleet=self.fleet,
            nominal_frequency_hz=self.nominal_frequency_hz,
            anomaly_rate=self.anomaly_rate,
            malformed_rate=self.malformed_rate,
            grid_event_probability=self.grid_event_probability,
            seed=seed,
        )

        self._producer = Producer(
            {
                "bootstrap.servers": self.bootstrap_servers,
                "client.id": "gridpulse-telemetry-simulator",
                "acks": "all",
                "enable.idempotence": True,
                "linger.ms": 20,
                "compression.type": "lz4",
                "retries": 5,
            }
        )

        self._stop_event = threading.Event()
        self._delivered_count = 0
        self._delivery_error_count = 0
        self._commands_executed = 0
        self._cmd_thread: threading.Thread | None = None

    def _command_listener_loop(self) -> None:
        """Background Kafka consumer listening on grid.commands and applying BESS dispatches."""
        consumer = Consumer(
            {
                "bootstrap.servers": self.bootstrap_servers,
                "group.id": f"gridpulse-sim-cmd-{uuid.uuid4().hex[:8]}",
                "auto.offset.reset": self.command_offset_reset,
                "enable.auto.commit": True,
            }
        )
        try:
            consumer.subscribe([self.commands_topic])
            logger.info(
                "Simulator subscribed to Kafka orchestration commands",
                extra={"commands_topic": self.commands_topic},
            )
            while not self._stop_event.is_set():
                msg = consumer.poll(timeout=0.2)
                if msg is None or msg.error():
                    continue
                raw = msg.value()
                if not raw:
                    continue
                try:
                    data = json.loads(raw.decode("utf-8"))
                    cmd_type = data.get("command_type", "bess_dispatch")
                    if cmd_type == "grid_disturbance":
                        dist = GridDisturbanceCommand.model_validate(data)
                        new_offset = self.generator.trigger_grid_disturbance(dist.delta_hz)
                        self._commands_executed += 1
                        logger.warning(
                            "Applied grid frequency disturbance command",
                            extra={
                                "command_id": str(dist.command_id),
                                "delta_hz": dist.delta_hz,
                                "grid_offset_hz": new_offset,
                                "reason": dist.reason,
                            },
                        )
                    else:
                        cmd = DispatchCommand.model_validate(data)
                        if self.generator.apply_dispatch_command(cmd):
                            self._commands_executed += 1
                            logger.info(
                                "Executed BESS dispatch command from Kafka",
                                extra={
                                    "command_id": str(cmd.command_id),
                                    "asset_id": cmd.asset_id,
                                    "action": cmd.action.value,
                                    "target_power_mw": cmd.target_power_mw,
                                    "duration_seconds": cmd.duration_seconds,
                                },
                            )
                except (UnicodeDecodeError, json.JSONDecodeError, ValidationError) as exc:
                    logger.warning(
                        "Ignored invalid orchestration command message",
                        extra={"error": str(exc)},
                    )
        except Exception:
            logger.exception("Simulator command listener encountered an error")
        finally:
            consumer.close()

    def request_stop(self) -> None:
        """Signal the simulator loop to stop cleanly after the current tick."""
        self._stop_event.set()

    def _on_delivery(self, err: KafkaError | None, msg: Message) -> None:
        if err is not None:
            self._delivery_error_count += 1
            logger.error(
                "Kafka message delivery failed",
                extra={
                    "topic": msg.topic() if msg else self.topic,
                    "error": str(err),
                },
            )
            return
        self._delivered_count += 1

    def _produce_with_backpressure(self, item: GeneratedMessage) -> None:
        """Enqueue a message to Kafka, polling on local queue saturation."""
        key_bytes = item.asset_id.encode("utf-8")
        while not self._stop_event.is_set():
            try:
                self._producer.produce(
                    topic=self.topic,
                    key=key_bytes,
                    value=item.payload_bytes,
                    on_delivery=self._on_delivery,
                )
                return
            except BufferError:
                logger.warning(
                    "Kafka producer queue full; polling to drain buffer",
                    extra={"asset_id": item.asset_id},
                )
                self._producer.poll(0.1)

    def _install_signal_handlers(self) -> dict[int, Any]:
        """Register SIGINT/SIGTERM handlers if running on the main thread."""
        if threading.current_thread() is not threading.main_thread():
            return {}

        previous: dict[int, Any] = {}

        def _handle_signal(signum: int, _frame: Any) -> None:
            logger.info(
                "Shutdown signal received; finishing current tick and flushing Kafka",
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

    def run(
        self,
        max_ticks: int | None = None,
        duration_seconds: float | None = None,
    ) -> SimulatorStats:
        """Run the drift-free telemetry publishing loop until stopped or limit reached."""
        if max_ticks is not None and max_ticks < 1:
            raise ValueError("max_ticks must be >= 1")
        if duration_seconds is not None and duration_seconds <= 0:
            raise ValueError("duration_seconds must be > 0")

        self._stop_event.clear()
        self._delivered_count = 0
        self._delivery_error_count = 0
        self._commands_executed = 0

        if self.enable_command_listener:
            self._cmd_thread = threading.Thread(
                target=self._command_listener_loop,
                name="gridpulse-sim-cmd-listener",
                daemon=True,
            )
            self._cmd_thread.start()

        ticks_completed = 0
        messages_attempted = 0
        anomalies_injected = 0
        malformed_injected = 0

        previous_handlers = self._install_signal_handlers()
        start_monotonic = time.monotonic()
        end_deadline = (
            start_monotonic + duration_seconds if duration_seconds is not None else None
        )
        next_tick_at = start_monotonic

        logger.info(
            "Starting GridPulse telemetry simulator",
            extra={
                "bootstrap_servers": self.bootstrap_servers,
                "topic": self.topic,
                "asset_count": self.asset_count,
                "interval_seconds": self.interval_seconds,
                "nominal_frequency_hz": self.nominal_frequency_hz,
                "anomaly_rate": self.anomaly_rate,
                "malformed_rate": self.malformed_rate,
            },
        )

        try:
            while not self._stop_event.is_set():
                if max_ticks is not None and ticks_completed >= max_ticks:
                    break
                if end_deadline is not None and time.monotonic() >= end_deadline:
                    break

                batch = self.generator.generate_tick()
                tick_anomalies = 0
                tick_malformed = 0

                for item in batch:
                    self._produce_with_backpressure(item)
                    messages_attempted += 1
                    if not item.is_valid:
                        tick_malformed += 1
                    elif item.injected_anomaly is not None:
                        tick_anomalies += 1

                # Trigger delivery callbacks without blocking the tick
                self._producer.poll(0)

                ticks_completed += 1
                anomalies_injected += tick_anomalies
                malformed_injected += tick_malformed

                if ticks_completed == 1 or ticks_completed % 5 == 0:
                    elapsed_so_far = max(time.monotonic() - start_monotonic, 1e-6)
                    logger.info(
                        "Simulator tick progress",
                        extra={
                            "ticks_completed": ticks_completed,
                            "messages_attempted": messages_attempted,
                            "messages_delivered": self._delivered_count,
                            "delivery_errors": self._delivery_error_count,
                            "anomalies_injected": anomalies_injected,
                            "malformed_injected": malformed_injected,
                            "observed_msg_per_sec": round(
                                self._delivered_count / elapsed_so_far, 2
                            ),
                        },
                    )

                if max_ticks is not None and ticks_completed >= max_ticks:
                    break

                next_tick_at += self.interval_seconds
                now = time.monotonic()
                if end_deadline is not None and next_tick_at >= end_deadline:
                    # Wait only until the exact duration deadline so measured rate is accurate
                    remaining_duration = end_deadline - now
                    if remaining_duration > 0:
                        self._stop_event.wait(timeout=remaining_duration)
                    break

                sleep_for = next_tick_at - now
                if sleep_for > 0:
                    self._stop_event.wait(timeout=sleep_for)
                else:
                    # Resync schedule if system paused heavily
                    next_tick_at = time.monotonic()

        except KafkaException:
            logger.exception("Fatal Kafka error during simulator execution")
            raise
        finally:
            self._stop_event.set()
            if self._cmd_thread is not None:
                self._cmd_thread.join(timeout=5.0)
                self._cmd_thread = None
            unflushed = self._producer.flush(timeout=15.0)
            self._restore_signal_handlers(previous_handlers)
            if unflushed > 0:
                logger.warning(
                    "Kafka producer shutdown with unflushed messages",
                    extra={"unflushed_count": unflushed},
                )

        elapsed = max(time.monotonic() - start_monotonic, 1e-6)
        throughput = round(self._delivered_count / elapsed, 2)

        stats = SimulatorStats(
            asset_count=self.asset_count,
            ticks_completed=ticks_completed,
            messages_attempted=messages_attempted,
            messages_delivered=self._delivered_count,
            delivery_errors=self._delivery_error_count,
            anomalies_injected=anomalies_injected,
            malformed_injected=malformed_injected,
            elapsed_seconds=round(elapsed, 3),
            actual_throughput_msg_per_sec=throughput,
            commands_executed=self._commands_executed,
        )

        logger.info(
            "GridPulse telemetry simulator stopped cleanly",
            extra={
                "asset_count": stats.asset_count,
                "ticks_completed": stats.ticks_completed,
                "messages_attempted": stats.messages_attempted,
                "messages_delivered": stats.messages_delivered,
                "delivery_errors": stats.delivery_errors,
                "anomalies_injected": stats.anomalies_injected,
                "malformed_injected": stats.malformed_injected,
                "elapsed_seconds": stats.elapsed_seconds,
                "actual_throughput_msg_per_sec": stats.actual_throughput_msg_per_sec,
            },
        )
        return stats
