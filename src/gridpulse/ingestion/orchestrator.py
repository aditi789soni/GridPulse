"""Closed-loop Autonomous Battery Energy Storage (BESS) Frequency Orchestrator."""

import time
from collections.abc import Sequence
from dataclasses import dataclass

from gridpulse.common.schemas import (
    AssetMetadata,
    AssetType,
    DispatchAction,
    DispatchCommand,
    TelemetryEvent,
)


@dataclass(frozen=True)
class OrchestratorConfig:
    """Control loop parameters for autonomous 50 Hz primary frequency regulation."""

    under_freq_threshold_hz: float = 49.5
    over_freq_threshold_hz: float = 50.5
    min_discharge_soc_pct: float = 30.0
    max_charge_soc_pct: float = 85.0
    max_healthy_temp_c: float = 85.0
    min_healthy_voltage_kv: float = 30.0
    max_assets_per_dispatch: int = 6
    dispatch_duration_seconds: int = 12
    cooldown_seconds: float = 10.0
    min_batch_samples: int = 20


@dataclass
class _BatteryHealthSnapshot:
    """Latest observed health and state-of-charge of a BESS asset."""

    asset_id: str
    soc_pct: float
    rated_capacity_mw: float
    is_healthy: bool


class BatteryOrchestrator:
    """Evaluates live fleet frequency and dispatches healthy BESS reserves via Kafka."""

    def __init__(
        self,
        fleet: Sequence[AssetMetadata] | None = None,
        config: OrchestratorConfig | None = None,
    ) -> None:
        self.config = config or OrchestratorConfig()
        self._rated_capacity: dict[str, float] = {
            asset.asset_id: asset.rated_capacity_mw
            for asset in (fleet or [])
            if asset.asset_type == AssetType.BATTERY_STORAGE
        }
        self._bess_states: dict[str, _BatteryHealthSnapshot] = {}
        self._last_dispatch_mono: float = -1e9

    def observe_events(self, events: Sequence[TelemetryEvent]) -> None:
        """Update internal BESS health & SoC cache from newly validated telemetry."""
        cfg = self.config
        for evt in events:
            if evt.asset_type != AssetType.BATTERY_STORAGE or evt.state_of_charge_pct is None:
                continue
            healthy = (
                evt.temperature_c <= cfg.max_healthy_temp_c
                and evt.voltage_kv >= cfg.min_healthy_voltage_kv
            )
            self._bess_states[evt.asset_id] = _BatteryHealthSnapshot(
                asset_id=evt.asset_id,
                soc_pct=evt.state_of_charge_pct,
                rated_capacity_mw=self._rated_capacity.get(evt.asset_id, 6.0),
                is_healthy=healthy,
            )

    def evaluate_batch(
        self,
        events: Sequence[TelemetryEvent],
        now_monotonic: float | None = None,
    ) -> list[DispatchCommand]:
        """Inspect batch grid frequency and emit BESS dispatch commands if outside 49.5–50.5 Hz."""
        if not events:
            return []

        self.observe_events(events)

        cfg = self.config
        if len(events) < cfg.min_batch_samples:
            return []

        avg_freq = sum(e.grid_frequency_hz for e in events) / len(events)
        now = now_monotonic if now_monotonic is not None else time.monotonic()

        if (now - self._last_dispatch_mono) < cfg.cooldown_seconds:
            return []

        if avg_freq < cfg.under_freq_threshold_hz:
            candidates = [
                snap
                for snap in self._bess_states.values()
                if snap.is_healthy and snap.soc_pct > cfg.min_discharge_soc_pct
            ]
            # Prioritize batteries with the highest reserve charge first
            candidates.sort(key=lambda s: s.soc_pct, reverse=True)
            selected = candidates[: cfg.max_assets_per_dispatch]
            if not selected:
                return []

            self._last_dispatch_mono = now
            return [
                DispatchCommand(
                    asset_id=snap.asset_id,
                    action=DispatchAction.DISCHARGE,
                    target_power_mw=round(snap.rated_capacity_mw * 0.90, 2),
                    trigger_frequency_hz=round(avg_freq, 4),
                    duration_seconds=cfg.dispatch_duration_seconds,
                    reason=(
                        f"Autonomous under-frequency stabilization: avg grid {avg_freq:.3f} Hz "
                        f"< {cfg.under_freq_threshold_hz:.1f} Hz (BESS SoC {snap.soc_pct:.1f}%)"
                    ),
                )
                for snap in selected
            ]

        if avg_freq > cfg.over_freq_threshold_hz:
            candidates = [
                snap
                for snap in self._bess_states.values()
                if snap.is_healthy and snap.soc_pct < cfg.max_charge_soc_pct
            ]
            # Prioritize batteries with the most available charging headroom first
            candidates.sort(key=lambda s: s.soc_pct)
            selected = candidates[: cfg.max_assets_per_dispatch]
            if not selected:
                return []

            self._last_dispatch_mono = now
            return [
                DispatchCommand(
                    asset_id=snap.asset_id,
                    action=DispatchAction.CHARGE,
                    target_power_mw=-round(snap.rated_capacity_mw * 0.85, 2),
                    trigger_frequency_hz=round(avg_freq, 4),
                    duration_seconds=cfg.dispatch_duration_seconds,
                    reason=(
                        f"Autonomous over-frequency absorption: avg grid {avg_freq:.3f} Hz "
                        f"> {cfg.over_freq_threshold_hz:.1f} Hz (BESS SoC {snap.soc_pct:.1f}%)"
                    ),
                )
                for snap in selected
            ]

        return []
