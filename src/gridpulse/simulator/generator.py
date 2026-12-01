"""Stateful physics-inspired 50 Hz telemetry and anomaly generator."""

import json
import random
import threading
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import uuid4

from gridpulse.common.schemas import (
    AssetMetadata,
    AssetType,
    DispatchAction,
    DispatchCommand,
    TelemetryEvent,
)

NOMINAL_FEEDER_VOLTAGE_KV = 33.0


@dataclass(frozen=True)
class _ActiveDispatch:
    """Active BESS dispatch command currently being executed by the simulator."""

    command_id: str
    action: DispatchAction
    target_power_mw: float
    expires_at_mono: float


@dataclass
class _AssetOperatingState:
    """Mutable per-asset state for smooth second-to-second sensor continuity."""

    temperature_c: float
    wind_speed_mps: float | None = None
    irradiance_wm2: float | None = None
    state_of_charge_pct: float | None = None
    bess_mode: float = 1.0  # +1.0 discharging, -1.0 charging


@dataclass(frozen=True)
class GeneratedMessage:
    """Serialized Kafka message produced for a single asset tick."""

    asset_id: str
    payload_bytes: bytes
    is_valid: bool
    injected_anomaly: str | None = None


def _clamp(value: float, low: float, high: float) -> float:
    return max(low, min(high, value))


class TelemetryGenerator:
    """Generates validated 1 Hz telemetry events for a renewable asset fleet."""

    def __init__(
        self,
        fleet: list[AssetMetadata],
        nominal_frequency_hz: float = 50.0,
        anomaly_rate: float = 0.03,
        malformed_rate: float = 0.01,
        grid_event_probability: float = 0.0,
        seed: int | None = None,
    ) -> None:
        if not 0.0 <= anomaly_rate <= 1.0:
            raise ValueError("anomaly_rate must be between 0.0 and 1.0")
        if not 0.0 <= malformed_rate <= 1.0:
            raise ValueError("malformed_rate must be between 0.0 and 1.0")
        if not 0.0 <= grid_event_probability <= 1.0:
            raise ValueError("grid_event_probability must be between 0.0 and 1.0")

        self.fleet = fleet
        self.nominal_frequency_hz = nominal_frequency_hz
        self.anomaly_rate = anomaly_rate
        self.malformed_rate = malformed_rate
        self.grid_event_probability = grid_event_probability
        self._rng = random.Random(seed)
        self._lock = threading.Lock()
        self._grid_freq_offset_hz: float = 0.0
        self._active_dispatches: dict[str, _ActiveDispatch] = {}
        self._states: dict[str, _AssetOperatingState] = {
            asset.asset_id: self._init_state(asset) for asset in fleet
        }

    def apply_dispatch_command(
        self, command: DispatchCommand, now_mono: float | None = None
    ) -> bool:
        """Apply an incoming BESS dispatch command to the matching simulated battery."""
        now = now_mono if now_mono is not None else time.monotonic()
        with self._lock:
            if command.asset_id not in self._states:
                return False
            self._active_dispatches[command.asset_id] = _ActiveDispatch(
                command_id=str(command.command_id),
                action=command.action,
                target_power_mw=command.target_power_mw,
                expires_at_mono=now + command.duration_seconds,
            )
            return True

    def trigger_grid_disturbance(self, delta_hz: float) -> float:
        """Shift the shared synchronous 50 Hz grid frequency offset for closed-loop testing."""
        with self._lock:
            self._grid_freq_offset_hz = _clamp(delta_hz, -1.25, 1.25)
            return self._grid_freq_offset_hz

    def get_grid_frequency_offset(self) -> float:
        """Return the current shared synchronous grid frequency offset in Hz."""
        with self._lock:
            return self._grid_freq_offset_hz

    def active_dispatch_count(self, now_mono: float | None = None) -> int:
        """Return the number of currently active BESS dispatch overrides."""
        now = now_mono if now_mono is not None else time.monotonic()
        with self._lock:
            return sum(1 for d in self._active_dispatches.values() if d.expires_at_mono > now)

    def _advance_grid_frequency(self, now_mono: float) -> tuple[float, dict[str, _ActiveDispatch]]:
        """Update shared 50 Hz grid frequency using closed-loop BESS droop stabilization."""
        with self._lock:
            expired = [
                aid for aid, disp in self._active_dispatches.items() if disp.expires_at_mono <= now_mono
            ]
            for aid in expired:
                del self._active_dispatches[aid]

            active_copy = dict(self._active_dispatches)

            # Rare organic grid-wide disturbance when grid is calm
            if (
                self.grid_event_probability > 0.0
                and abs(self._grid_freq_offset_hz) < 0.15
                and self._rng.random() < self.grid_event_probability
            ):
                direction = self._rng.choice([-1.0, 1.0])
                self._grid_freq_offset_hz = direction * self._rng.uniform(0.62, 0.82)

            # Closed-loop primary frequency response from actively dispatched BESS reserves
            net_dispatch_mw = sum(d.target_power_mw for d in active_copy.values())
            if abs(self._grid_freq_offset_hz) > 0.005:
                # Positive discharge (+MW) lifts negative frequency offset; charging (-MW) lowers positive
                droop_correction = net_dispatch_mw * 0.0085
                next_offset = self._grid_freq_offset_hz * 0.94 + droop_correction
                # Prevent BESS control from overshooting across nominal 50.00 Hz
                if (
                    self._grid_freq_offset_hz < 0 < next_offset
                    or self._grid_freq_offset_hz > 0 > next_offset
                ):
                    next_offset = 0.0
                self._grid_freq_offset_hz = _clamp(next_offset, -1.25, 1.25)
            else:
                self._grid_freq_offset_hz *= 0.8

            return self._grid_freq_offset_hz, active_copy

    def _init_state(self, asset: AssetMetadata) -> _AssetOperatingState:
        if asset.asset_type == AssetType.WIND_TURBINE:
            return _AssetOperatingState(
                temperature_c=self._rng.uniform(42.0, 58.0),
                wind_speed_mps=self._rng.uniform(6.0, 13.5),
            )
        if asset.asset_type == AssetType.SOLAR_INVERTER:
            return _AssetOperatingState(
                temperature_c=self._rng.uniform(38.0, 54.0),
                irradiance_wm2=self._rng.uniform(450.0, 950.0),
            )
        return _AssetOperatingState(
            temperature_c=self._rng.uniform(28.0, 42.0),
            state_of_charge_pct=self._rng.uniform(35.0, 85.0),
            bess_mode=self._rng.choice([-1.0, 1.0]),
        )

    def generate_tick(
        self, timestamp: datetime | None = None, now_mono: float | None = None
    ) -> list[GeneratedMessage]:
        """Generate one telemetry message per asset in the fleet for a single 1s tick."""
        ts = (timestamp or datetime.now(tz=UTC)).astimezone(UTC)
        now = now_mono if now_mono is not None else time.monotonic()
        grid_offset_hz, active_dispatches = self._advance_grid_frequency(now)
        return [
            self.generate_for_asset(
                asset,
                ts,
                grid_offset_hz=grid_offset_hz,
                active_dispatch=active_dispatches.get(asset.asset_id),
            )
            for asset in self.fleet
        ]

    def generate_for_asset(
        self,
        asset: AssetMetadata,
        timestamp: datetime,
        grid_offset_hz: float = 0.0,
        active_dispatch: _ActiveDispatch | None = None,
    ) -> GeneratedMessage:
        """Produce a single validated telemetry payload or an intentional malformed frame."""
        if self.malformed_rate > 0.0 and self._rng.random() < self.malformed_rate:
            return GeneratedMessage(
                asset_id=asset.asset_id,
                payload_bytes=self._build_malformed_payload(asset.asset_id),
                is_valid=False,
                injected_anomaly=None,
            )

        state = self._states[asset.asset_id]
        power_mw, wind_mps, irradiance, soc_pct = self._step_physics(
            asset, state, active_dispatch=active_dispatch
        )

        # Normal operating electrical & thermal conditions on a 50 Hz synchronous grid
        voltage_kv = round(NOMINAL_FEEDER_VOLTAGE_KV + self._rng.gauss(0.0, 0.25), 3)
        grid_frequency_hz = round(
            self.nominal_frequency_hz + grid_offset_hz + self._rng.gauss(0.0, 0.04), 4
        )
        temperature_c = round(state.temperature_c, 2)

        injected_anomaly: str | None = None
        if self.anomaly_rate > 0.0 and self._rng.random() < self.anomaly_rate:
            (
                injected_anomaly,
                power_mw,
                voltage_kv,
                grid_frequency_hz,
                temperature_c,
                soc_pct,
            ) = self._inject_anomaly(
                asset=asset,
                power_mw=power_mw,
                voltage_kv=voltage_kv,
                grid_frequency_hz=grid_frequency_hz,
                temperature_c=temperature_c,
                soc_pct=soc_pct,
            )

        event = TelemetryEvent(
            event_id=uuid4(),
            asset_id=asset.asset_id,
            asset_type=asset.asset_type,
            event_timestamp=timestamp,
            power_output_mw=round(power_mw, 4),
            voltage_kv=round(voltage_kv, 3),
            grid_frequency_hz=round(grid_frequency_hz, 4),
            temperature_c=round(temperature_c, 2),
            state_of_charge_pct=round(soc_pct, 2) if soc_pct is not None else None,
            wind_speed_mps=round(wind_mps, 2) if wind_mps is not None else None,
            irradiance_wm2=round(irradiance, 2) if irradiance is not None else None,
        )

        return GeneratedMessage(
            asset_id=asset.asset_id,
            payload_bytes=event.model_dump_json().encode("utf-8"),
            is_valid=True,
            injected_anomaly=injected_anomaly,
        )

    def _step_physics(
        self,
        asset: AssetMetadata,
        state: _AssetOperatingState,
        active_dispatch: _ActiveDispatch | None = None,
    ) -> tuple[float, float | None, float | None, float | None]:
        """Advance smooth per-asset physical state by one second."""
        if asset.asset_type == AssetType.WIND_TURBINE:
            wind = _clamp((state.wind_speed_mps or 9.0) + self._rng.gauss(0.0, 0.35), 0.5, 28.0)
            state.wind_speed_mps = wind
            # Simplified turbine power curve: cut-in 3 m/s, rated 12 m/s, cut-out 25 m/s
            if wind < 3.0 or wind > 25.0:
                power = 0.0
            elif wind >= 12.0:
                power = asset.rated_capacity_mw * self._rng.uniform(0.95, 1.0)
            else:
                ratio = ((wind - 3.0) / 9.0) ** 3
                power = asset.rated_capacity_mw * ratio
            target_temp = 40.0 + (power / asset.rated_capacity_mw) * 24.0
            state.temperature_c = _clamp(
                state.temperature_c + (target_temp - state.temperature_c) * 0.15
                + self._rng.gauss(0.0, 0.3),
                20.0,
                78.0,
            )
            return power, wind, None, None

        if asset.asset_type == AssetType.SOLAR_INVERTER:
            irradiance = _clamp(
                (state.irradiance_wm2 or 700.0) + self._rng.gauss(0.0, 18.0), 50.0, 1150.0
            )
            state.irradiance_wm2 = irradiance
            efficiency = _clamp(1.0 - max(0.0, state.temperature_c - 45.0) * 0.004, 0.75, 1.0)
            power = asset.rated_capacity_mw * min(1.0, irradiance / 1000.0) * efficiency
            target_temp = 34.0 + (irradiance / 1000.0) * 26.0
            state.temperature_c = _clamp(
                state.temperature_c + (target_temp - state.temperature_c) * 0.15
                + self._rng.gauss(0.0, 0.3),
                20.0,
                75.0,
            )
            return power, None, irradiance, None

        # Battery Energy Storage System (BESS)
        soc = state.state_of_charge_pct if state.state_of_charge_pct is not None else 60.0
        if active_dispatch is not None:
            if active_dispatch.action == DispatchAction.DISCHARGE and soc > 12.0:
                power = min(asset.rated_capacity_mw, max(0.0, active_dispatch.target_power_mw))
                state.bess_mode = 1.0
            elif active_dispatch.action == DispatchAction.CHARGE and soc < 98.0:
                power = -min(asset.rated_capacity_mw, abs(active_dispatch.target_power_mw))
                state.bess_mode = -1.0
            else:
                power = 0.0
        else:
            if soc <= 20.0:
                state.bess_mode = -1.0  # Switch to charging
            elif soc >= 90.0:
                state.bess_mode = 1.0  # Switch to discharging
            elif self._rng.random() < 0.02:
                state.bess_mode *= -1.0

            magnitude = asset.rated_capacity_mw * self._rng.uniform(0.25, 0.75)
            power = state.bess_mode * magnitude

        soc = _clamp(soc - (power / asset.rated_capacity_mw) * 0.15, 12.0, 98.0)
        state.state_of_charge_pct = soc
        target_temp = 26.0 + (abs(power) / asset.rated_capacity_mw) * 18.0
        state.temperature_c = _clamp(
            state.temperature_c + (target_temp - state.temperature_c) * 0.15
            + self._rng.gauss(0.0, 0.25),
            18.0,
            58.0,
        )
        return power, None, None, soc

    def _inject_anomaly(
        self,
        asset: AssetMetadata,
        power_mw: float,
        voltage_kv: float,
        grid_frequency_hz: float,
        temperature_c: float,
        soc_pct: float | None,
    ) -> tuple[str, float, float, float, float, float | None]:
        """Inject a configurable operational anomaly while keeping schema validity intact."""
        candidates = ["grid_frequency_drift", "over_temperature", "voltage_sag"]
        if asset.asset_type in (AssetType.WIND_TURBINE, AssetType.SOLAR_INVERTER):
            candidates.append("sudden_power_drop")
        else:
            candidates.append("battery_low_soc")

        choice = self._rng.choice(candidates)
        if choice == "grid_frequency_drift":
            direction = self._rng.choice([-1.0, 1.0])
            drift = self._rng.uniform(0.65, 1.15)
            grid_frequency_hz = self.nominal_frequency_hz + direction * drift
        elif choice == "over_temperature":
            temperature_c = self._rng.uniform(88.0, 108.0)
        elif choice == "voltage_sag":
            voltage_kv = self._rng.uniform(26.5, 28.8)
        elif choice == "sudden_power_drop":
            power_mw = self._rng.uniform(0.0, 0.08)
        elif choice == "battery_low_soc":
            soc_pct = self._rng.uniform(3.5, 9.5)

        return choice, power_mw, voltage_kv, grid_frequency_hz, temperature_c, soc_pct

    def _build_malformed_payload(self, asset_id: str) -> bytes:
        """Create an intentionally invalid message to exercise DLQ handling downstream."""
        corruption = self._rng.choice(
            [
                "corrupt_json",
                "out_of_range_frequency",
                "missing_required_fields",
                "negative_solar_power",
            ]
        )
        if corruption == "corrupt_json":
            return b'{"asset_id": "' + asset_id.encode("utf-8") + b'", "power_output_mw": BROKEN'
        if corruption == "out_of_range_frequency":
            return json.dumps(
                {
                    "event_id": str(uuid4()),
                    "asset_id": asset_id,
                    "asset_type": "wind_turbine",
                    "event_timestamp": datetime.now(tz=UTC).isoformat(),
                    "power_output_mw": 2.5,
                    "voltage_kv": 33.0,
                    "grid_frequency_hz": 99.9,  # Invalid: outside [45, 55]
                    "temperature_c": 50.0,
                    "wind_speed_mps": 9.0,
                }
            ).encode("utf-8")
        if corruption == "missing_required_fields":
            return json.dumps({"asset_id": asset_id, "unexpected": True}).encode("utf-8")
        return json.dumps(
            {
                "event_id": str(uuid4()),
                "asset_id": asset_id,
                "asset_type": "solar_inverter",
                "event_timestamp": datetime.now(tz=UTC).isoformat(),
                "power_output_mw": -4.2,  # Invalid: solar cannot produce negative power
                "voltage_kv": 33.0,
                "grid_frequency_hz": self.nominal_frequency_hz,
                "temperature_c": 45.0,
                "irradiance_wm2": 750.0,
            }
        ).encode("utf-8")
