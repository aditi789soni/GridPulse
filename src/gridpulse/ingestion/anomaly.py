"""Real-time anomaly detection rules for a 50 Hz renewable energy grid."""

from dataclasses import dataclass
from uuid import NAMESPACE_URL, UUID, uuid5

from gridpulse.common.schemas import AlertEvent, AlertSeverity, AssetType, TelemetryEvent


@dataclass(frozen=True)
class AnomalyThresholds:
    """Operational thresholds for real-time grid anomaly detection."""

    # 50 Hz synchronous grid frequency envelope
    freq_min_hz: float = 49.5
    freq_max_hz: float = 50.5
    freq_critical_min_hz: float = 49.2
    freq_critical_max_hz: float = 50.8

    # Thermal protection limits
    temp_warning_c: float = 85.0
    temp_critical_c: float = 95.0

    # Feeder voltage limits (nominal 33.0 kV)
    voltage_sag_warning_kv: float = 30.0
    voltage_sag_critical_kv: float = 28.0
    voltage_swell_warning_kv: float = 36.0

    # Sudden generation loss thresholds
    power_drop_ratio: float = 0.75
    power_drop_min_prev_mw: float = 1.0
    power_collapse_mw: float = 0.15
    wind_active_min_mps: float = 7.0
    wind_active_max_mps: float = 25.0
    solar_active_min_wm2: float = 250.0

    # Battery storage state-of-charge limits
    battery_soc_warning_pct: float = 15.0
    battery_soc_critical_pct: float = 10.0


def _deterministic_alert_id(event_id: UUID, rule_name: str) -> UUID:
    """Derive a stable alert UUID from (event_id, rule_name) for idempotent retries."""
    return uuid5(NAMESPACE_URL, f"gridpulse:alert:{event_id}:{rule_name}")


class AnomalyDetector:
    """Stateful rule engine evaluating validated telemetry events for grid anomalies."""

    def __init__(self, thresholds: AnomalyThresholds | None = None) -> None:
        self.thresholds = thresholds or AnomalyThresholds()
        self._last_power_mw: dict[str, float] = {}

    def evaluate(self, event: TelemetryEvent) -> list[AlertEvent]:
        """Evaluate all anomaly rules on a telemetry reading and return detected alerts."""
        alerts: list[AlertEvent] = []
        t = self.thresholds

        # 1. Grid frequency outside 49.5–50.5 Hz
        if event.grid_frequency_hz < t.freq_min_hz:
            is_critical = event.grid_frequency_hz < t.freq_critical_min_hz
            alerts.append(
                AlertEvent(
                    alert_id=_deterministic_alert_id(event.event_id, "grid_frequency_drift"),
                    event_id=event.event_id,
                    asset_id=event.asset_id,
                    rule_name="grid_frequency_drift",
                    severity=AlertSeverity.CRITICAL if is_critical else AlertSeverity.WARNING,
                    metric_name="grid_frequency_hz",
                    metric_value=event.grid_frequency_hz,
                    threshold_value=t.freq_min_hz,
                    message=(
                        f"Under-frequency event on {event.asset_id}: "
                        f"{event.grid_frequency_hz:.4f} Hz < {t.freq_min_hz:.2f} Hz"
                    ),
                )
            )
        elif event.grid_frequency_hz > t.freq_max_hz:
            is_critical = event.grid_frequency_hz > t.freq_critical_max_hz
            alerts.append(
                AlertEvent(
                    alert_id=_deterministic_alert_id(event.event_id, "grid_frequency_drift"),
                    event_id=event.event_id,
                    asset_id=event.asset_id,
                    rule_name="grid_frequency_drift",
                    severity=AlertSeverity.CRITICAL if is_critical else AlertSeverity.WARNING,
                    metric_name="grid_frequency_hz",
                    metric_value=event.grid_frequency_hz,
                    threshold_value=t.freq_max_hz,
                    message=(
                        f"Over-frequency event on {event.asset_id}: "
                        f"{event.grid_frequency_hz:.4f} Hz > {t.freq_max_hz:.2f} Hz"
                    ),
                )
            )

        # 2. Over-temperature
        if event.temperature_c > t.temp_warning_c:
            is_critical = event.temperature_c >= t.temp_critical_c
            alerts.append(
                AlertEvent(
                    alert_id=_deterministic_alert_id(event.event_id, "over_temperature"),
                    event_id=event.event_id,
                    asset_id=event.asset_id,
                    rule_name="over_temperature",
                    severity=AlertSeverity.CRITICAL if is_critical else AlertSeverity.WARNING,
                    metric_name="temperature_c",
                    metric_value=event.temperature_c,
                    threshold_value=t.temp_critical_c if is_critical else t.temp_warning_c,
                    message=(
                        f"High temperature on {event.asset_id}: "
                        f"{event.temperature_c:.2f} C exceeded thermal limit"
                    ),
                )
            )

        # 3. Voltage sag (and optional swell)
        if event.voltage_kv < t.voltage_sag_warning_kv:
            is_critical = event.voltage_kv < t.voltage_sag_critical_kv
            alerts.append(
                AlertEvent(
                    alert_id=_deterministic_alert_id(event.event_id, "voltage_sag"),
                    event_id=event.event_id,
                    asset_id=event.asset_id,
                    rule_name="voltage_sag",
                    severity=AlertSeverity.CRITICAL if is_critical else AlertSeverity.WARNING,
                    metric_name="voltage_kv",
                    metric_value=event.voltage_kv,
                    threshold_value=(
                        t.voltage_sag_critical_kv if is_critical else t.voltage_sag_warning_kv
                    ),
                    message=(
                        f"Feeder voltage sag on {event.asset_id}: "
                        f"{event.voltage_kv:.3f} kV < {t.voltage_sag_warning_kv:.1f} kV"
                    ),
                )
            )
        elif event.voltage_kv > t.voltage_swell_warning_kv:
            alerts.append(
                AlertEvent(
                    alert_id=_deterministic_alert_id(event.event_id, "voltage_swell"),
                    event_id=event.event_id,
                    asset_id=event.asset_id,
                    rule_name="voltage_swell",
                    severity=AlertSeverity.WARNING,
                    metric_name="voltage_kv",
                    metric_value=event.voltage_kv,
                    threshold_value=t.voltage_swell_warning_kv,
                    message=(
                        f"Feeder voltage swell on {event.asset_id}: "
                        f"{event.voltage_kv:.3f} kV > {t.voltage_swell_warning_kv:.1f} kV"
                    ),
                )
            )

        # 4. Sudden power drop (for wind & solar generation assets)
        if event.asset_type in (AssetType.WIND_TURBINE, AssetType.SOLAR_INVERTER):
            resource_available = self._has_active_resource(event)
            prev_power = self._last_power_mw.get(event.asset_id)

            sharp_drop = (
                prev_power is not None
                and prev_power >= t.power_drop_min_prev_mw
                and resource_available
                and (prev_power - event.power_output_mw) / prev_power >= t.power_drop_ratio
            )
            output_collapsed = resource_available and event.power_output_mw <= t.power_collapse_mw

            if sharp_drop or output_collapsed:
                is_critical = sharp_drop or event.power_output_mw <= 0.05
                ref_threshold = prev_power if prev_power is not None else t.power_collapse_mw
                alerts.append(
                    AlertEvent(
                        alert_id=_deterministic_alert_id(event.event_id, "sudden_power_drop"),
                        event_id=event.event_id,
                        asset_id=event.asset_id,
                        rule_name="sudden_power_drop",
                        severity=AlertSeverity.CRITICAL if is_critical else AlertSeverity.WARNING,
                        metric_name="power_output_mw",
                        metric_value=event.power_output_mw,
                        threshold_value=round(ref_threshold, 4),
                        message=(
                            f"Sudden generation drop on {event.asset_id}: "
                            f"output fell to {event.power_output_mw:.3f} MW despite active resource"
                        ),
                    )
                )

            # Update baseline only when reading isn't collapsed so recovery doesn't mask faults
            if not (sharp_drop or output_collapsed):
                self._last_power_mw[event.asset_id] = event.power_output_mw

        # 5. Battery low state of charge
        if (
            event.asset_type == AssetType.BATTERY_STORAGE
            and event.state_of_charge_pct is not None
            and event.state_of_charge_pct < t.battery_soc_warning_pct
        ):
            is_critical = event.state_of_charge_pct < t.battery_soc_critical_pct
            alerts.append(
                AlertEvent(
                    alert_id=_deterministic_alert_id(event.event_id, "battery_low_soc"),
                    event_id=event.event_id,
                    asset_id=event.asset_id,
                    rule_name="battery_low_soc",
                    severity=AlertSeverity.CRITICAL if is_critical else AlertSeverity.WARNING,
                    metric_name="state_of_charge_pct",
                    metric_value=event.state_of_charge_pct,
                    threshold_value=(
                        t.battery_soc_critical_pct
                        if is_critical
                        else t.battery_soc_warning_pct
                    ),
                    message=(
                        f"Low battery charge on {event.asset_id}: "
                        f"SoC {event.state_of_charge_pct:.2f}% below reserve threshold"
                    ),
                )
            )

        return alerts

    def _has_active_resource(self, event: TelemetryEvent) -> bool:
        t = self.thresholds
        if event.asset_type == AssetType.WIND_TURBINE:
            return (
                event.wind_speed_mps is not None
                and t.wind_active_min_mps <= event.wind_speed_mps <= t.wind_active_max_mps
            )
        if event.asset_type == AssetType.SOLAR_INVERTER:
            return (
                event.irradiance_wm2 is not None
                and event.irradiance_wm2 >= t.solar_active_min_wm2
            )
        return False
