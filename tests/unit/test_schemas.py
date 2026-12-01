"""Unit tests for Pydantic v2 telemetry, asset, alert, and DLQ schemas."""

from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from gridpulse.common.schemas import (
    AlertEvent,
    AlertSeverity,
    AssetMetadata,
    AssetType,
    DLQEvent,
    TelemetryEvent,
)


def test_valid_wind_solar_and_battery_telemetry_events() -> None:
    now = datetime.now(tz=UTC)

    wind = TelemetryEvent(
        asset_id="WIND-001",
        asset_type=AssetType.WIND_TURBINE,
        event_timestamp=now,
        power_output_mw=4.1,
        voltage_kv=33.1,
        grid_frequency_hz=50.02,
        temperature_c=54.3,
        wind_speed_mps=11.2,
    )
    solar = TelemetryEvent(
        asset_id="SOLAR-001",
        asset_type=AssetType.SOLAR_INVERTER,
        event_timestamp=now,
        power_output_mw=3.2,
        voltage_kv=32.9,
        grid_frequency_hz=49.98,
        temperature_c=48.7,
        irradiance_wm2=820.0,
    )
    battery_charging = TelemetryEvent(
        asset_id="BESS-001",
        asset_type=AssetType.BATTERY_STORAGE,
        event_timestamp=now,
        power_output_mw=-4.5,  # Negative MW is valid when charging
        voltage_kv=33.0,
        grid_frequency_hz=50.0,
        temperature_c=34.0,
        state_of_charge_pct=62.5,
    )

    assert wind.event_timestamp.tzinfo == UTC
    assert solar.irradiance_wm2 == pytest.approx(820.0)
    assert battery_charging.power_output_mw == pytest.approx(-4.5)


def test_rejects_out_of_range_50hz_frequency() -> None:
    with pytest.raises(ValidationError):
        TelemetryEvent(
            asset_id="WIND-002",
            asset_type=AssetType.WIND_TURBINE,
            event_timestamp=datetime.now(tz=UTC),
            power_output_mw=2.5,
            voltage_kv=33.0,
            grid_frequency_hz=60.0,  # Outside 50 Hz synchronous grid bounds [45, 55]
            temperature_c=50.0,
            wind_speed_mps=9.5,
        )


def test_rejects_missing_asset_specific_sensor_fields() -> None:
    now = datetime.now(tz=UTC)

    with pytest.raises(ValidationError, match="wind_speed_mps"):
        TelemetryEvent(
            asset_id="WIND-003",
            asset_type=AssetType.WIND_TURBINE,
            event_timestamp=now,
            power_output_mw=2.0,
            voltage_kv=33.0,
            grid_frequency_hz=50.0,
            temperature_c=45.0,
        )

    with pytest.raises(ValidationError, match="irradiance_wm2"):
        TelemetryEvent(
            asset_id="SOLAR-003",
            asset_type=AssetType.SOLAR_INVERTER,
            event_timestamp=now,
            power_output_mw=2.0,
            voltage_kv=33.0,
            grid_frequency_hz=50.0,
            temperature_c=45.0,
        )

    with pytest.raises(ValidationError, match="state_of_charge_pct"):
        TelemetryEvent(
            asset_id="BESS-003",
            asset_type=AssetType.BATTERY_STORAGE,
            event_timestamp=now,
            power_output_mw=2.0,
            voltage_kv=33.0,
            grid_frequency_hz=50.0,
            temperature_c=35.0,
        )


def test_rejects_negative_generation_for_wind_and_solar() -> None:
    with pytest.raises(ValidationError, match="cannot be negative"):
        TelemetryEvent(
            asset_id="SOLAR-005",
            asset_type=AssetType.SOLAR_INVERTER,
            event_timestamp=datetime.now(tz=UTC),
            power_output_mw=-1.0,
            voltage_kv=33.0,
            grid_frequency_hz=50.0,
            temperature_c=42.0,
            irradiance_wm2=600.0,
        )


def test_rejects_naive_timestamp_and_unknown_extra_fields() -> None:
    with pytest.raises(ValidationError, match="timezone"):
        TelemetryEvent(
            asset_id="WIND-009",
            asset_type=AssetType.WIND_TURBINE,
            event_timestamp=datetime(2026, 11, 30, 12, 0, 0),  # Naive timestamp
            power_output_mw=2.0,
            voltage_kv=33.0,
            grid_frequency_hz=50.0,
            temperature_c=45.0,
            wind_speed_mps=8.0,
        )

    with pytest.raises(ValidationError):
        TelemetryEvent.model_validate(
            {
                "asset_id": "WIND-009",
                "asset_type": "wind_turbine",
                "event_timestamp": datetime.now(tz=UTC).isoformat(),
                "power_output_mw": 2.0,
                "voltage_kv": 33.0,
                "grid_frequency_hz": 50.0,
                "temperature_c": 45.0,
                "wind_speed_mps": 8.0,
                "unexpected_field": 123,
            }
        )


def test_asset_alert_and_dlq_models_validate() -> None:
    asset = AssetMetadata(
        asset_id="WIND-010",
        name="Wind Turbine 010",
        asset_type=AssetType.WIND_TURBINE,
        region="in-west",
        rated_capacity_mw=5.0,
        latitude=23.0,
        longitude=72.5,
    )
    alert = AlertEvent(
        asset_id=asset.asset_id,
        rule_name="over_temperature",
        severity=AlertSeverity.CRITICAL,
        metric_name="temperature_c",
        metric_value=96.5,
        threshold_value=85.0,
        message="Nacelle temperature exceeded 85 C threshold",
    )
    dlq = DLQEvent(
        source_topic="grid.telemetry.raw",
        raw_payload="{bad json",
        error_type="ValidationError",
        error_message="Invalid JSON payload",
    )

    assert alert.severity == AlertSeverity.CRITICAL
    assert dlq.source_topic == "grid.telemetry.raw"
