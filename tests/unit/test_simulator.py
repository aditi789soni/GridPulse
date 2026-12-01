"""Unit tests for the 100-asset renewable fleet and 50 Hz telemetry generator."""

from collections import Counter

import pytest
from pydantic import ValidationError

from gridpulse.common.schemas import AssetType, TelemetryEvent
from gridpulse.simulator.fleet import build_fleet
from gridpulse.simulator.generator import TelemetryGenerator


def test_build_fleet_creates_100_deterministic_assets() -> None:
    fleet = build_fleet(100)
    assert len(fleet) == 100

    ids = [asset.asset_id for asset in fleet]
    assert len(set(ids)) == 100

    counts = Counter(asset.asset_type for asset in fleet)
    assert counts[AssetType.WIND_TURBINE] == 40
    assert counts[AssetType.SOLAR_INVERTER] == 40
    assert counts[AssetType.BATTERY_STORAGE] == 20

    # Deterministic across repeated calls
    assert fleet == build_fleet(100)


def test_generator_normal_50hz_tick_produces_100_valid_events() -> None:
    fleet = build_fleet(100)
    gen = TelemetryGenerator(
        fleet=fleet,
        nominal_frequency_hz=50.0,
        anomaly_rate=0.0,
        malformed_rate=0.0,
        seed=42,
    )

    batch = gen.generate_tick()
    assert len(batch) == 100

    frequencies: list[float] = []
    for item in batch:
        assert item.is_valid is True
        assert item.injected_anomaly is None
        event = TelemetryEvent.model_validate_json(item.payload_bytes)
        assert event.asset_id == item.asset_id
        frequencies.append(event.grid_frequency_hz)

    avg_freq = sum(frequencies) / len(frequencies)
    assert 49.9 <= avg_freq <= 50.1
    assert all(49.5 <= f <= 50.5 for f in frequencies)


def test_generator_configurable_anomaly_injection() -> None:
    fleet = build_fleet(100)
    gen = TelemetryGenerator(
        fleet=fleet,
        nominal_frequency_hz=50.0,
        anomaly_rate=1.0,
        malformed_rate=0.0,
        seed=7,
    )

    batch = gen.generate_tick()
    assert len(batch) == 100
    assert all(item.is_valid for item in batch)
    assert all(item.injected_anomaly is not None for item in batch)

    anomaly_types = {item.injected_anomaly for item in batch}
    assert {
        "grid_frequency_drift",
        "over_temperature",
        "voltage_sag",
        "sudden_power_drop",
        "battery_low_soc",
    }.issubset(anomaly_types)

    # Even anomalous readings must remain schema-valid so ingestion detects them
    for item in batch:
        event = TelemetryEvent.model_validate_json(item.payload_bytes)
        if item.injected_anomaly == "grid_frequency_drift":
            assert abs(event.grid_frequency_hz - 50.0) >= 0.6
        elif item.injected_anomaly == "over_temperature":
            assert event.temperature_c >= 88.0
        elif item.injected_anomaly == "voltage_sag":
            assert event.voltage_kv <= 28.9


def test_generator_configurable_malformed_injection() -> None:
    fleet = build_fleet(20)
    gen = TelemetryGenerator(
        fleet=fleet,
        nominal_frequency_hz=50.0,
        anomaly_rate=0.0,
        malformed_rate=1.0,
        seed=99,
    )

    batch = gen.generate_tick()
    assert len(batch) == 20
    assert all(not item.is_valid for item in batch)

    for item in batch:
        with pytest.raises(ValidationError):
            TelemetryEvent.model_validate_json(item.payload_bytes)
