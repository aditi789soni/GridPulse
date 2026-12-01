"""Unit tests for Phase 4 schema validation, DLQ building, and 50 Hz anomaly detection."""

from datetime import UTC, datetime
from uuid import uuid4

from gridpulse.common.schemas import AlertSeverity, AssetType, TelemetryEvent
from gridpulse.ingestion.anomaly import AnomalyDetector
from gridpulse.ingestion.validator import validate_raw_message


def _make_wind_event(**overrides: object) -> TelemetryEvent:
    base: dict[str, object] = {
        "event_id": uuid4(),
        "asset_id": "WIND-001",
        "asset_type": AssetType.WIND_TURBINE,
        "event_timestamp": datetime.now(tz=UTC),
        "power_output_mw": 4.0,
        "voltage_kv": 33.0,
        "grid_frequency_hz": 50.0,
        "temperature_c": 52.0,
        "wind_speed_mps": 11.0,
    }
    base.update(overrides)
    return TelemetryEvent(**base)


def test_validator_accepts_valid_telemetry_json() -> None:
    event = _make_wind_event()
    outcome = validate_raw_message(
        raw_payload=event.model_dump_json().encode("utf-8"),
        source_topic="grid.telemetry.raw",
        kafka_partition=2,
        kafka_offset=41,
        raw_key=event.asset_id,
    )
    assert outcome.is_valid is True
    assert outcome.event is not None
    assert outcome.event.event_id == event.event_id
    assert outcome.dlq_event is None


def test_validator_routes_empty_binary_and_invalid_payloads_to_dlq() -> None:
    empty = validate_raw_message(b"", "grid.telemetry.raw", 0, 1, "WIND-001")
    assert not empty.is_valid and empty.dlq_event is not None
    assert empty.dlq_event.error_type == "EmptyPayloadError"

    bad_utf8 = validate_raw_message(b"\xff\xfe\xfd", "grid.telemetry.raw", 0, 2, "WIND-001")
    assert not bad_utf8.is_valid and bad_utf8.dlq_event is not None
    assert bad_utf8.dlq_event.error_type == "UnicodeDecodeError"

    bad_freq = validate_raw_message(
        b'{"asset_id":"WIND-001","asset_type":"wind_turbine","event_timestamp":"2026-11-30T12:00:00Z","power_output_mw":3.0,"voltage_kv":33.0,"grid_frequency_hz":99.9,"temperature_c":50.0,"wind_speed_mps":10.0}',
        "grid.telemetry.raw",
        0,
        3,
        "WIND-001",
    )
    assert not bad_freq.is_valid and bad_freq.dlq_event is not None
    assert bad_freq.dlq_event.error_type == "ValidationError"
    assert "grid_frequency_hz" in bad_freq.dlq_event.error_message

    # Deterministic DLQ ID for idempotent retries on the same Kafka offset
    bad_freq_retry = validate_raw_message(b"{broken", "grid.telemetry.raw", 0, 3, "WIND-001")
    assert bad_freq_retry.dlq_event is not None
    assert bad_freq_retry.dlq_event.dlq_id == bad_freq.dlq_event.dlq_id


def test_anomaly_detector_returns_no_alerts_for_healthy_50hz_reading() -> None:
    detector = AnomalyDetector()
    alerts = detector.evaluate(_make_wind_event(grid_frequency_hz=50.03))
    assert alerts == []


def test_anomaly_detector_detects_frequency_outside_49_5_to_50_5_hz() -> None:
    detector = AnomalyDetector()

    warn_low = detector.evaluate(_make_wind_event(grid_frequency_hz=49.42))
    assert len(warn_low) == 1
    assert warn_low[0].rule_name == "grid_frequency_drift"
    assert warn_low[0].severity == AlertSeverity.WARNING

    crit_low = detector.evaluate(_make_wind_event(grid_frequency_hz=49.10))
    assert len(crit_low) == 1
    assert crit_low[0].severity == AlertSeverity.CRITICAL

    warn_high = detector.evaluate(_make_wind_event(grid_frequency_hz=50.62))
    assert len(warn_high) == 1
    assert warn_high[0].severity == AlertSeverity.WARNING

    crit_high = detector.evaluate(_make_wind_event(grid_frequency_hz=50.92))
    assert len(crit_high) == 1
    assert crit_high[0].severity == AlertSeverity.CRITICAL


def test_anomaly_detector_detects_temperature_voltage_and_battery_soc() -> None:
    detector = AnomalyDetector()

    hot_sag = detector.evaluate(_make_wind_event(temperature_c=97.0, voltage_kv=27.5))
    rules = {a.rule_name: a.severity for a in hot_sag}
    assert rules == {
        "over_temperature": AlertSeverity.CRITICAL,
        "voltage_sag": AlertSeverity.CRITICAL,
    }

    low_bess = TelemetryEvent(
        asset_id="BESS-001",
        asset_type=AssetType.BATTERY_STORAGE,
        event_timestamp=datetime.now(tz=UTC),
        power_output_mw=2.0,
        voltage_kv=33.0,
        grid_frequency_hz=50.0,
        temperature_c=35.0,
        state_of_charge_pct=8.2,
    )
    bess_alerts = detector.evaluate(low_bess)
    assert len(bess_alerts) == 1
    assert bess_alerts[0].rule_name == "battery_low_soc"
    assert bess_alerts[0].severity == AlertSeverity.CRITICAL


def test_anomaly_detector_detects_sudden_power_drop_without_calm_wind_false_positive() -> None:
    detector = AnomalyDetector()

    # Calm wind (< 3 m/s) producing 0 MW is physically normal — no alert
    calm_wind = _make_wind_event(wind_speed_mps=1.8, power_output_mw=0.0)
    assert detector.evaluate(calm_wind) == []

    # Healthy baseline then sudden drop despite strong wind
    assert detector.evaluate(_make_wind_event(wind_speed_mps=11.0, power_output_mw=4.5)) == []
    dropped = _make_wind_event(wind_speed_mps=11.2, power_output_mw=0.35)
    alerts = detector.evaluate(dropped)
    assert len(alerts) == 1
    assert alerts[0].rule_name == "sudden_power_drop"
    assert alerts[0].severity == AlertSeverity.CRITICAL

    # Deterministic alert_id on duplicate re-evaluation of the exact same event
    alerts_retry = detector.evaluate(dropped)
    assert alerts_retry[0].alert_id == alerts[0].alert_id
