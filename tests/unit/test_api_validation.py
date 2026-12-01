"""Unit tests for FastAPI schemas, SSE framing, CORS parsing, and OpenAPI contract."""

import json

from gridpulse.api.app import _format_sse, _metrics_dict_to_response, create_app
from gridpulse.common.config import Settings


def test_format_sse_outputs_valid_wire_frame() -> None:
    frame = _format_sse("telemetry", {"asset_id": "WIND-001", "power_output_mw": 4.25})
    assert frame.startswith("event: telemetry\n")
    assert frame.endswith("\n\n")
    data_line = frame.splitlines()[1]
    assert data_line.startswith("data: ")
    parsed = json.loads(data_line.removeprefix("data: "))
    assert parsed["asset_id"] == "WIND-001"
    assert parsed["power_output_mw"] == 4.25


def test_metrics_dict_to_response_handles_empty_and_populated_fields() -> None:
    res = _metrics_dict_to_response(
        {
            "total_assets": 100,
            "online_assets": 90,
            "degraded_assets": 10,
            "offline_assets": 0,
            "maintenance_assets": 0,
            "reporting_assets": 100,
            "total_rated_capacity_mw": 480.0,
            "total_power_output_mw": 215.123456,
            "wind_power_mw": 120.5,
            "solar_power_mw": 80.2,
            "battery_net_power_mw": 14.423456,
            "avg_grid_frequency_hz": 50.001234,
            "min_grid_frequency_hz": 49.123456,
            "max_grid_frequency_hz": 50.876543,
            "avg_voltage_kv": 32.9876,
            "avg_temperature_c": 48.567,
            "total_telemetry_rows": 2000,
            "telemetry_rows_last_60s": 600,
            "total_alerts": 50,
            "open_alerts": 45,
            "critical_open_alerts": 20,
            "warning_open_alerts": 25,
            "total_dlq_events": 12,
            "avg_recent_e2e_latency_ms": 212.346,
        }
    )
    assert res.total_power_output_mw == 215.123
    assert res.avg_grid_frequency_hz == 50.0012
    assert res.avg_voltage_kv == 32.988
    assert res.avg_temperature_c == 48.57
    assert res.avg_recent_e2e_latency_ms == 212.35


def test_cors_origins_parsing_strips_whitespace() -> None:
    settings = Settings(
        API_CORS_ORIGINS="http://localhost:8000, http://127.0.0.1:8000 , "
    )
    assert settings.cors_origins_list == [
        "http://localhost:8000",
        "http://127.0.0.1:8000",
    ]


def test_openapi_schema_documents_all_required_endpoints() -> None:
    app = create_app()
    schema = app.openapi()
    paths = set(schema["paths"].keys())
    expected = {
        "/health",
        "/assets",
        "/assets/{asset_id}",
        "/assets/{asset_id}/telemetry",
        "/alerts/active",
        "/alerts",
        "/alerts/{alert_id}",
        "/dlq",
        "/commands",
        "/orchestration/disturbance",
        "/metrics",
        "/stream/live",
    }
    assert expected.issubset(paths)
