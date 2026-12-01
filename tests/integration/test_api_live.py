"""Phase 5 live integration tests for FastAPI REST endpoints and SSE streaming."""

import json
import threading
import uuid
from datetime import UTC, datetime

import pytest
from fastapi.testclient import TestClient

from gridpulse.api.app import create_app
from gridpulse.common.schemas import (
    AlertEvent,
    AlertSeverity,
    AssetMetadata,
    AssetType,
    TelemetryEvent,
)
from gridpulse.storage.database import Database
from gridpulse.storage.repositories import GridPulseRepository, TelemetryWriteRecord


@pytest.fixture(scope="module")
def api_client() -> TestClient:
    """Create a real TestClient wired to live PostgreSQL and Kafka via FastAPI lifespan."""
    app = create_app()
    with TestClient(app) as client:
        yield client


@pytest.mark.integration
def test_health_openapi_and_security_headers(api_client: TestClient) -> None:
    resp = api_client.get("/health")
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "healthy"
    assert body["postgres_connected"] is True
    assert body["kafka_connected"] is True
    assert body["kafka_broker_count"] >= 1

    # Security & observability headers
    assert resp.headers["X-Content-Type-Options"] == "nosniff"
    assert resp.headers["X-Frame-Options"] == "DENY"
    assert "X-Request-ID" in resp.headers
    assert float(resp.headers["X-Process-Time-Ms"]) >= 0.0

    # Swagger & OpenAPI spec
    assert api_client.get("/docs").status_code == 200
    assert api_client.get("/openapi.json").status_code == 200


@pytest.mark.integration
def test_assets_list_filtering_pagination_and_detail(api_client: TestClient) -> None:
    resp = api_client.get("/assets", params={"limit": 10, "offset": 0})
    assert resp.status_code == 200
    data = resp.json()
    assert data["total"] >= 100
    assert len(data["items"]) == 10
    assert data["limit"] == 10
    assert data["offset"] == 0

    # Filter by asset_type
    wind_resp = api_client.get("/assets", params={"asset_type": "wind_turbine", "limit": 50})
    assert wind_resp.status_code == 200
    wind_data = wind_resp.json()
    assert wind_data["total"] >= 40
    assert all(item["asset_type"] == "wind_turbine" for item in wind_data["items"])

    # Filter by search substring
    search_resp = api_client.get("/assets", params={"search": "SOLAR-001"})
    assert search_resp.status_code == 200
    assert any(item["asset_id"] == "SOLAR-001" for item in search_resp.json()["items"])

    # Single asset detail with real latest telemetry
    detail = api_client.get("/assets/WIND-001")
    assert detail.status_code == 200
    asset = detail.json()
    assert asset["asset_id"] == "WIND-001"
    assert asset["latest_telemetry"] is not None
    assert 45.0 <= asset["latest_telemetry"]["grid_frequency_hz"] <= 55.0

    # Nonexistent asset -> 404
    assert api_client.get("/assets/NOPE-999").status_code == 404

    # Invalid asset_id format / injection attempt -> 422
    assert api_client.get("/assets/WIND;DROP").status_code == 422


@pytest.mark.integration
def test_asset_telemetry_pagination_and_validation(api_client: TestClient) -> None:
    resp = api_client.get("/assets/WIND-001/telemetry", params={"limit": 5, "offset": 0})
    assert resp.status_code == 200
    body = resp.json()
    assert body["asset_id"] == "WIND-001"
    assert body["total"] >= 1
    assert 1 <= len(body["items"]) <= 5

    # Verify descending chronological ordering
    timestamps = [item["event_timestamp"] for item in body["items"]]
    assert timestamps == sorted(timestamps, reverse=True)

    # Inverted time range -> 400
    bad_range = api_client.get(
        "/assets/WIND-001/telemetry",
        params={
            "start_time": "2026-12-01T00:00:00Z",
            "end_time": "2026-11-01T00:00:00Z",
        },
    )
    assert bad_range.status_code == 400

    # Invalid limit above max -> 422
    assert api_client.get("/assets/WIND-001/telemetry", params={"limit": 5000}).status_code == 422

    # Missing asset -> 404
    assert api_client.get("/assets/NOPE-999/telemetry").status_code == 404


@pytest.mark.integration
def test_alerts_endpoints_filtering_and_status_update(api_client: TestClient) -> None:
    active_resp = api_client.get("/alerts/active", params={"limit": 20})
    assert active_resp.status_code == 200
    active_data = active_resp.json()
    assert active_data["total"] >= 1
    assert all(a["status"] == "open" for a in active_data["items"])

    all_resp = api_client.get("/alerts", params={"severity": "critical", "limit": 20})
    assert all_resp.status_code == 200
    assert all(a["severity"] == "critical" for a in all_resp.json()["items"])

    # Acknowledge one real alert and immediately restore it to open
    sample_alert_id = active_data["items"][0]["alert_id"]
    ack_resp = api_client.patch(f"/alerts/{sample_alert_id}", json={"status": "acknowledged"})
    assert ack_resp.status_code == 200
    assert ack_resp.json()["status"] == "acknowledged"

    restore_resp = api_client.patch(f"/alerts/{sample_alert_id}", json={"status": "open"})
    assert restore_resp.status_code == 200
    assert restore_resp.json()["status"] == "open"

    # Unknown UUID -> 404
    assert (
        api_client.patch(f"/alerts/{uuid.uuid4()}", json={"status": "resolved"}).status_code == 404
    )


@pytest.mark.integration
def test_metrics_and_dlq_return_real_database_data(api_client: TestClient) -> None:
    metrics_resp = api_client.get("/metrics")
    assert metrics_resp.status_code == 200
    m = metrics_resp.json()
    assert m["total_assets"] >= 100
    assert m["total_telemetry_rows"] >= 1
    assert m["total_alerts"] >= 1
    assert m["total_dlq_events"] >= 1
    assert m["avg_grid_frequency_hz"] is not None
    assert 48.0 <= m["avg_grid_frequency_hz"] <= 52.0

    dlq_resp = api_client.get("/dlq", params={"limit": 10})
    assert dlq_resp.status_code == 200
    dlq_data = dlq_resp.json()
    assert dlq_data["total"] >= 1
    assert len(dlq_data["items"]) >= 1
    assert dlq_data["items"][0]["error_message"]


@pytest.mark.integration
def test_sse_live_stream_delivers_snapshot_telemetry_and_alert(api_client: TestClient) -> None:
    """Verify /stream/live pushes real newly inserted telemetry and alerts over SSE."""
    sse_asset_id = "TWI-950"
    event_id = uuid.uuid4()
    alert_id = uuid.uuid4()

    with Database() as db:
        repo = GridPulseRepository(db)
        repo.upsert_assets(
            [
                AssetMetadata(
                    asset_id=sse_asset_id,
                    name="SSE Live Stream Test Turbine",
                    asset_type=AssetType.WIND_TURBINE,
                    region="eu-north",
                    rated_capacity_mw=5.0,
                    latitude=55.6,
                    longitude=12.5,
                )
            ]
        )

    snapshot_ready = threading.Event()

    def _insert_live_records() -> None:
        if not snapshot_ready.wait(timeout=5.0):
            return
        evt = TelemetryEvent(
            event_id=event_id,
            asset_id=sse_asset_id,
            asset_type=AssetType.WIND_TURBINE,
            event_timestamp=datetime.now(tz=UTC),
            power_output_mw=4.1,
            voltage_kv=33.0,
            grid_frequency_hz=49.11,
            temperature_c=55.0,
            wind_speed_mps=11.0,
        )
        alert = AlertEvent(
            alert_id=alert_id,
            event_id=event_id,
            asset_id=sse_asset_id,
            rule_name="grid_frequency_drift",
            severity=AlertSeverity.CRITICAL,
            metric_name="grid_frequency_hz",
            metric_value=49.11,
            threshold_value=49.5,
            message="SSE test critical under-frequency",
        )
        with Database() as db:
            GridPulseRepository(db).persist_batch(
                telemetry_records=[TelemetryWriteRecord(event=evt)],
                alerts=[alert],
                dlq_events=[],
                known_asset_ids={sse_asset_id},
            )

    writer = threading.Thread(target=_insert_live_records, daemon=True)
    received: list[tuple[str, dict[str, object]]] = []

    try:
        writer.start()
        with api_client.stream(
            "GET",
            "/stream/live",
            params={"asset_id": sse_asset_id, "poll_interval_ms": 200, "max_events": 15},
        ) as response:
            assert response.status_code == 200
            assert "text/event-stream" in response.headers["content-type"]

            current_event = ""
            for line in response.iter_lines():
                if line.startswith("event: "):
                    current_event = line.removeprefix("event: ").strip()
                elif line.startswith("data: "):
                    payload = json.loads(line.removeprefix("data: "))
                    received.append((current_event, payload))
                    if current_event == "snapshot":
                        snapshot_ready.set()
                    seen_names = {name for name, _ in received}
                    if {"snapshot", "telemetry", "alert"}.issubset(seen_names):
                        break

        writer.join(timeout=5.0)
        event_names = [name for name, _ in received]
        assert "snapshot" in event_names
        assert "telemetry" in event_names
        assert "alert" in event_names

        tel_payload = next(p for n, p in received if n == "telemetry")
        alert_payload = next(p for n, p in received if n == "alert")
        assert tel_payload["event_id"] == str(event_id)
        assert alert_payload["alert_id"] == str(alert_id)
    finally:
        with Database() as db, db.connection() as conn, conn.cursor() as cur:
            cur.execute("DELETE FROM assets WHERE asset_id = %s", (sse_asset_id,))
            conn.commit()
