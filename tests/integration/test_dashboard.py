"""Phase 6 backend integration tests verifying dashboard delivery alongside live APIs."""

import pytest
from fastapi.testclient import TestClient

from gridpulse.api.app import create_app


@pytest.fixture(scope="module")
def dashboard_client() -> TestClient:
    app = create_app()
    with TestClient(app) as client:
        yield client


@pytest.mark.integration
def test_dashboard_html_routes_and_security_headers(dashboard_client: TestClient) -> None:
    for path in ("/", "/dashboard"):
        resp = dashboard_client.get(path)
        assert resp.status_code == 200
        assert "text/html" in resp.headers["content-type"]
        assert resp.headers["X-Content-Type-Options"] == "nosniff"
        assert resp.headers["X-Frame-Options"] == "DENY"

        html = resp.text
        assert "GridPulse" in html
        assert "/static/css/dashboard.css" in html
        assert "/static/js/app.js" in html
        for required_id in (
            'id="kpi-total-assets"',
            'id="kpi-total-mw"',
            'id="power-chart"',
            'id="frequency-chart"',
            'id="assets-tbody"',
            'id="feed-list"',
            'id="asset-drawer"',
        ):
            assert required_id in html


@pytest.mark.integration
def test_dashboard_static_assets_serve_cleanly(dashboard_client: TestClient) -> None:
    static_files = [
        ("/static/css/dashboard.css", "text/css"),
        ("/static/js/state.js", "javascript"),
        ("/static/js/charts.js", "javascript"),
        ("/static/js/app.js", "javascript"),
    ]
    for path, expected_mime in static_files:
        resp = dashboard_client.get(path)
        assert resp.status_code == 200
        assert expected_mime in resp.headers["content-type"].lower()
        assert len(resp.text) > 100


@pytest.mark.integration
def test_existing_apis_remain_functional_with_dashboard_mounted(
    dashboard_client: TestClient,
) -> None:
    assert dashboard_client.get("/health").status_code == 200
    assert dashboard_client.get("/metrics").json()["total_assets"] >= 100
    assert dashboard_client.get("/assets", params={"limit": 5}).status_code == 200
    assert dashboard_client.get("/alerts/active", params={"limit": 5}).status_code == 200
    assert dashboard_client.get("/docs").status_code == 200
