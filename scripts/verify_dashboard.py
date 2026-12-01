"""Verify live GridPulse dashboard + APIs + SSE while simulator and ingestion run."""

import argparse
import json
import logging
import subprocess
import sys
import time

import httpx

from gridpulse.common.logging import configure_logging

logger = logging.getLogger("gridpulse.scripts.verify_dashboard")


def _wait_for_health(base_url: str, timeout_seconds: float = 15.0) -> None:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        try:
            r = httpx.get(f"{base_url}/health", timeout=2.0)
            if r.status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.3)
    raise TimeoutError(f"Dashboard server at {base_url} did not become healthy in time")


def verify_live_dashboard(base_url: str) -> dict[str, object]:
    with httpx.Client(base_url=base_url, timeout=10.0) as client:
        # 1. Verify HTML & static bundle
        html_resp = client.get("/")
        assert html_resp.status_code == 200 and "GridPulse" in html_resp.text
        for asset in (
            "/static/css/dashboard.css",
            "/static/js/state.js",
            "/static/js/charts.js",
            "/static/js/app.js",
        ):
            r = client.get(asset)
            assert r.status_code == 200, f"Static asset failed: {asset}"

        # 2. Capture initial live /metrics
        m1 = client.get("/metrics").json()

        # 3. Stream live SSE events directly as simulator + ingestion run
        sse_counts: dict[str, int] = {}
        sample_telemetry_asset = None
        with client.stream(
            "GET",
            "/stream/live",
            params={"poll_interval_ms": 300, "max_events": 20},
            timeout=15.0,
        ) as stream:
            assert stream.status_code == 200
            current_event = ""
            for line in stream.iter_lines():
                if line.startswith("event: "):
                    current_event = line.removeprefix("event: ").strip()
                elif line.startswith("data: "):
                    payload = json.loads(line.removeprefix("data: "))
                    sse_counts[current_event] = sse_counts.get(current_event, 0) + 1
                    if current_event == "telemetry" and sample_telemetry_asset is None:
                        sample_telemetry_asset = payload["asset_id"]

        # 4. Capture updated /metrics to confirm live DB growth
        m2 = client.get("/metrics").json()
        delta_rows = int(m2["total_telemetry_rows"]) - int(m1["total_telemetry_rows"])
        assert delta_rows > 0, "Expected telemetry row count to grow during live streaming"

        # 5. Verify asset detail + telemetry history for an asset seen on live SSE
        target_asset = sample_telemetry_asset or "WIND-001"
        asset_detail = client.get(f"/assets/{target_asset}").json()
        asset_history = client.get(f"/assets/{target_asset}/telemetry", params={"limit": 10}).json()
        assert asset_detail["asset_id"] == target_asset
        assert asset_history["total"] >= 1

        return {
            "dashboard_http_status": html_resp.status_code,
            "static_assets_verified": 4,
            "metrics_before_rows": m1["total_telemetry_rows"],
            "metrics_after_rows": m2["total_telemetry_rows"],
            "live_rows_added_during_check": delta_rows,
            "live_power_output_mw": m2["total_power_output_mw"],
            "live_avg_frequency_hz": m2["avg_grid_frequency_hz"],
            "open_alerts": m2["open_alerts"],
            "sse_events_received": sse_counts,
            "inspected_live_asset": target_asset,
            "inspected_asset_history_count": asset_history["total"],
        }


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify live GridPulse dashboard end to end.")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--with-live-stack", action="store_true")
    args = parser.parse_args()

    configure_logging("INFO")
    procs: list[subprocess.Popen[bytes]] = []
    try:
        if args.with_live_stack:
            py = sys.executable
            procs.append(
                subprocess.Popen(
                    [
                        py,
                        "-m",
                        "gridpulse.api",
                        "--host",
                        "127.0.0.1",
                        "--port",
                        "8000",
                        "--log-level",
                        "WARNING",
                    ]
                )
            )
            procs.append(
                subprocess.Popen(
                    [py, "-m", "gridpulse.ingestion", "--duration", "20", "--log-level", "WARNING"]
                )
            )
            procs.append(
                subprocess.Popen(
                    [py, "-m", "gridpulse.simulator", "--duration", "15", "--log-level", "WARNING"]
                )
            )
            _wait_for_health(args.base_url)
            time.sleep(2.0)

        report = verify_live_dashboard(args.base_url)
        logger.info("Phase 6 live dashboard verification report", extra=report)
        return 0
    finally:
        for proc in procs:
            if proc.poll() is None:
                proc.terminate()
        for proc in procs:
            try:
                proc.wait(timeout=8.0)
            except subprocess.TimeoutExpired:
                proc.kill()


if __name__ == "__main__":
    sys.exit(main())
