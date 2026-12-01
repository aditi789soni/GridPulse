"""Verify live FastAPI endpoints + SSE stream and measure real HTTP response times."""

import argparse
import json
import logging
import subprocess
import sys
import time

import httpx

from gridpulse.common.logging import configure_logging

logger = logging.getLogger("gridpulse.scripts.verify_api")


def _percentile(values: list[float], pct: float) -> float:
    ordered = sorted(values)
    idx = round((pct / 100.0) * (len(ordered) - 1))
    return round(ordered[max(0, min(len(ordered) - 1, idx))], 2)


def benchmark_endpoints(base_url: str, iterations: int = 10) -> dict[str, object]:
    """Hit all real REST endpoints repeatedly over HTTP and measure observed latencies."""
    endpoints = [
        ("GET /health", "/health", {}),
        ("GET /assets (page 50)", "/assets", {"limit": 50, "offset": 0}),
        ("GET /assets/WIND-001", "/assets/WIND-001", {}),
        ("GET /assets/WIND-001/telemetry", "/assets/WIND-001/telemetry", {"limit": 50}),
        ("GET /alerts/active", "/alerts/active", {"limit": 50}),
        ("GET /alerts (critical)", "/alerts", {"severity": "critical", "limit": 50}),
        ("GET /dlq", "/dlq", {"limit": 20}),
        ("GET /metrics", "/metrics", {}),
    ]

    timing_report: dict[str, dict[str, object]] = {}
    sample_metrics: dict[str, object] = {}

    with httpx.Client(base_url=base_url, timeout=10.0) as client:
        for label, path, params in endpoints:
            latencies_ms: list[float] = []
            last_status = 0
            last_body: dict[str, object] = {}

            for _ in range(iterations):
                t0 = time.perf_counter()
                resp = client.get(path, params=params)
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                latencies_ms.append(elapsed_ms)
                last_status = resp.status_code
                assert resp.status_code == 200, f"{label} returned {resp.status_code}: {resp.text}"
                last_body = resp.json()

            if path == "/metrics":
                sample_metrics = last_body

            timing_report[label] = {
                "status": last_status,
                "iterations": iterations,
                "min_ms": round(min(latencies_ms), 2),
                "avg_ms": round(sum(latencies_ms) / len(latencies_ms), 2),
                "p50_ms": _percentile(latencies_ms, 50),
                "p95_ms": _percentile(latencies_ms, 95),
                "max_ms": round(max(latencies_ms), 2),
            }

        # Verify live SSE stream while simulator + ingestion are streaming
        sse_events: dict[str, int] = {}
        sse_start = time.perf_counter()
        with client.stream(
            "GET",
            "/stream/live",
            params={"poll_interval_ms": 300, "max_events": 15},
            timeout=15.0,
        ) as stream_resp:
            assert stream_resp.status_code == 200
            current_event = ""
            for line in stream_resp.iter_lines():
                if line.startswith("event: "):
                    current_event = line.removeprefix("event: ").strip()
                elif line.startswith("data: "):
                    json.loads(line.removeprefix("data: "))
                    sse_events[current_event] = sse_events.get(current_event, 0) + 1
        sse_elapsed_ms = round((time.perf_counter() - sse_start) * 1000.0, 2)

    return {
        "base_url": base_url,
        "endpoint_latencies_ms": timing_report,
        "live_sse_verification": {
            "events_received": sse_events,
            "total_events": sum(sse_events.values()),
            "stream_duration_ms": sse_elapsed_ms,
        },
        "live_metrics_snapshot": sample_metrics,
    }


def _wait_for_api(base_url: str, timeout_seconds: float = 15.0) -> None:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        try:
            resp = httpx.get(f"{base_url}/health", timeout=2.0)
            if resp.status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.3)
    raise TimeoutError(f"FastAPI server at {base_url} did not become healthy within {timeout_seconds}s")


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify live GridPulse FastAPI server and SSE.")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--iterations", type=int, default=10)
    parser.add_argument(
        "--with-live-stack",
        action="store_true",
        help="Start simulator, ingestion worker, and Uvicorn API concurrently for live testing",
    )
    args = parser.parse_args()

    configure_logging("INFO")
    procs: list[subprocess.Popen[bytes]] = []

    try:
        if args.with_live_stack:
            py = sys.executable
            procs.append(
                subprocess.Popen(
                    [py, "-m", "gridpulse.api", "--host", "127.0.0.1", "--port", "8000", "--log-level", "WARNING"]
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
            _wait_for_api(args.base_url)
            # Let the live stream flow for 2 seconds before measuring API under active load
            time.sleep(2.0)

        report = benchmark_endpoints(args.base_url, iterations=args.iterations)
        logger.info("Phase 5 live API verification report", extra=report)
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
