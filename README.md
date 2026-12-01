# GridPulse

[![GridPulse CI](https://github.com/aditi789soni/GridPulse/actions/workflows/ci.yml/badge.svg)](https://github.com/aditi789soni/GridPulse/actions/workflows/ci.yml)
![Python 3.12+](https://img.shields.io/badge/Python-3.12%2B-3776AB?logo=python&logoColor=white)
![Apache Kafka KRaft](https://img.shields.io/badge/Apache%20Kafka-3.9%20KRaft-231F20?logo=apachekafka&logoColor=white)
![PostgreSQL 16](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-REST%20%2B%20SSE-009688?logo=fastapi&logoColor=white)
![Docker Compose](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![Kubernetes](https://img.shields.io/badge/Kubernetes-Live%20Verified-326CE5?logo=kubernetes&logoColor=white)
![Tests](https://img.shields.io/badge/Tests-55%20Passed%20(48%20Pytest%20%2B%207%20JS)-22C55E)

**Real-Time Renewable Energy Grid Telemetry Ingestion & Autonomous Battery Orchestration Platform**

GridPulse is an end-to-end event-driven telemetry and closed-loop control platform built for a **50 Hz synchronous renewable energy grid**. It simulates **100 renewable assets** (40 wind turbines, 40 solar inverters, 20 battery energy storage systems) streaming live readings every second through **Apache Kafka (KRaft mode)** into a fault-tolerant **Python ingestion & orchestration engine** with Pydantic schema validation, Dead-Letter Queue (DLQ) quarantine, real-time anomaly detection, **closed-loop autonomous BESS dispatch**, and atomic **PostgreSQL** persistence — exposed via a **FastAPI** REST + **Server-Sent Events (SSE)** backend and a responsive live **SCADA Control-Room Dashboard**.

<p align="center">
  <img src="docs/screenshots/dashboard-overview.png" alt="GridPulse Real-Time SCADA Control-Room Dashboard" width="100%" />
</p>

---

## Live Screenshots & Closed-Loop Self-Healing Demo

### 1. Closed-Loop Autonomous Battery Orchestration (BESS Auto-Dispatch)
When fleet grid frequency drops below `49.5 Hz` (tested live via **`⚡ Test Dip (49.3 Hz)`**), `BatteryOrchestrator` automatically selects up to 6 healthy batteries (`SoC > 30%`, highest charge first) and publishes real `DispatchCommand` events onto Kafka topic **`grid.commands`**. The simulator consumes `grid.commands` live, ramps BESS output (`+46 MW` surge), and stabilizes frequency back to `~50.00 Hz` in **~1.5 seconds** (and switches to `CHARGE` mode above `50.5 Hz` to absorb surplus power).

<p align="center">
  <img src="docs/screenshots/bess-autonomous-healing.png" alt="Closed-Loop Autonomous BESS Dispatch healing a 49.3 Hz grid frequency dip back to 50.00 Hz" width="100%" />
</p>

### 2. Asset Fleet Drill-Down Drawer & Interactive OpenAPI Docs
Clicking any of the 100 assets opens a slide-over telemetry drawer with real-time HTML5 Canvas history charts, open asset alerts, and recent PostgreSQL readings. All REST & SSE endpoints are documented interactively at `/docs`.

| Live Asset Telemetry Drill-Down (`BESS-001`) | Interactive FastAPI Swagger UI (`/docs`) |
| :---: | :---: |
| ![Asset Detail Drawer](docs/screenshots/asset-drilldown-drawer.png) | ![FastAPI Swagger UI](docs/screenshots/swagger-api-docs.png) |

---

## Architecture Overview

```mermaid
flowchart LR
    SIM["100-Asset Simulator\n(Python · 100 msg/s · 50 Hz\n+ Listens to grid.commands)"] -->|Keyed by asset_id| RAW[("Apache Kafka (KRaft)\ngrid.telemetry.raw\n6 Partitions")]
    RAW -->|Manual Offset Commit| ING["Ingestion & BESS Orchestrator\n(Pydantic Validation +\n50 Hz Anomaly & Dispatch Rules)"]

    ING -->|Malformed Payload| DLQ[("Kafka Topic:\ngrid.telemetry.dlq\n3 Partitions")]
    ING -->|Anomaly Detected| ALT[("Kafka Topic:\ngrid.alerts\n3 Partitions")]
    ING -->|Auto-Dispatch BESS\nfreq < 49.5 or > 50.5 Hz| CMD[("Kafka Topic:\ngrid.commands\n3 Partitions")]
    CMD -->|Closed-Loop Execution| SIM

    ING -->|Atomic Batch Txn\nON CONFLICT DO NOTHING| PG[("PostgreSQL 16\nassets / telemetry / alerts /\ndlq_events / dispatch_commands")]
    PG -->|Indexed LATERAL Queries| API["FastAPI Backend\nREST + /stream/live SSE\n+ OpenAPI /docs"]
    API -->|Live SSE + Controls| UI["Control-Room Dashboard\nHTML5 Canvas Charts\nAsset Table + Dispatch Feed"]
```

### Key Engineering Highlights
- **Closed-Loop Autonomous BESS Orchestration**: Monitors live fleet frequency (`49.5–50.5 Hz`), automatically dispatches healthy BESS reserves (`DISCHARGE` on under-frequency, `CHARGE` on over-frequency) with a 10-second anti-oscillation cooldown over Kafka topic `grid.commands`, persists an audit log in `dispatch_commands`, and proves closed-loop grid stabilization inside the simulator.
- **Apache Kafka in KRaft Mode (Zero ZooKeeper)**: Explicit topic management (`KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`) across 4 topics (`grid.telemetry.raw` with 6 partitions keyed by `asset_id` for per-asset ordering, plus `grid.telemetry.dlq`, `grid.alerts`, and `grid.commands`).
- **Zero-Data-Loss Ingestion Semantics**: Manual Kafka offset commits (`enable.auto.commit=False`) happen **only after** downstream DLQ/alert/command Kafka flushes and atomic PostgreSQL batch transactions commit.
- **End-to-End Idempotency**: Duplicate Kafka deliveries are safely absorbed via `ON CONFLICT (event_id) DO NOTHING` on `telemetry`, deterministic UUIDv5 `(event_id, rule_name)` keys on `alerts`, and deterministic UUIDv5 `(topic, partition, offset)` keys on `dlq_events`.
- **50 Hz Physics-Aware Anomaly Detection**: Detects `grid_frequency_drift` (outside `49.5–50.5 Hz`), `over_temperature` (`> 85 °C`), `voltage_sag` (`< 30 kV`), `sudden_power_drop` (wind/solar resource-aware so calm wind never creates false alarms), and `battery_low_soc` (`< 15%`).
- **Low-Latency Indexed Read Path**: PostgreSQL composite indexes (`idx_telemetry_asset_time`, `idx_telemetry_ingested_at`, `idx_alerts_asset_status`, `idx_dispatch_commands_issued`) paired with `LEFT JOIN LATERAL ... LIMIT 1` serve live 100-asset views in under `10 ms` under continuous ingestion load.
- **Zero-CDN SCADA Dashboard**: High-DPI HTML5 Canvas charts, debounced search/filters, slide-over asset drill-down drawer, interactive alert `Ack`/`Resolve` actions, disturbance test triggers, and `requestAnimationFrame`-coalesced SSE updates.

---

## Quick Start (Full System with Docker Compose)

### Prerequisites
- Docker Desktop (or Docker Engine + Compose v2)
- Optional for local development/tests: Python 3.11+ and Node.js 20+

### 1. Clone & Configure Environment Variables
```powershell
git clone https://github.com/aditi789soni/GridPulse.git
cd GridPulse
Copy-Item .env.example .env
# Edit .env and replace CHANGE_ME_LOCAL_DEV_PASSWORD with a strong local password
```

### 2. Build & Start All 6 Services
```powershell
# Linux / macOS / standard Windows folders:
docker compose up -d --build --wait

# Windows inside OneDrive folders (avoids BuildKit ReparsePoint issue):
$env:DOCKER_BUILDKIT='0'; $env:COMPOSE_BAKE='false'; docker compose build
docker compose up -d --wait
```

This automatically starts:
1. `gridpulse-kafka` — Apache Kafka 3.9 (KRaft mode, port `9092`, persistent volume `kafka_data`)
2. `gridpulse-postgres` — PostgreSQL 16 (port `5432`, auto-initializes 5 tables, persistent volume `postgres_data`)
3. `gridpulse-kafka-init` — One-shot topic initializer creating `grid.telemetry.raw`, `grid.telemetry.dlq`, `grid.alerts`, and `grid.commands`
4. `gridpulse-ingestion` — Real-time Kafka consumer, Pydantic validator, anomaly detector, BESS orchestrator, and PostgreSQL sink
5. `gridpulse-simulator` — 100 renewable assets streaming 100 messages/second and obeying live `grid.commands`
6. `gridpulse-api` — FastAPI REST + SSE + Live Control-Room Dashboard (port `8000`)

### 3. Open the Live Control Room
- **Live SCADA Dashboard**: `http://127.0.0.1:8000/` (click **`⚡ Test Dip (49.3 Hz)`** or **`⚡ Test Spike (50.7 Hz)`** to watch autonomous battery dispatch heal the grid live!)
- **Interactive Swagger API Docs**: `http://127.0.0.1:8000/docs`
- **Live Health Endpoint**: `http://127.0.0.1:8000/health`

### 4. Stop Safely (Preserving Data Volumes)
```powershell
docker compose down
# Add -v only if you want to wipe persistent PostgreSQL and Kafka volumes
```

---

## Configuration Reference (`.env`)

All secrets and runtime knobs are injected via environment variables — never hardcoded in source code or manifests. See [`.env.example`](.env.example):

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `POSTGRES_PASSWORD` | *(required)* | PostgreSQL password (must be set in `.env` or secret store) |
| `POSTGRES_HOST` / `POSTGRES_PORT` / `POSTGRES_DB` / `POSTGRES_USER` | `localhost` / `5432` / `gridpulse` / `gridpulse` | Database connection settings |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` (`kafka:29092` in Docker) | Kafka KRaft broker address |
| `KAFKA_TELEMETRY_TOPIC` / `KAFKA_DLQ_TOPIC` / `KAFKA_ALERTS_TOPIC` / `KAFKA_COMMANDS_TOPIC` | `grid.telemetry.raw` / `grid.telemetry.dlq` / `grid.alerts` / `grid.commands` | Kafka topic names |
| `GRID_NOMINAL_FREQUENCY_HZ` | `50.0` | Nominal synchronous grid frequency (Hz) |
| `SIMULATOR_ASSET_COUNT` / `SIMULATOR_INTERVAL_SECONDS` | `100` / `1.0` | Fleet size and telemetry cadence |
| `SIMULATOR_ANOMALY_RATE` / `SIMULATOR_MALFORMED_RATE` / `SIMULATOR_GRID_EVENT_PROBABILITY` | `0.03` / `0.01` / `0.02` | Configurable anomaly, DLQ fault, and periodic grid-disturbance rates |
| `API_CORS_ORIGINS` | `http://localhost:8000,http://127.0.0.1:8000` | Allowed CORS origins |

---

## REST & Real-Time Streaming APIs

| Method & Endpoint | Description |
| :--- | :--- |
| `GET /health` | Live PostgreSQL (`SELECT 1`) and Kafka broker connectivity probe (`200` / `503`) |
| `GET /assets` | Paginated asset list with latest telemetry & open alert count (`asset_type`, `region`, `status`, `search`) |
| `GET /assets/{asset_id}` | Detailed asset metadata, latest telemetry snapshot, and open alert count |
| `GET /assets/{asset_id}/telemetry` | Paginated time-series telemetry history (`start_time`, `end_time`, `limit`, `offset`) |
| `GET /alerts/active` | Active (`open`) anomaly alerts filterable by `severity`, `rule_name`, `asset_id` |
| `GET /alerts` | Full anomaly alert history (`status`, `severity`, `rule_name`, `asset_id`, `start_time`, `end_time`) |
| `PATCH /alerts/{alert_id}` | Update alert status (`open`, `acknowledged`, `resolved`) |
| `GET /dlq` | Paginated Dead-Letter Queue rejection audit log with exact Pydantic error messages |
| `GET /commands` | Paginated autonomous BESS dispatch commands issued to stabilize 50 Hz grid frequency |
| `POST /orchestration/disturbance` | Inject a controlled frequency dip/spike (`delta_hz`) to test closed-loop BESS stabilization live |
| `GET /metrics` | Live grid totals (MW by wind/solar/BESS, 50 Hz frequency stats, alerts, DLQ, dispatch counts, latency) |
| `GET /stream/live` | Server-Sent Events (SSE) stream pushing `snapshot`, live `telemetry`, `alert`, `command`, and `heartbeat` frames |

---

## Local Development & Running Tests

```powershell
# Create virtual environment and install editable package + dev tools
python -m venv .venv
.venv\Scripts\pip.exe install -e ".[dev]"

# Run all 48 Python unit + live Kafka/PostgreSQL/FastAPI/Closed-Loop integration tests
.venv\Scripts\pytest.exe -v

# Run all 7 frontend JavaScript unit tests
node --test tests/frontend/dashboard.test.mjs

# Run Ruff code quality linter
.venv\Scripts\ruff.exe check src tests scripts

# Run the real performance benchmark against the running Docker stack
.venv\Scripts\python.exe scripts/benchmark.py
```

---

## Measured Performance Benchmarks

All numbers below were **measured directly** using [`scripts/benchmark.py`](scripts/benchmark.py) on a single developer workstation (**Windows 11, 8 CPU cores, Docker Desktop WSL 2, Python 3.14.3 host + Dockerized 6-service stack running concurrently at 100 msg/s**). Nothing is estimated or extrapolated.

### Streaming & Ingestion Pipeline
| Benchmark | Measured Result |
| :--- | :--- |
| Kafka burst publish (`1,000` validated messages, `acks=all`, `lz4`) | **1,752.84 msg/s** (`0.5705 s`, `0` errors) |
| Steady-state 100-asset 1 Hz simulator (`500` messages / `5.011 s`) | **99.78 msg/s** (`0` delivery errors) |
| Ingestion catch-up throughput (`1,000` msgs -> validate + anomaly + DLQ/alerts + Postgres) | **411.96 msg/s** (`2.427 s`) |
| Worker batch processing latency (avg / p50 / p95 / p99) | **218.71 / 224.03 / 296.60 / 299.87 ms** |
| Live simultaneous E2E latency (asset emission -> Kafka -> ingestion -> Postgres) | **avg 405.07 ms / p50 300.39 ms / p95 789.93 ms** |
| Closed-loop BESS self-healing (`-0.72 Hz` injected dip -> 6 BESS auto-dispatched -> healed) | **`49.3378 Hz -> 49.9867 Hz` in `~1.5 s`** (`+46 MW` BESS surge) |

### Containerized FastAPI & Dashboard HTTP Latency (`20` iterations each under live 100 msg/s load)
| Endpoint | Min (ms) | Avg (ms) | p50 (ms) | p95 (ms) |
| :--- | ---: | ---: | ---: | ---: |
| `GET /` (Dashboard HTML) | `3.54` | `5.55` | `4.47` | `5.05` |
| `GET /health` *(live Postgres + Kafka probe)* | `60.88` | `65.43` | `63.34` | `73.67` |
| `GET /metrics` *(100-asset live aggregation)* | `7.52` | `9.39` | `8.88` | `11.59` |
| `GET /assets?limit=50` | `6.48` | `7.88` | `7.94` | `9.07` |
| `GET /assets/WIND-001` | `4.56` | `5.32` | `5.32` | `6.62` |
| `GET /assets/WIND-001/telemetry?limit=50` | `6.11` | `7.78` | `7.68` | `10.22` |
| `GET /alerts/active?limit=50` | `5.35` | `6.45` | `6.64` | `7.38` |
| `GET /dlq?limit=20` | `4.73` | `5.91` | `5.93` | `7.59` |
| `GET /stream/live` (SSE `15` live events) | — | **`321.65 ms` total** (`1` snapshot + `14` live telemetry) | — | — |

---

## Kubernetes Deployment (`infra/k8s/`)

Production-structured manifests are provided in [`infra/k8s/`](infra/k8s/) with readiness/liveness probes, resource requests/limits, non-root `securityContext`, `ConfigMap`, `Secret` template, `StatefulSet` persistent volumes, a bootstrap `Job`, horizontal ingestion replicas (`2`), and an API `HorizontalPodAutoscaler` (`2–6` replicas):

```bash
# 1. Build and load/push tagged images (matching infra/k8s/*.yaml tags)
docker build -f infra/docker/Dockerfile --target kafka-init -t gridpulse/kafka-init:0.1.0 .
docker build -f infra/docker/Dockerfile --target ingestion  -t gridpulse/ingestion:0.1.0 .
docker build -f infra/docker/Dockerfile --target simulator  -t gridpulse/simulator:0.1.0 .
docker build -f infra/docker/Dockerfile --target api        -t gridpulse/api:0.1.0 .

# 2. Apply namespace, ConfigMap, and create real Secret (never commit real secrets)
kubectl apply -f infra/k8s/00-namespace.yaml
kubectl apply -f infra/k8s/01-configmap.yaml
kubectl -n gridpulse create secret generic gridpulse-secrets \
  --from-literal=POSTGRES_PASSWORD='<your-strong-password>'

# 3. Deploy PostgreSQL, Kafka KRaft, bootstrap job, and application services
kubectl apply -f infra/k8s/03-postgres.yaml -f infra/k8s/04-kafka.yaml
kubectl -n gridpulse rollout status statefulset/postgres statefulset/kafka
kubectl apply -f infra/k8s/05-bootstrap-job.yaml
kubectl -n gridpulse wait --for=condition=complete job/gridpulse-bootstrap --timeout=120s
kubectl apply -f infra/k8s/06-ingestion.yaml -f infra/k8s/07-simulator.yaml -f infra/k8s/08-api.yaml

# 4. Port-forward the API & Dashboard locally
kubectl -n gridpulse port-forward svc/gridpulse-api 8000:80
```

---

## Verification Scope & Honest Limitations

| Component | Status | Notes |
| :--- | :--- | :--- |
| Full 6-service Docker Compose stack | **Live-verified** | Built and booted cleanly; persistent volumes, health checks, closed-loop BESS healing, and containerized live dashboard verified |
| Python backend + live Kafka/Postgres/API/SSE/Orchestration tests | **Live-verified** | `48 passed` in `pytest`, `0` skipped, `0` mocked infrastructure |
| Frontend JavaScript tests & Ruff linting | **Live-verified** | `7 passed` in `node --test`, `All checks passed!` in `ruff` |
| Performance benchmark (`scripts/benchmark.py`) | **Live-verified** | Executed against live containers; all reported numbers are actual measurements |
| Kubernetes deployment (`infra/k8s/`) | **Live-verified (local K8s v1.36.1)** | All 8 pods rolled out with `0` restarts (`postgres-0` & `kafka-0` StatefulSets with 10Gi PVCs, bootstrap `Job` Complete, `2` ingestion + `2` API replicas + HPA); live `/health`, `/`, `~100 msg/s` ingestion, and closed-loop BESS healing (`49.3215 Hz -> 49.9888 Hz`) verified via `kubectl port-forward` |
| GitHub Actions CI (`.github/workflows/ci.yml`) | **Live-verified (passing)** | Runs Ruff, 30 Python unit tests, 7 JS tests, full 48-test live Kafka/PostgreSQL integration suite, and Docker builds on every push |
