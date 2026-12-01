# Multi-target production Dockerfile for GridPulse Python services
# Builds a shared non-root runtime base once and specializes targets for:
#   - api        (FastAPI REST + SSE + Control-Room Dashboard)
#   - ingestion  (Real-time Kafka consumer, validator, DLQ, anomaly detector, DB sink)
#   - simulator  (100-asset 50 Hz renewable energy Kafka producer)
#   - kafka-init (One-shot idempotent Kafka topic initializer)

FROM python:3.12-slim AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# Create non-root runtime user
RUN groupadd --gid 10001 gridpulse \
    && useradd --uid 10001 --gid 10001 --create-home --shell /usr/sbin/nologin gridpulse

# Install package dependencies first for optimal Docker layer caching
COPY pyproject.toml README.md ./
COPY src ./src
COPY scripts ./scripts
COPY infra/postgres ./infra/postgres

RUN pip install --no-cache-dir . \
    && chown -R gridpulse:gridpulse /app

USER gridpulse

# --- Target: Kafka Topic Initializer ---
FROM base AS kafka-init
CMD ["python", "scripts/init_kafka_topics.py"]

# --- Target: Real-Time Ingestion Engine ---
FROM base AS ingestion
CMD ["python", "-m", "gridpulse.ingestion"]

# --- Target: 100-Asset Renewable Telemetry Simulator ---
FROM base AS simulator
CMD ["python", "-m", "gridpulse.simulator"]

# --- Target: FastAPI Backend & Live Control-Room Dashboard ---
FROM base AS api
EXPOSE 8000
HEALTHCHECK --interval=10s --timeout=5s --start-period=15s --retries=5 \
    CMD ["python", "-c", "import sys, urllib.request; r = urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=3); sys.exit(0 if r.status == 200 else 1)"]
CMD ["python", "-m", "gridpulse.api", "--host", "0.0.0.0", "--port", "8000"]
