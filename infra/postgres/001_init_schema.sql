-- GridPulse PostgreSQL Schema Initialization
-- Idempotent DDL safe to execute on fresh database startup or re-runs.

CREATE TABLE IF NOT EXISTS assets (
    asset_id VARCHAR(32) PRIMARY KEY,
    name VARCHAR(128) NOT NULL,
    asset_type VARCHAR(32) NOT NULL
        CHECK (asset_type IN ('wind_turbine', 'solar_inverter', 'battery_storage')),
    region VARCHAR(64) NOT NULL,
    rated_capacity_mw DOUBLE PRECISION NOT NULL CHECK (rated_capacity_mw > 0),
    latitude DOUBLE PRECISION NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    longitude DOUBLE PRECISION NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    status VARCHAR(32) NOT NULL DEFAULT 'online'
        CHECK (status IN ('online', 'degraded', 'offline', 'maintenance')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS telemetry (
    id BIGSERIAL PRIMARY KEY,
    event_id UUID NOT NULL UNIQUE,
    asset_id VARCHAR(32) NOT NULL REFERENCES assets(asset_id) ON DELETE CASCADE,
    event_timestamp TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    power_output_mw DOUBLE PRECISION NOT NULL,
    voltage_kv DOUBLE PRECISION NOT NULL,
    grid_frequency_hz DOUBLE PRECISION NOT NULL,
    temperature_c DOUBLE PRECISION NOT NULL,
    state_of_charge_pct DOUBLE PRECISION,
    wind_speed_mps DOUBLE PRECISION,
    irradiance_wm2 DOUBLE PRECISION,
    kafka_partition INTEGER,
    kafka_offset BIGINT
);

CREATE INDEX IF NOT EXISTS idx_telemetry_asset_time
    ON telemetry (asset_id, event_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_telemetry_event_time
    ON telemetry (event_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_telemetry_ingested_at
    ON telemetry (ingested_at DESC);

CREATE TABLE IF NOT EXISTS alerts (
    id BIGSERIAL PRIMARY KEY,
    alert_id UUID NOT NULL UNIQUE,
    event_id UUID,
    asset_id VARCHAR(32) NOT NULL REFERENCES assets(asset_id) ON DELETE CASCADE,
    rule_name VARCHAR(64) NOT NULL,
    severity VARCHAR(16) NOT NULL CHECK (severity IN ('warning', 'critical')),
    metric_name VARCHAR(64) NOT NULL,
    metric_value DOUBLE PRECISION NOT NULL,
    threshold_value DOUBLE PRECISION NOT NULL,
    message TEXT NOT NULL,
    status VARCHAR(16) NOT NULL DEFAULT 'open'
        CHECK (status IN ('open', 'acknowledged', 'resolved')),
    detected_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    resolved_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_alerts_status_detected
    ON alerts (status, detected_at DESC);

CREATE INDEX IF NOT EXISTS idx_alerts_asset_detected
    ON alerts (asset_id, detected_at DESC);

CREATE INDEX IF NOT EXISTS idx_alerts_asset_status
    ON alerts (asset_id, status);

CREATE TABLE IF NOT EXISTS dlq_events (
    id BIGSERIAL PRIMARY KEY,
    dlq_id UUID NOT NULL UNIQUE,
    source_topic VARCHAR(128) NOT NULL,
    kafka_partition INTEGER,
    kafka_offset BIGINT,
    raw_key TEXT,
    raw_payload TEXT NOT NULL,
    error_type VARCHAR(128) NOT NULL,
    error_message TEXT NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_dlq_received_at
    ON dlq_events (received_at DESC);

CREATE TABLE IF NOT EXISTS dispatch_commands (
    id BIGSERIAL PRIMARY KEY,
    command_id UUID NOT NULL UNIQUE,
    asset_id VARCHAR(32) NOT NULL REFERENCES assets(asset_id) ON DELETE CASCADE,
    action VARCHAR(32) NOT NULL CHECK (action IN ('discharge', 'charge', 'standby')),
    target_power_mw DOUBLE PRECISION NOT NULL,
    reason TEXT NOT NULL,
    trigger_frequency_hz DOUBLE PRECISION NOT NULL,
    duration_seconds INTEGER NOT NULL CHECK (duration_seconds > 0),
    status VARCHAR(24) NOT NULL DEFAULT 'dispatched'
        CHECK (status IN ('dispatched', 'acknowledged', 'completed', 'expired')),
    issued_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    executed_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_dispatch_commands_issued
    ON dispatch_commands (issued_at DESC);

CREATE INDEX IF NOT EXISTS idx_dispatch_commands_asset
    ON dispatch_commands (asset_id, issued_at DESC);
