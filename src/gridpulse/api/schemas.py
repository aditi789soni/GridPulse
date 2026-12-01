"""Pydantic v2 request and response models for the GridPulse FastAPI service."""

from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field

from gridpulse.common.schemas import AlertSeverity, AssetStatus, AssetType, DispatchAction


class HealthResponse(BaseModel):
    """Live dependency health status for PostgreSQL and Apache Kafka."""

    status: Literal["healthy", "degraded"]
    service: str = "gridpulse-api"
    version: str
    timestamp: datetime
    postgres_connected: bool
    kafka_connected: bool
    kafka_broker_count: int


class LatestTelemetrySnapshot(BaseModel):
    """Most recent telemetry reading reported by an asset."""

    event_id: UUID
    event_timestamp: datetime
    power_output_mw: float
    voltage_kv: float
    grid_frequency_hz: float
    temperature_c: float
    state_of_charge_pct: float | None = None
    wind_speed_mps: float | None = None
    irradiance_wm2: float | None = None


class AssetResponse(BaseModel):
    """Renewable asset metadata enriched with latest telemetry and open alerts."""

    asset_id: str
    name: str
    asset_type: AssetType
    region: str
    rated_capacity_mw: float
    latitude: float
    longitude: float
    status: AssetStatus
    updated_at: datetime
    open_alerts_count: int = 0
    latest_telemetry: LatestTelemetrySnapshot | None = None


class PaginatedAssetsResponse(BaseModel):
    """Paginated list of renewable energy assets."""

    items: list[AssetResponse]
    total: int
    limit: int
    offset: int


class TelemetryRecordResponse(BaseModel):
    """Single historical telemetry measurement stored in PostgreSQL."""

    id: int
    event_id: UUID
    asset_id: str
    event_timestamp: datetime
    ingested_at: datetime
    power_output_mw: float
    voltage_kv: float
    grid_frequency_hz: float
    temperature_c: float
    state_of_charge_pct: float | None = None
    wind_speed_mps: float | None = None
    irradiance_wm2: float | None = None
    kafka_partition: int | None = None
    kafka_offset: int | None = None


class PaginatedTelemetryResponse(BaseModel):
    """Paginated time-series telemetry response for an asset."""

    asset_id: str
    items: list[TelemetryRecordResponse]
    total: int
    limit: int
    offset: int


class AlertRecordResponse(BaseModel):
    """Single detected anomaly alert stored in PostgreSQL."""

    id: int
    alert_id: UUID
    event_id: UUID | None = None
    asset_id: str
    rule_name: str
    severity: AlertSeverity
    metric_name: str
    metric_value: float
    threshold_value: float
    message: str
    status: Literal["open", "acknowledged", "resolved"]
    detected_at: datetime
    resolved_at: datetime | None = None


class PaginatedAlertsResponse(BaseModel):
    """Paginated anomaly alerts response."""

    items: list[AlertRecordResponse]
    total: int
    limit: int
    offset: int


class AlertStatusUpdateRequest(BaseModel):
    """Payload to acknowledge, resolve, or reopen an alert."""

    status: Literal["open", "acknowledged", "resolved"]


class DLQRecordResponse(BaseModel):
    """Single Dead-Letter Queue rejection audit record."""

    id: int
    dlq_id: UUID
    source_topic: str
    kafka_partition: int | None = None
    kafka_offset: int | None = None
    raw_key: str | None = None
    raw_payload: str
    error_type: str
    error_message: str
    received_at: datetime


class PaginatedDLQResponse(BaseModel):
    """Paginated Dead-Letter Queue audit events."""

    items: list[DLQRecordResponse]
    total: int
    limit: int
    offset: int


class GridMetricsResponse(BaseModel):
    """Live grid-wide electrical, fleet, alert, and ingestion pipeline metrics."""

    timestamp: datetime
    total_assets: int
    online_assets: int
    degraded_assets: int
    offline_assets: int
    maintenance_assets: int
    reporting_assets: int
    total_rated_capacity_mw: float = Field(description="Total installed fleet capacity in MW")
    total_power_output_mw: float = Field(description="Current combined net power output in MW")
    wind_power_mw: float
    solar_power_mw: float
    battery_net_power_mw: float
    avg_grid_frequency_hz: float | None = None
    min_grid_frequency_hz: float | None = None
    max_grid_frequency_hz: float | None = None
    avg_voltage_kv: float | None = None
    avg_temperature_c: float | None = None
    latest_event_timestamp: datetime | None = None
    total_telemetry_rows: int
    telemetry_rows_last_60s: int
    total_alerts: int
    open_alerts: int
    critical_open_alerts: int
    warning_open_alerts: int
    total_dlq_events: int
    total_dispatch_commands: int = 0
    active_dispatch_commands: int = 0
    avg_recent_e2e_latency_ms: float | None = None


class DispatchCommandRecordResponse(BaseModel):
    """Single autonomous BESS dispatch command persisted in PostgreSQL."""

    id: int
    command_id: UUID
    asset_id: str
    action: DispatchAction
    target_power_mw: float
    reason: str
    trigger_frequency_hz: float
    duration_seconds: int
    status: Literal["dispatched", "acknowledged", "completed", "expired"]
    issued_at: datetime
    executed_at: datetime | None = None


class PaginatedCommandsResponse(BaseModel):
    """Paginated autonomous battery orchestration commands."""

    items: list[DispatchCommandRecordResponse]
    total: int
    limit: int
    offset: int


class GridDisturbanceRequest(BaseModel):
    """Operator request to inject a controlled 50 Hz frequency disturbance for testing."""

    delta_hz: float = Field(
        ge=-1.2,
        le=1.2,
        description="Grid frequency shift in Hz (e.g. -0.72 for under-freq, +0.70 for over-freq)",
    )
    reason: str = Field(
        default="Control-room frequency response test",
        min_length=3,
        max_length=300,
    )


class GridDisturbanceResponse(BaseModel):
    """Confirmation that a controlled disturbance command was published to Kafka."""

    command_id: UUID
    topic: str
    delta_hz: float
    reason: str
    issued_at: datetime
