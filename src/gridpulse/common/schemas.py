"""Pydantic v2 data contracts shared across GridPulse services."""

from datetime import UTC, datetime
from enum import StrEnum
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


class AssetType(StrEnum):
    """Supported renewable energy asset categories."""

    WIND_TURBINE = "wind_turbine"
    SOLAR_INVERTER = "solar_inverter"
    BATTERY_STORAGE = "battery_storage"


class AssetStatus(StrEnum):
    """Operational lifecycle states for a grid asset."""

    ONLINE = "online"
    DEGRADED = "degraded"
    OFFLINE = "offline"
    MAINTENANCE = "maintenance"


class AlertSeverity(StrEnum):
    """Severity levels for detected grid anomalies."""

    WARNING = "warning"
    CRITICAL = "critical"


class AssetMetadata(BaseModel):
    """Static registry metadata for a renewable energy asset."""

    model_config = ConfigDict(frozen=True)

    asset_id: str = Field(min_length=3, max_length=32, pattern=r"^[A-Z]+-\d{3}$")
    name: str = Field(min_length=2, max_length=128)
    asset_type: AssetType
    region: str = Field(min_length=2, max_length=64)
    rated_capacity_mw: float = Field(gt=0.0, le=500.0)
    latitude: float = Field(ge=-90.0, le=90.0)
    longitude: float = Field(ge=-180.0, le=180.0)
    status: AssetStatus = AssetStatus.ONLINE


class TelemetryEvent(BaseModel):
    """Validated 1 Hz telemetry reading emitted by a renewable energy asset."""

    model_config = ConfigDict(extra="forbid")

    event_id: UUID = Field(default_factory=uuid4)
    asset_id: str = Field(min_length=3, max_length=32, pattern=r"^[A-Z]+-\d{3}$")
    asset_type: AssetType
    event_timestamp: datetime = Field(default_factory=lambda: datetime.now(tz=UTC))

    # Core electrical and thermal telemetry (50 Hz synchronous grid)
    power_output_mw: float = Field(ge=-50.0, le=100.0)
    voltage_kv: float = Field(gt=0.0, le=500.0)
    grid_frequency_hz: float = Field(ge=45.0, le=55.0)
    temperature_c: float = Field(ge=-50.0, le=150.0)

    # Asset-type-specific sensor measurements
    state_of_charge_pct: float | None = Field(default=None, ge=0.0, le=100.0)
    wind_speed_mps: float | None = Field(default=None, ge=0.0, le=80.0)
    irradiance_wm2: float | None = Field(default=None, ge=0.0, le=1500.0)

    @field_validator("event_timestamp")
    @classmethod
    def ensure_timezone_aware_utc(cls, value: datetime) -> datetime:
        """Require timezone-aware timestamps and normalize them to UTC."""
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("event_timestamp must include timezone information")
        return value.astimezone(UTC)

    @model_validator(mode="after")
    def validate_asset_physics(self) -> "TelemetryEvent":
        """Enforce asset-specific telemetry invariants."""
        if self.asset_type == AssetType.WIND_TURBINE:
            if self.wind_speed_mps is None:
                raise ValueError("wind_turbine telemetry must include wind_speed_mps")
            if self.power_output_mw < 0.0:
                raise ValueError("wind_turbine power_output_mw cannot be negative")
        elif self.asset_type == AssetType.SOLAR_INVERTER:
            if self.irradiance_wm2 is None:
                raise ValueError("solar_inverter telemetry must include irradiance_wm2")
            if self.power_output_mw < 0.0:
                raise ValueError("solar_inverter power_output_mw cannot be negative")
        elif (
            self.asset_type == AssetType.BATTERY_STORAGE
            and self.state_of_charge_pct is None
        ):
            raise ValueError("battery_storage telemetry must include state_of_charge_pct")
        return self


class AlertEvent(BaseModel):
    """Anomaly alert emitted when telemetry violates operational thresholds."""

    alert_id: UUID = Field(default_factory=uuid4)
    event_id: UUID | None = None
    asset_id: str = Field(min_length=3, max_length=32)
    rule_name: str = Field(min_length=2, max_length=64)
    severity: AlertSeverity
    metric_name: str = Field(min_length=2, max_length=64)
    metric_value: float
    threshold_value: float
    message: str = Field(min_length=3, max_length=500)
    detected_at: datetime = Field(default_factory=lambda: datetime.now(tz=UTC))


class DLQEvent(BaseModel):
    """Envelope sent to the Dead-Letter Queue when an incoming message fails validation."""

    dlq_id: UUID = Field(default_factory=uuid4)
    source_topic: str
    kafka_partition: int | None = None
    kafka_offset: int | None = None
    raw_key: str | None = None
    raw_payload: str
    error_type: str
    error_message: str
    received_at: datetime = Field(default_factory=lambda: datetime.now(tz=UTC))


class DispatchAction(StrEnum):
    """Autonomous battery dispatch command modes."""

    DISCHARGE = "discharge"
    CHARGE = "charge"
    STANDBY = "standby"


class DispatchCommand(BaseModel):
    """Closed-loop orchestration command sent via Kafka grid.commands to BESS assets."""

    command_type: str = Field(default="bess_dispatch")
    command_id: UUID = Field(default_factory=uuid4)
    asset_id: str = Field(min_length=3, max_length=32, pattern=r"^[A-Z]+-\d{3}$")
    action: DispatchAction
    target_power_mw: float = Field(ge=-50.0, le=50.0)
    reason: str = Field(min_length=3, max_length=500)
    trigger_frequency_hz: float = Field(ge=45.0, le=55.0)
    duration_seconds: int = Field(default=12, ge=1, le=300)
    issued_at: datetime = Field(default_factory=lambda: datetime.now(tz=UTC))


class GridDisturbanceCommand(BaseModel):
    """Controlled grid-frequency disturbance command for testing closed-loop healing."""

    command_type: str = Field(default="grid_disturbance")
    command_id: UUID = Field(default_factory=uuid4)
    delta_hz: float = Field(ge=-1.5, le=1.5)
    reason: str = Field(default="Operator controlled frequency disturbance test", max_length=300)
    issued_at: datetime = Field(default_factory=lambda: datetime.now(tz=UTC))
