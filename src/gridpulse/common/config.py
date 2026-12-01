"""Application settings loaded from environment variables and optional .env file."""

from functools import lru_cache
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

REPO_ROOT = Path(__file__).resolve().parents[3]


class Settings(BaseSettings):
    """Centralized configuration for all GridPulse services."""

    model_config = SettingsConfigDict(
        env_file=str(REPO_ROOT / ".env"),
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Application
    gridpulse_env: str = Field(default="development", alias="GRIDPULSE_ENV")
    log_level: str = Field(default="INFO", alias="GRIDPULSE_LOG_LEVEL")

    # Apache Kafka (KRaft)
    kafka_bootstrap_servers: str = Field(
        default="localhost:9092", alias="KAFKA_BOOTSTRAP_SERVERS"
    )
    kafka_telemetry_topic: str = Field(
        default="grid.telemetry.raw", alias="KAFKA_TELEMETRY_TOPIC"
    )
    kafka_dlq_topic: str = Field(
        default="grid.telemetry.dlq", alias="KAFKA_DLQ_TOPIC"
    )
    kafka_alerts_topic: str = Field(
        default="grid.alerts", alias="KAFKA_ALERTS_TOPIC"
    )
    kafka_commands_topic: str = Field(
        default="grid.commands", alias="KAFKA_COMMANDS_TOPIC"
    )
    kafka_consumer_group: str = Field(
        default="gridpulse-ingestion-group", alias="KAFKA_CONSUMER_GROUP"
    )

    # PostgreSQL
    postgres_host: str = Field(default="localhost", alias="POSTGRES_HOST")
    postgres_port: int = Field(default=5432, alias="POSTGRES_PORT")
    postgres_db: str = Field(default="gridpulse", alias="POSTGRES_DB")
    postgres_user: str = Field(default="gridpulse", alias="POSTGRES_USER")
    postgres_password: str = Field(default="", alias="POSTGRES_PASSWORD")

    # Grid & Simulator
    grid_nominal_frequency_hz: float = Field(
        default=50.0, alias="GRID_NOMINAL_FREQUENCY_HZ"
    )
    simulator_asset_count: int = Field(default=100, alias="SIMULATOR_ASSET_COUNT")
    simulator_interval_seconds: float = Field(
        default=1.0, alias="SIMULATOR_INTERVAL_SECONDS"
    )
    simulator_anomaly_rate: float = Field(
        default=0.03, alias="SIMULATOR_ANOMALY_RATE"
    )
    simulator_malformed_rate: float = Field(
        default=0.01, alias="SIMULATOR_MALFORMED_RATE"
    )
    simulator_grid_event_probability: float = Field(
        default=0.0, alias="SIMULATOR_GRID_EVENT_PROBABILITY"
    )

    # FastAPI
    api_host: str = Field(default="0.0.0.0", alias="API_HOST")
    api_port: int = Field(default=8000, alias="API_PORT")
    api_cors_origins: str = Field(
        default="http://localhost:8000,http://127.0.0.1:8000",
        alias="API_CORS_ORIGINS",
    )

    @property
    def cors_origins_list(self) -> list[str]:
        """Parse comma-separated CORS origins safely."""
        return [origin.strip() for origin in self.api_cors_origins.split(",") if origin.strip()]

    @property
    def postgres_dsn(self) -> str:
        """Build a psycopg-compatible PostgreSQL connection string."""
        return (
            f"postgresql://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached application settings instance."""
    return Settings()
