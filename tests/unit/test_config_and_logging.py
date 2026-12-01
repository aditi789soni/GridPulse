"""Unit tests for configuration loading and structured JSON logging."""

import json
import logging

from gridpulse.common.config import Settings
from gridpulse.common.logging import JsonFormatter


def test_settings_builds_postgres_dsn() -> None:
    settings = Settings(
        POSTGRES_HOST="db.internal",
        POSTGRES_PORT=5433,
        POSTGRES_DB="energy",
        POSTGRES_USER="operator",
        POSTGRES_PASSWORD="secret",
    )
    assert settings.postgres_dsn == "postgresql://operator:secret@db.internal:5433/energy"


def test_json_formatter_outputs_valid_json_with_extra_fields() -> None:
    formatter = JsonFormatter()
    record = logging.LogRecord(
        name="gridpulse.test",
        level=logging.INFO,
        pathname=__file__,
        lineno=25,
        msg="Connected to broker",
        args=(),
        exc_info=None,
    )
    record.broker_count = 1
    rendered = formatter.format(record)
    parsed = json.loads(rendered)

    assert parsed["level"] == "INFO"
    assert parsed["logger"] == "gridpulse.test"
    assert parsed["message"] == "Connected to broker"
    assert parsed["broker_count"] == 1
    assert "timestamp" in parsed
