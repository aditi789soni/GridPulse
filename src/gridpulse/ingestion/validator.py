"""Telemetry schema validation and Dead-Letter Queue (DLQ) envelope builder."""

from dataclasses import dataclass
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from pydantic import ValidationError

from gridpulse.common.schemas import DLQEvent, TelemetryEvent


@dataclass(frozen=True)
class ValidationOutcome:
    """Result of validating a raw Kafka message against TelemetryEvent."""

    event: TelemetryEvent | None = None
    dlq_event: DLQEvent | None = None

    @property
    def is_valid(self) -> bool:
        return self.event is not None


def _build_dlq_id(
    source_topic: str,
    kafka_partition: int | None,
    kafka_offset: int | None,
) -> UUID:
    """Create a deterministic DLQ ID from Kafka coordinates for idempotent retries."""
    if kafka_partition is not None and kafka_offset is not None:
        return uuid5(
            NAMESPACE_URL,
            f"gridpulse:dlq:{source_topic}:{kafka_partition}:{kafka_offset}",
        )
    return uuid4()


def _format_validation_error(exc: ValidationError) -> str:
    """Produce a concise, human-readable rejection reason from a Pydantic ValidationError."""
    parts: list[str] = []
    for err in exc.errors():
        loc = ".".join(str(segment) for segment in err.get("loc", ())) or "payload"
        msg = err.get("msg", "validation failed")
        parts.append(f"{loc}: {msg}")
    return "; ".join(parts)[:1000]


def validate_raw_message(
    raw_payload: bytes | None,
    source_topic: str,
    kafka_partition: int | None = None,
    kafka_offset: int | None = None,
    raw_key: str | None = None,
) -> ValidationOutcome:
    """Validate raw Kafka bytes using TelemetryEvent or return a DLQEvent explaining rejection."""
    dlq_id = _build_dlq_id(source_topic, kafka_partition, kafka_offset)

    if not raw_payload:
        return ValidationOutcome(
            dlq_event=DLQEvent(
                dlq_id=dlq_id,
                source_topic=source_topic,
                kafka_partition=kafka_partition,
                kafka_offset=kafka_offset,
                raw_key=raw_key,
                raw_payload="",
                error_type="EmptyPayloadError",
                error_message="Received empty or null Kafka message payload",
            )
        )

    try:
        decoded_text = raw_payload.decode("utf-8")
    except UnicodeDecodeError as exc:
        return ValidationOutcome(
            dlq_event=DLQEvent(
                dlq_id=dlq_id,
                source_topic=source_topic,
                kafka_partition=kafka_partition,
                kafka_offset=kafka_offset,
                raw_key=raw_key,
                raw_payload=raw_payload.hex()[:1000],
                error_type="UnicodeDecodeError",
                error_message=f"Payload is not valid UTF-8: {exc}",
            )
        )

    try:
        event = TelemetryEvent.model_validate_json(decoded_text)
        return ValidationOutcome(event=event)
    except ValidationError as exc:
        return ValidationOutcome(
            dlq_event=DLQEvent(
                dlq_id=dlq_id,
                source_topic=source_topic,
                kafka_partition=kafka_partition,
                kafka_offset=kafka_offset,
                raw_key=raw_key,
                raw_payload=decoded_text[:4000],
                error_type="ValidationError",
                error_message=_format_validation_error(exc),
            )
        )
