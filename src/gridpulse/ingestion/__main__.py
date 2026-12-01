"""CLI entrypoint for running the GridPulse real-time Kafka ingestion worker."""

import argparse
import sys

from gridpulse.common.config import get_settings
from gridpulse.common.logging import configure_logging
from gridpulse.ingestion.worker import IngestionWorker


def build_parser() -> argparse.ArgumentParser:
    settings = get_settings()
    parser = argparse.ArgumentParser(
        prog="python -m gridpulse.ingestion",
        description="Run the GridPulse real-time Kafka telemetry ingestion engine.",
    )
    parser.add_argument(
        "--topic",
        type=str,
        default=settings.kafka_telemetry_topic,
        help=f"Source Kafka telemetry topic (default: {settings.kafka_telemetry_topic})",
    )
    parser.add_argument(
        "--group",
        type=str,
        default=settings.kafka_consumer_group,
        help=f"Kafka consumer group ID (default: {settings.kafka_consumer_group})",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=100,
        help="Maximum messages per database transaction batch (default: 100)",
    )
    parser.add_argument(
        "--flush-interval",
        type=float,
        default=0.5,
        help="Maximum seconds to buffer before flushing a partial batch (default: 0.5)",
    )
    parser.add_argument(
        "--duration",
        type=float,
        default=None,
        help="Optional run duration in seconds (omit to run continuously until Ctrl+C)",
    )
    parser.add_argument(
        "--max-messages",
        type=int,
        default=None,
        help="Optional maximum number of messages to ingest before stopping",
    )
    parser.add_argument(
        "--idle-timeout",
        type=float,
        default=None,
        help="Optional seconds of idle silence after consuming before exiting",
    )
    parser.add_argument(
        "--log-level",
        type=str,
        default=settings.log_level,
        help=f"Log verbosity (default: {settings.log_level})",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    configure_logging(args.log_level)

    worker = IngestionWorker(
        telemetry_topic=args.topic,
        consumer_group=args.group,
        batch_size=args.batch_size,
        batch_flush_interval_seconds=args.flush_interval,
    )
    worker.run(
        duration_seconds=args.duration,
        max_messages=args.max_messages,
        idle_timeout_seconds=args.idle_timeout,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
