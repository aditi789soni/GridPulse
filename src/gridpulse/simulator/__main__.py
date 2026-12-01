"""CLI entrypoint for running the GridPulse 100-asset telemetry simulator."""

import argparse
import sys

from gridpulse.common.config import get_settings
from gridpulse.common.logging import configure_logging
from gridpulse.simulator.producer import TelemetrySimulator


def build_parser() -> argparse.ArgumentParser:
    settings = get_settings()
    parser = argparse.ArgumentParser(
        prog="python -m gridpulse.simulator",
        description="Run the GridPulse renewable energy telemetry Kafka simulator.",
    )
    parser.add_argument(
        "--assets",
        type=int,
        default=settings.simulator_asset_count,
        help=f"Number of simulated assets (default: {settings.simulator_asset_count})",
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=settings.simulator_interval_seconds,
        help=f"Seconds between ticks (default: {settings.simulator_interval_seconds})",
    )
    parser.add_argument(
        "--frequency",
        type=float,
        default=settings.grid_nominal_frequency_hz,
        help=f"Nominal grid frequency in Hz (default: {settings.grid_nominal_frequency_hz})",
    )
    parser.add_argument(
        "--anomaly-rate",
        type=float,
        default=settings.simulator_anomaly_rate,
        help=f"Probability of operational anomaly per message (default: {settings.simulator_anomaly_rate})",
    )
    parser.add_argument(
        "--malformed-rate",
        type=float,
        default=settings.simulator_malformed_rate,
        help=f"Probability of malformed payload per message (default: {settings.simulator_malformed_rate})",
    )
    parser.add_argument(
        "--topic",
        type=str,
        default=settings.kafka_telemetry_topic,
        help=f"Target Kafka topic (default: {settings.kafka_telemetry_topic})",
    )
    parser.add_argument(
        "--duration",
        type=float,
        default=None,
        help="Optional run duration in seconds (omit to run continuously until Ctrl+C)",
    )
    parser.add_argument(
        "--ticks",
        type=int,
        default=None,
        help="Optional maximum number of 1-second ticks to emit",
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

    simulator = TelemetrySimulator(
        topic=args.topic,
        asset_count=args.assets,
        interval_seconds=args.interval,
        nominal_frequency_hz=args.frequency,
        anomaly_rate=args.anomaly_rate,
        malformed_rate=args.malformed_rate,
    )
    stats = simulator.run(max_ticks=args.ticks, duration_seconds=args.duration)
    return 0 if stats.delivery_errors == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
