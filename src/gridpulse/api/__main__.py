"""CLI entrypoint for launching the GridPulse FastAPI server with Uvicorn."""

import argparse
import sys

import uvicorn

from gridpulse.common.config import get_settings
from gridpulse.common.logging import configure_logging


def build_parser() -> argparse.ArgumentParser:
    settings = get_settings()
    parser = argparse.ArgumentParser(
        prog="python -m gridpulse.api",
        description="Run the GridPulse FastAPI REST and SSE server.",
    )
    parser.add_argument(
        "--host",
        type=str,
        default=settings.api_host,
        help=f"Bind host (default: {settings.api_host})",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=settings.api_port,
        help=f"Bind port (default: {settings.api_port})",
    )
    parser.add_argument(
        "--log-level",
        type=str,
        default=settings.log_level,
        help=f"Log verbosity (default: {settings.log_level})",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    configure_logging(args.log_level)
    uvicorn.run(
        "gridpulse.api.app:app",
        host=args.host,
        port=args.port,
        log_level=args.log_level.lower(),
        access_log=False,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
