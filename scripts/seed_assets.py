"""Seed the 100 simulated renewable energy assets into PostgreSQL idempotently."""

import logging
import sys

from gridpulse.common.config import get_settings
from gridpulse.common.logging import configure_logging
from gridpulse.simulator.fleet import build_fleet
from gridpulse.storage.database import Database
from gridpulse.storage.repositories import GridPulseRepository

logger = logging.getLogger("gridpulse.scripts.seed_assets")


def main() -> int:
    settings = get_settings()
    configure_logging(settings.log_level)

    fleet = build_fleet(settings.simulator_asset_count)
    with Database() as db:
        repo = GridPulseRepository(db)
        upserted = repo.upsert_assets(fleet)
        logger.info("Seeded renewable energy fleet into PostgreSQL", extra={"asset_count": upserted})
    return 0


if __name__ == "__main__":
    sys.exit(main())
