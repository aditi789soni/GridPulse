"""Deterministic fleet registry of simulated renewable energy assets."""

from dataclasses import dataclass

from gridpulse.common.schemas import AssetMetadata, AssetStatus, AssetType


@dataclass(frozen=True)
class RegionAnchor:
    """Geographic center point for a 50 Hz renewable grid zone."""

    name: str
    latitude: float
    longitude: float


REGIONS: tuple[RegionAnchor, ...] = (
    RegionAnchor("in-west", 23.0225, 72.5714),      # Gujarat / Rajasthan corridor
    RegionAnchor("in-south", 11.1271, 78.6569),     # Tamil Nadu wind & solar belt
    RegionAnchor("eu-north", 55.6761, 12.5683),     # North Sea / Nordic wind zone
    RegionAnchor("eu-central", 51.1657, 10.4515),   # Central European solar & BESS
)


def build_fleet(asset_count: int = 100) -> list[AssetMetadata]:
    """Generate a deterministic renewable energy fleet (40% wind, 40% solar, 20% BESS).

    Args:
        asset_count: Total number of assets to create (must be >= 1).

    Returns:
        Ordered list of validated AssetMetadata instances with unique asset IDs.
    """
    if asset_count < 1:
        raise ValueError("asset_count must be at least 1")

    wind_count = round(asset_count * 0.40)
    solar_count = round(asset_count * 0.40)
    bess_count = asset_count - wind_count - solar_count

    if asset_count == 1:
        wind_count, solar_count, bess_count = 1, 0, 0

    assets: list[AssetMetadata] = []

    for idx in range(1, wind_count + 1):
        region = REGIONS[(idx - 1) % len(REGIONS)]
        rated_mw = round(3.5 + ((idx - 1) % 6) * 0.5, 2)  # 3.5 to 6.0 MW
        assets.append(
            AssetMetadata(
                asset_id=f"WIND-{idx:03d}",
                name=f"Wind Turbine {idx:03d} ({region.name})",
                asset_type=AssetType.WIND_TURBINE,
                region=region.name,
                rated_capacity_mw=rated_mw,
                latitude=round(region.latitude + ((idx % 7) - 3) * 0.12, 5),
                longitude=round(region.longitude + ((idx % 5) - 2) * 0.15, 5),
                status=AssetStatus.ONLINE,
            )
        )

    for idx in range(1, solar_count + 1):
        region = REGIONS[(idx - 1) % len(REGIONS)]
        rated_mw = round(2.0 + ((idx - 1) % 7) * 0.5, 2)  # 2.0 to 5.0 MW
        assets.append(
            AssetMetadata(
                asset_id=f"SOLAR-{idx:03d}",
                name=f"Solar Inverter {idx:03d} ({region.name})",
                asset_type=AssetType.SOLAR_INVERTER,
                region=region.name,
                rated_capacity_mw=rated_mw,
                latitude=round(region.latitude + ((idx % 9) - 4) * 0.10, 5),
                longitude=round(region.longitude + ((idx % 6) - 3) * 0.14, 5),
                status=AssetStatus.ONLINE,
            )
        )

    for idx in range(1, bess_count + 1):
        region = REGIONS[(idx - 1) % len(REGIONS)]
        rated_mw = round(5.0 + ((idx - 1) % 6) * 1.0, 2)  # 5.0 to 10.0 MW
        assets.append(
            AssetMetadata(
                asset_id=f"BESS-{idx:03d}",
                name=f"Battery Storage {idx:03d} ({region.name})",
                asset_type=AssetType.BATTERY_STORAGE,
                region=region.name,
                rated_capacity_mw=rated_mw,
                latitude=round(region.latitude + ((idx % 5) - 2) * 0.08, 5),
                longitude=round(region.longitude + ((idx % 4) - 2) * 0.11, 5),
                status=AssetStatus.ONLINE,
            )
        )

    return assets
