"""Unit tests for closed-loop BatteryOrchestrator and BESS frequency stabilization physics."""

from datetime import UTC, datetime

import pytest

from gridpulse.common.schemas import (
    AssetMetadata,
    AssetStatus,
    AssetType,
    DispatchAction,
    DispatchCommand,
    TelemetryEvent,
)
from gridpulse.ingestion.orchestrator import BatteryOrchestrator, OrchestratorConfig
from gridpulse.simulator.fleet import build_fleet
from gridpulse.simulator.generator import TelemetryGenerator


def _make_batch(freq_hz: float, bess_specs: list[tuple[str, float, float]]) -> list[TelemetryEvent]:
    """Build a 25-event batch with specified BESS (asset_id, soc_pct, temp_c) snapshots."""
    now = datetime.now(tz=UTC)
    events: list[TelemetryEvent] = []
    for i in range(1, 21):
        events.append(
            TelemetryEvent(
                asset_id=f"WIND-{i:03d}",
                asset_type=AssetType.WIND_TURBINE,
                event_timestamp=now,
                power_output_mw=4.0,
                voltage_kv=33.0,
                grid_frequency_hz=freq_hz,
                temperature_c=50.0,
                wind_speed_mps=10.5,
            )
        )
    for asset_id, soc_pct, temp_c in bess_specs:
        events.append(
            TelemetryEvent(
                asset_id=asset_id,
                asset_type=AssetType.BATTERY_STORAGE,
                event_timestamp=now,
                power_output_mw=0.0,
                voltage_kv=33.0,
                grid_frequency_hz=freq_hz,
                temperature_c=temp_c,
                state_of_charge_pct=soc_pct,
            )
        )
    return events


def test_orchestrator_dispatches_only_healthy_bess_above_30_soc_on_under_frequency() -> None:
    fleet = [
        AssetMetadata(
            asset_id=f"BESS-{i:03d}",
            name=f"BESS {i}",
            asset_type=AssetType.BATTERY_STORAGE,
            region="in-west",
            rated_capacity_mw=10.0,
            latitude=23.0,
            longitude=72.5,
            status=AssetStatus.ONLINE,
        )
        for i in range(1, 6)
    ]
    orch = BatteryOrchestrator(
        fleet=fleet,
        config=OrchestratorConfig(cooldown_seconds=10.0, max_assets_per_dispatch=3),
    )

    # Nominal 50.0 Hz -> zero commands
    nominal = _make_batch(50.0, [("BESS-001", 80.0, 35.0), ("BESS-002", 65.0, 35.0)])
    assert orch.evaluate_batch(nominal, now_monotonic=100.0) == []

    # Under-frequency 49.25 Hz with mixed BESS health/SoC
    dip_batch = _make_batch(
        49.25,
        [
            ("BESS-001", 25.0, 35.0),  # Excluded: SoC <= 30%
            ("BESS-002", 90.0, 92.0),  # Excluded: unhealthy (over-temperature > 85 C)
            ("BESS-003", 55.0, 35.0),  # Eligible
            ("BESS-004", 82.0, 36.0),  # Eligible (highest SoC)
            ("BESS-005", 41.0, 34.0),  # Eligible
        ],
    )
    cmds = orch.evaluate_batch(dip_batch, now_monotonic=101.0)
    assert [c.asset_id for c in cmds] == ["BESS-004", "BESS-003", "BESS-005"]
    assert all(c.action == DispatchAction.DISCHARGE for c in cmds)
    assert all(c.target_power_mw == pytest.approx(9.0) for c in cmds)  # 90% of 10 MW

    # Cooldown prevents duplicate spam immediately afterward
    assert orch.evaluate_batch(dip_batch, now_monotonic=105.0) == []

    # After cooldown expires, orchestrator can dispatch again
    cmds_after = orch.evaluate_batch(dip_batch, now_monotonic=112.0)
    assert len(cmds_after) == 3


def test_orchestrator_charges_healthy_bess_on_over_frequency() -> None:
    fleet = build_fleet(100)
    orch = BatteryOrchestrator(
        fleet=fleet,
        config=OrchestratorConfig(cooldown_seconds=5.0, max_assets_per_dispatch=2),
    )
    spike_batch = _make_batch(
        50.72,
        [
            ("BESS-001", 92.0, 35.0),  # Excluded: SoC >= 85%
            ("BESS-002", 38.0, 35.0),  # Eligible (lowest SoC -> picked 1st)
            ("BESS-003", 60.0, 35.0),  # Eligible (picked 2nd)
        ],
    )
    cmds = orch.evaluate_batch(spike_batch, now_monotonic=50.0)
    assert [c.asset_id for c in cmds] == ["BESS-002", "BESS-003"]
    assert all(c.action == DispatchAction.CHARGE for c in cmds)
    assert all(c.target_power_mw < 0.0 for c in cmds)


def test_simulator_obeys_bess_dispatch_and_stabilizes_50hz_frequency() -> None:
    fleet = build_fleet(100)
    gen = TelemetryGenerator(
        fleet=fleet,
        nominal_frequency_hz=50.0,
        anomaly_rate=0.0,
        malformed_rate=0.0,
        seed=42,
    )

    # Inject a severe under-frequency disturbance (-0.75 Hz -> ~49.25 Hz)
    gen.trigger_grid_disturbance(-0.75)
    bess_assets = [a for a in fleet if a.asset_type == AssetType.BATTERY_STORAGE][:6]

    # Issue discharge commands to 6 BESS assets
    for asset in bess_assets:
        assert gen.apply_dispatch_command(
            DispatchCommand(
                asset_id=asset.asset_id,
                action=DispatchAction.DISCHARGE,
                target_power_mw=round(asset.rated_capacity_mw * 0.9, 2),
                trigger_frequency_hz=49.25,
                duration_seconds=12,
                reason="Unit test under-frequency stabilization",
            ),
            now_mono=1000.0,
        )

    assert gen.active_dispatch_count(now_mono=1000.5) == 6

    # Tick 1 verifies BESS actually outputs dispatched +MW
    tick1 = gen.generate_tick(now_mono=1001.0)
    bess_events = [
        TelemetryEvent.model_validate_json(m.payload_bytes)
        for m in tick1
        if m.asset_id == bess_assets[0].asset_id
    ]
    assert len(bess_events) == 1
    assert bess_events[0].power_output_mw == pytest.approx(
        round(bess_assets[0].rated_capacity_mw * 0.9, 2), rel=0.01
    )

    # After 4 seconds of BESS discharge, grid frequency actively recovers into 49.5–50.5 Hz
    for step in range(2, 6):
        gen.generate_tick(now_mono=1000.0 + step)

    recovered_freq = 50.0 + gen.get_grid_frequency_offset()
    assert 49.65 <= recovered_freq <= 50.15
