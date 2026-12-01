"""PostgreSQL repositories for assets, telemetry, alerts, and DLQ audit events."""

from collections.abc import Sequence
from dataclasses import dataclass

from gridpulse.common.schemas import (
    AlertEvent,
    AssetMetadata,
    DispatchCommand,
    DLQEvent,
    TelemetryEvent,
)
from gridpulse.storage.database import Database


@dataclass(frozen=True)
class TelemetryWriteRecord:
    """Validated telemetry event paired with its Kafka stream coordinates."""

    event: TelemetryEvent
    kafka_partition: int | None = None
    kafka_offset: int | None = None


@dataclass(frozen=True)
class BatchPersistResult:
    """Actual row counts persisted in a single atomic database transaction."""

    telemetry_inserted: int
    telemetry_duplicates_skipped: int
    alerts_inserted: int
    dlq_inserted: int
    commands_inserted: int = 0


class GridPulseRepository:
    """Transactional data-access layer backed by PostgreSQL."""

    def __init__(self, db: Database) -> None:
        self._db = db

    def upsert_assets(self, assets: Sequence[AssetMetadata]) -> int:
        """Insert or update asset registry metadata idempotently."""
        if not assets:
            return 0

        sql = """
            INSERT INTO assets (
                asset_id, name, asset_type, region,
                rated_capacity_mw, latitude, longitude, status, updated_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, NOW())
            ON CONFLICT (asset_id) DO UPDATE SET
                name = EXCLUDED.name,
                asset_type = EXCLUDED.asset_type,
                region = EXCLUDED.region,
                rated_capacity_mw = EXCLUDED.rated_capacity_mw,
                latitude = EXCLUDED.latitude,
                longitude = EXCLUDED.longitude,
                updated_at = NOW()
        """
        params = [
            (
                asset.asset_id,
                asset.name,
                asset.asset_type.value,
                asset.region,
                asset.rated_capacity_mw,
                asset.latitude,
                asset.longitude,
                asset.status.value,
            )
            for asset in assets
        ]

        with self._db.connection() as conn, conn.cursor() as cur:
            cur.executemany(sql, params)
            conn.commit()
        return len(assets)

    def ensure_asset_registered(self, asset_id: str, asset_type: str) -> None:
        """Ensure a valid unknown asset_id exists in assets to satisfy FK constraints."""
        sql = """
            INSERT INTO assets (
                asset_id, name, asset_type, region,
                rated_capacity_mw, latitude, longitude, status
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, 'online')
            ON CONFLICT (asset_id) DO NOTHING
        """
        with self._db.connection() as conn, conn.cursor() as cur:
            cur.execute(
                sql,
                (asset_id, f"Auto-registered {asset_id}", asset_type, "unknown", 1.0, 0.0, 0.0),
            )
            conn.commit()

    def get_registered_asset_ids(self) -> set[str]:
        """Return all asset IDs currently registered in PostgreSQL."""
        with self._db.connection() as conn, conn.cursor() as cur:
            cur.execute("SELECT asset_id FROM assets")
            return {row["asset_id"] for row in cur.fetchall()}

    def persist_batch(
        self,
        telemetry_records: Sequence[TelemetryWriteRecord],
        alerts: Sequence[AlertEvent],
        dlq_events: Sequence[DLQEvent],
        known_asset_ids: set[str] | None = None,
        dispatch_commands: Sequence[DispatchCommand] = (),
    ) -> BatchPersistResult:
        """Atomically persist telemetry, alerts, DLQ records, and dispatch commands.

        Duplicate telemetry events (same event_id) are safely ignored via
        ON CONFLICT (event_id) DO NOTHING.
        """
        telemetry_inserted = 0
        alerts_inserted = 0
        dlq_inserted = 0
        commands_inserted = 0

        with self._db.connection() as conn, conn.cursor() as cur:
            # Auto-register any valid asset IDs not yet in the local cache
            if telemetry_records:
                missing_assets: dict[str, str] = {}
                for rec in telemetry_records:
                    if known_asset_ids is None or rec.event.asset_id not in known_asset_ids:
                        missing_assets[rec.event.asset_id] = rec.event.asset_type.value

                if missing_assets:
                    cur.executemany(
                        """
                        INSERT INTO assets (
                            asset_id, name, asset_type, region,
                            rated_capacity_mw, latitude, longitude, status
                        )
                        VALUES (%s, %s, %s, 'unknown', 1.0, 0.0, 0.0, 'online')
                        ON CONFLICT (asset_id) DO NOTHING
                        """,
                        [
                            (aid, f"Auto-registered {aid}", atype)
                            for aid, atype in missing_assets.items()
                        ],
                    )
                    if known_asset_ids is not None:
                        known_asset_ids.update(missing_assets.keys())

                telemetry_sql = """
                    INSERT INTO telemetry (
                        event_id, asset_id, event_timestamp,
                        power_output_mw, voltage_kv, grid_frequency_hz, temperature_c,
                        state_of_charge_pct, wind_speed_mps, irradiance_wm2,
                        kafka_partition, kafka_offset
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (event_id) DO NOTHING
                """
                telemetry_params = [
                    (
                        rec.event.event_id,
                        rec.event.asset_id,
                        rec.event.event_timestamp,
                        rec.event.power_output_mw,
                        rec.event.voltage_kv,
                        rec.event.grid_frequency_hz,
                        rec.event.temperature_c,
                        rec.event.state_of_charge_pct,
                        rec.event.wind_speed_mps,
                        rec.event.irradiance_wm2,
                        rec.kafka_partition,
                        rec.kafka_offset,
                    )
                    for rec in telemetry_records
                ]
                cur.executemany(telemetry_sql, telemetry_params)
                telemetry_inserted = max(0, cur.rowcount)

            if alerts:
                alert_sql = """
                    INSERT INTO alerts (
                        alert_id, event_id, asset_id, rule_name, severity,
                        metric_name, metric_value, threshold_value, message, detected_at
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (alert_id) DO NOTHING
                """
                alert_params = [
                    (
                        alert.alert_id,
                        alert.event_id,
                        alert.asset_id,
                        alert.rule_name,
                        alert.severity.value,
                        alert.metric_name,
                        alert.metric_value,
                        alert.threshold_value,
                        alert.message,
                        alert.detected_at,
                    )
                    for alert in alerts
                ]
                cur.executemany(alert_sql, alert_params)
                alerts_inserted = max(0, cur.rowcount)

                # Reflect critical anomalies on asset operational status
                critical_asset_ids = sorted(
                    {
                        alert.asset_id
                        for alert in alerts
                        if alert.severity.value == "critical"
                    }
                )
                if critical_asset_ids:
                    cur.execute(
                        """
                        UPDATE assets
                        SET status = 'degraded', updated_at = NOW()
                        WHERE asset_id = ANY(%s)
                        """,
                        (critical_asset_ids,),
                    )

            if dlq_events:
                dlq_sql = """
                    INSERT INTO dlq_events (
                        dlq_id, source_topic, kafka_partition, kafka_offset,
                        raw_key, raw_payload, error_type, error_message, received_at
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (dlq_id) DO NOTHING
                """
                dlq_params = [
                    (
                        evt.dlq_id,
                        evt.source_topic,
                        evt.kafka_partition,
                        evt.kafka_offset,
                        evt.raw_key,
                        evt.raw_payload,
                        evt.error_type,
                        evt.error_message,
                        evt.received_at,
                    )
                    for evt in dlq_events
                ]
                cur.executemany(dlq_sql, dlq_params)
                dlq_inserted = max(0, cur.rowcount)

            if dispatch_commands:
                cmd_sql = """
                    INSERT INTO dispatch_commands (
                        command_id, asset_id, action, target_power_mw,
                        reason, trigger_frequency_hz, duration_seconds, status, issued_at
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, 'dispatched', %s)
                    ON CONFLICT (command_id) DO NOTHING
                """
                cmd_params = [
                    (
                        cmd.command_id,
                        cmd.asset_id,
                        cmd.action.value,
                        cmd.target_power_mw,
                        cmd.reason,
                        cmd.trigger_frequency_hz,
                        cmd.duration_seconds,
                        cmd.issued_at,
                    )
                    for cmd in dispatch_commands
                ]
                cur.executemany(cmd_sql, cmd_params)
                commands_inserted = max(0, cur.rowcount)

            conn.commit()

        duplicates_skipped = max(0, len(telemetry_records) - telemetry_inserted)
        return BatchPersistResult(
            telemetry_inserted=telemetry_inserted,
            telemetry_duplicates_skipped=duplicates_skipped,
            alerts_inserted=alerts_inserted,
            dlq_inserted=dlq_inserted,
            commands_inserted=commands_inserted,
        )
