"""Read-only PostgreSQL query layer for FastAPI endpoints and live SSE streaming."""

from datetime import datetime
from typing import Any
from uuid import UUID

from gridpulse.storage.database import Database


class GridPulseQueries:
    """Parameterized, index-backed PostgreSQL queries powering the GridPulse API."""

    def __init__(self, db: Database) -> None:
        self._db = db

    def list_assets(
        self,
        asset_type: str | None = None,
        region: str | None = None,
        status: str | None = None,
        search: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[dict[str, Any]], int]:
        """Return paginated assets enriched with each asset's latest telemetry reading."""
        conditions: list[str] = []
        params: list[Any] = []

        if asset_type:
            conditions.append("a.asset_type = %s")
            params.append(asset_type)
        if region:
            conditions.append("a.region = %s")
            params.append(region)
        if status:
            conditions.append("a.status = %s")
            params.append(status)
        if search:
            conditions.append("(a.asset_id ILIKE %s OR a.name ILIKE %s)")
            like_pattern = f"%{search}%"
            params.extend([like_pattern, like_pattern])

        where_sql = f"WHERE {' AND '.join(conditions)}" if conditions else ""

        count_sql = f"SELECT COUNT(*) AS total FROM assets a {where_sql}"
        data_sql = f"""
            SELECT
                a.asset_id,
                a.name,
                a.asset_type,
                a.region,
                a.rated_capacity_mw,
                a.latitude,
                a.longitude,
                a.status,
                a.updated_at,
                lt.event_id AS latest_event_id,
                lt.event_timestamp AS latest_event_timestamp,
                lt.power_output_mw AS latest_power_output_mw,
                lt.voltage_kv AS latest_voltage_kv,
                lt.grid_frequency_hz AS latest_grid_frequency_hz,
                lt.temperature_c AS latest_temperature_c,
                lt.state_of_charge_pct AS latest_state_of_charge_pct,
                lt.wind_speed_mps AS latest_wind_speed_mps,
                lt.irradiance_wm2 AS latest_irradiance_wm2,
                COALESCE(al.open_alerts_count, 0) AS open_alerts_count
            FROM assets a
            LEFT JOIN LATERAL (
                SELECT
                    t.event_id,
                    t.event_timestamp,
                    t.power_output_mw,
                    t.voltage_kv,
                    t.grid_frequency_hz,
                    t.temperature_c,
                    t.state_of_charge_pct,
                    t.wind_speed_mps,
                    t.irradiance_wm2
                FROM telemetry t
                WHERE t.asset_id = a.asset_id
                ORDER BY t.event_timestamp DESC
                LIMIT 1
            ) lt ON TRUE
            LEFT JOIN LATERAL (
                SELECT COUNT(*) AS open_alerts_count
                FROM alerts al_inner
                WHERE al_inner.asset_id = a.asset_id
                  AND al_inner.status = 'open'
            ) al ON TRUE
            {where_sql}
            ORDER BY a.asset_id ASC
            LIMIT %s OFFSET %s
        """

        with self._db.connection() as conn, conn.cursor() as cur:
            cur.execute(count_sql, params)
            total = int(cur.fetchone()["total"])

            cur.execute(data_sql, [*params, limit, offset])
            rows = [dict(row) for row in cur.fetchall()]

        return rows, total

    def get_asset(self, asset_id: str) -> dict[str, Any] | None:
        """Fetch a single asset with its latest telemetry reading and open alert count."""
        sql = """
            SELECT
                a.asset_id,
                a.name,
                a.asset_type,
                a.region,
                a.rated_capacity_mw,
                a.latitude,
                a.longitude,
                a.status,
                a.created_at,
                a.updated_at,
                lt.event_id AS latest_event_id,
                lt.event_timestamp AS latest_event_timestamp,
                lt.power_output_mw AS latest_power_output_mw,
                lt.voltage_kv AS latest_voltage_kv,
                lt.grid_frequency_hz AS latest_grid_frequency_hz,
                lt.temperature_c AS latest_temperature_c,
                lt.state_of_charge_pct AS latest_state_of_charge_pct,
                lt.wind_speed_mps AS latest_wind_speed_mps,
                lt.irradiance_wm2 AS latest_irradiance_wm2,
                COALESCE(al.open_alerts_count, 0) AS open_alerts_count
            FROM assets a
            LEFT JOIN LATERAL (
                SELECT
                    t.event_id,
                    t.event_timestamp,
                    t.power_output_mw,
                    t.voltage_kv,
                    t.grid_frequency_hz,
                    t.temperature_c,
                    t.state_of_charge_pct,
                    t.wind_speed_mps,
                    t.irradiance_wm2
                FROM telemetry t
                WHERE t.asset_id = a.asset_id
                ORDER BY t.event_timestamp DESC
                LIMIT 1
            ) lt ON TRUE
            LEFT JOIN LATERAL (
                SELECT COUNT(*) AS open_alerts_count
                FROM alerts al_inner
                WHERE al_inner.asset_id = a.asset_id
                  AND al_inner.status = 'open'
            ) al ON TRUE
            WHERE a.asset_id = %s
        """
        with self._db.connection() as conn, conn.cursor() as cur:
            cur.execute(sql, (asset_id,))
            row = cur.fetchone()
            return dict(row) if row is not None else None

    def asset_exists(self, asset_id: str) -> bool:
        """Return True if an asset_id exists in the assets table."""
        with self._db.connection() as conn, conn.cursor() as cur:
            cur.execute("SELECT 1 FROM assets WHERE asset_id = %s", (asset_id,))
            return cur.fetchone() is not None

    def get_asset_telemetry(
        self,
        asset_id: str,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> tuple[list[dict[str, Any]], int]:
        """Return paginated time-series telemetry for a single asset (newest first)."""
        conditions = ["asset_id = %s"]
        params: list[Any] = [asset_id]

        if start_time is not None:
            conditions.append("event_timestamp >= %s")
            params.append(start_time)
        if end_time is not None:
            conditions.append("event_timestamp <= %s")
            params.append(end_time)

        where_sql = f"WHERE {' AND '.join(conditions)}"

        count_sql = f"SELECT COUNT(*) AS total FROM telemetry {where_sql}"
        data_sql = f"""
            SELECT
                id,
                event_id,
                asset_id,
                event_timestamp,
                ingested_at,
                power_output_mw,
                voltage_kv,
                grid_frequency_hz,
                temperature_c,
                state_of_charge_pct,
                wind_speed_mps,
                irradiance_wm2,
                kafka_partition,
                kafka_offset
            FROM telemetry
            {where_sql}
            ORDER BY event_timestamp DESC, id DESC
            LIMIT %s OFFSET %s
        """

        with self._db.connection() as conn, conn.cursor() as cur:
            cur.execute(count_sql, params)
            total = int(cur.fetchone()["total"])

            cur.execute(data_sql, [*params, limit, offset])
            rows = [dict(row) for row in cur.fetchall()]

        return rows, total

    def list_alerts(
        self,
        status: str | None = None,
        severity: str | None = None,
        rule_name: str | None = None,
        asset_id: str | None = None,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[dict[str, Any]], int]:
        """Return paginated anomaly alerts filtered by status, severity, rule, asset, and time."""
        conditions: list[str] = []
        params: list[Any] = []

        if status:
            conditions.append("status = %s")
            params.append(status)
        if severity:
            conditions.append("severity = %s")
            params.append(severity)
        if rule_name:
            conditions.append("rule_name = %s")
            params.append(rule_name)
        if asset_id:
            conditions.append("asset_id = %s")
            params.append(asset_id)
        if start_time is not None:
            conditions.append("detected_at >= %s")
            params.append(start_time)
        if end_time is not None:
            conditions.append("detected_at <= %s")
            params.append(end_time)

        where_sql = f"WHERE {' AND '.join(conditions)}" if conditions else ""

        count_sql = f"SELECT COUNT(*) AS total FROM alerts {where_sql}"
        data_sql = f"""
            SELECT
                id,
                alert_id,
                event_id,
                asset_id,
                rule_name,
                severity,
                metric_name,
                metric_value,
                threshold_value,
                message,
                status,
                detected_at,
                resolved_at
            FROM alerts
            {where_sql}
            ORDER BY detected_at DESC, id DESC
            LIMIT %s OFFSET %s
        """

        with self._db.connection() as conn, conn.cursor() as cur:
            cur.execute(count_sql, params)
            total = int(cur.fetchone()["total"])

            cur.execute(data_sql, [*params, limit, offset])
            rows = [dict(row) for row in cur.fetchall()]

        return rows, total

    def update_alert_status(self, alert_id: UUID, new_status: str) -> dict[str, Any] | None:
        """Acknowledge, resolve, or reopen an existing alert and sync asset health status."""
        sql = """
            UPDATE alerts
            SET
                status = %s,
                resolved_at = CASE WHEN %s = 'resolved' THEN NOW() ELSE NULL END
            WHERE alert_id = %s
            RETURNING
                id, alert_id, event_id, asset_id, rule_name, severity,
                metric_name, metric_value, threshold_value, message,
                status, detected_at, resolved_at
        """
        with self._db.connection() as conn, conn.cursor() as cur:
            cur.execute(sql, (new_status, new_status, alert_id))
            row = cur.fetchone()
            if row is not None:
                asset_id = row["asset_id"]
                cur.execute(
                    """
                    SELECT COUNT(*) AS remaining_critical
                    FROM alerts
                    WHERE asset_id = %s AND status = 'open' AND severity = 'critical'
                    """,
                    (asset_id,),
                )
                remaining = int(cur.fetchone()["remaining_critical"])
                target_status = "degraded" if remaining > 0 else "online"
                cur.execute(
                    """
                    UPDATE assets
                    SET status = %s, updated_at = NOW()
                    WHERE asset_id = %s AND status IN ('online', 'degraded')
                    """,
                    (target_status, asset_id),
                )
            conn.commit()
            return dict(row) if row is not None else None

    def list_dlq_events(
        self, limit: int = 50, offset: int = 0
    ) -> tuple[list[dict[str, Any]], int]:
        """Return paginated Dead-Letter Queue rejection audit events."""
        with self._db.connection() as conn, conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) AS total FROM dlq_events")
            total = int(cur.fetchone()["total"])

            cur.execute(
                """
                SELECT
                    id, dlq_id, source_topic, kafka_partition, kafka_offset,
                    raw_key, raw_payload, error_type, error_message, received_at
                FROM dlq_events
                ORDER BY received_at DESC, id DESC
                LIMIT %s OFFSET %s
                """,
                (limit, offset),
            )
            rows = [dict(row) for row in cur.fetchall()]

        return rows, total

    def list_dispatch_commands(
        self,
        action: str | None = None,
        asset_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[dict[str, Any]], int]:
        """Return paginated autonomous BESS dispatch commands ordered newest-first."""
        conditions: list[str] = []
        params: list[Any] = []
        if action:
            conditions.append("action = %s")
            params.append(action)
        if asset_id:
            conditions.append("asset_id = %s")
            params.append(asset_id)

        where_sql = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        count_sql = f"SELECT COUNT(*) AS total FROM dispatch_commands {where_sql}"
        data_sql = f"""
            SELECT
                id, command_id, asset_id, action, target_power_mw,
                reason, trigger_frequency_hz, duration_seconds,
                status, issued_at, executed_at
            FROM dispatch_commands
            {where_sql}
            ORDER BY issued_at DESC, id DESC
            LIMIT %s OFFSET %s
        """
        with self._db.connection() as conn, conn.cursor() as cur:
            cur.execute(count_sql, params)
            total = int(cur.fetchone()["total"])

            cur.execute(data_sql, [*params, limit, offset])
            rows = [dict(row) for row in cur.fetchall()]
        return rows, total

    def get_grid_metrics(self) -> dict[str, Any]:
        """Compute live grid-wide generation, frequency, alert, and pipeline statistics."""
        fleet_and_latest_sql = """
            WITH latest_per_asset AS (
                SELECT
                    a.asset_id,
                    a.asset_type,
                    a.rated_capacity_mw,
                    a.status,
                    lt.power_output_mw,
                    lt.voltage_kv,
                    lt.grid_frequency_hz,
                    lt.temperature_c,
                    lt.event_timestamp
                FROM assets a
                LEFT JOIN LATERAL (
                    SELECT
                        t.power_output_mw,
                        t.voltage_kv,
                        t.grid_frequency_hz,
                        t.temperature_c,
                        t.event_timestamp
                    FROM telemetry t
                    WHERE t.asset_id = a.asset_id
                    ORDER BY t.event_timestamp DESC
                    LIMIT 1
                ) lt ON TRUE
            )
            SELECT
                COUNT(*) AS total_assets,
                COUNT(*) FILTER (WHERE status = 'online') AS online_assets,
                COUNT(*) FILTER (WHERE status = 'degraded') AS degraded_assets,
                COUNT(*) FILTER (WHERE status = 'offline') AS offline_assets,
                COUNT(*) FILTER (WHERE status = 'maintenance') AS maintenance_assets,
                COALESCE(SUM(rated_capacity_mw), 0.0) AS total_rated_capacity_mw,
                COUNT(event_timestamp) AS reporting_assets,
                COALESCE(SUM(power_output_mw), 0.0) AS total_power_output_mw,
                COALESCE(
                    SUM(power_output_mw) FILTER (WHERE asset_type = 'wind_turbine'), 0.0
                ) AS wind_power_mw,
                COALESCE(
                    SUM(power_output_mw) FILTER (WHERE asset_type = 'solar_inverter'), 0.0
                ) AS solar_power_mw,
                COALESCE(
                    SUM(power_output_mw) FILTER (WHERE asset_type = 'battery_storage'), 0.0
                ) AS battery_net_power_mw,
                AVG(grid_frequency_hz) AS avg_grid_frequency_hz,
                MIN(grid_frequency_hz) AS min_grid_frequency_hz,
                MAX(grid_frequency_hz) AS max_grid_frequency_hz,
                AVG(voltage_kv) AS avg_voltage_kv,
                AVG(temperature_c) AS avg_temperature_c,
                MAX(event_timestamp) AS latest_event_timestamp
            FROM latest_per_asset
        """

        pipeline_sql = """
            SELECT
                (SELECT COUNT(*) FROM telemetry) AS total_telemetry_rows,
                (
                    SELECT COUNT(*) FROM telemetry
                    WHERE ingested_at >= NOW() - INTERVAL '60 seconds'
                ) AS telemetry_rows_last_60s,
                (SELECT COUNT(*) FROM alerts) AS total_alerts,
                (SELECT COUNT(*) FROM alerts WHERE status = 'open') AS open_alerts,
                (
                    SELECT COUNT(*) FROM alerts
                    WHERE status = 'open' AND severity = 'critical'
                ) AS critical_open_alerts,
                (
                    SELECT COUNT(*) FROM alerts
                    WHERE status = 'open' AND severity = 'warning'
                ) AS warning_open_alerts,
                (SELECT COUNT(*) FROM dlq_events) AS total_dlq_events,
                (SELECT COUNT(*) FROM dispatch_commands) AS total_dispatch_commands,
                (
                    SELECT COUNT(*) FROM dispatch_commands
                    WHERE issued_at >= NOW() - INTERVAL '15 seconds'
                ) AS active_dispatch_commands,
                (
                    SELECT AVG(
                        GREATEST(
                            0.0,
                            EXTRACT(EPOCH FROM (ingested_at - event_timestamp)) * 1000.0
                        )
                    )
                    FROM (
                        SELECT ingested_at, event_timestamp
                        FROM telemetry
                        ORDER BY id DESC
                        LIMIT 200
                    ) recent_rows
                ) AS avg_recent_e2e_latency_ms
        """

        with self._db.connection() as conn, conn.cursor() as cur:
            cur.execute(fleet_and_latest_sql)
            fleet_row = dict(cur.fetchone() or {})

            cur.execute(pipeline_sql)
            pipe_row = dict(cur.fetchone() or {})

        return {**fleet_row, **pipe_row}

    def get_latest_stream_cursors(self) -> tuple[int, int, int]:
        """Return current maximum primary-key IDs for telemetry, alerts, and dispatch_commands."""
        with self._db.connection() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    COALESCE((SELECT MAX(id) FROM telemetry), 0) AS max_telemetry_id,
                    COALESCE((SELECT MAX(id) FROM alerts), 0) AS max_alert_id,
                    COALESCE((SELECT MAX(id) FROM dispatch_commands), 0) AS max_command_id
                """
            )
            row = cur.fetchone()
            return (
                int(row["max_telemetry_id"]),
                int(row["max_alert_id"]),
                int(row["max_command_id"]),
            )

    def fetch_commands_since(
        self,
        last_id: int,
        asset_id: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        """Fetch newly dispatched BESS commands strictly after last_id."""
        if asset_id:
            sql = """
                SELECT
                    id, command_id, asset_id, action, target_power_mw,
                    reason, trigger_frequency_hz, duration_seconds,
                    status, issued_at, executed_at
                FROM dispatch_commands
                WHERE id > %s AND asset_id = %s
                ORDER BY id ASC
                LIMIT %s
            """
            params: tuple[Any, ...] = (last_id, asset_id, limit)
        else:
            sql = """
                SELECT
                    id, command_id, asset_id, action, target_power_mw,
                    reason, trigger_frequency_hz, duration_seconds,
                    status, issued_at, executed_at
                FROM dispatch_commands
                WHERE id > %s
                ORDER BY id ASC
                LIMIT %s
            """
            params = (last_id, limit)

        with self._db.connection() as conn, conn.cursor() as cur:
            cur.execute(sql, params)
            return [dict(row) for row in cur.fetchall()]

    def fetch_telemetry_since(
        self,
        last_id: int,
        asset_id: str | None = None,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        """Fetch newly inserted telemetry rows strictly after last_id in ascending ID order."""
        if asset_id:
            sql = """
                SELECT
                    id, event_id, asset_id, event_timestamp, ingested_at,
                    power_output_mw, voltage_kv, grid_frequency_hz, temperature_c,
                    state_of_charge_pct, wind_speed_mps, irradiance_wm2,
                    kafka_partition, kafka_offset
                FROM telemetry
                WHERE id > %s AND asset_id = %s
                ORDER BY id ASC
                LIMIT %s
            """
            params: tuple[Any, ...] = (last_id, asset_id, limit)
        else:
            sql = """
                SELECT
                    id, event_id, asset_id, event_timestamp, ingested_at,
                    power_output_mw, voltage_kv, grid_frequency_hz, temperature_c,
                    state_of_charge_pct, wind_speed_mps, irradiance_wm2,
                    kafka_partition, kafka_offset
                FROM telemetry
                WHERE id > %s
                ORDER BY id ASC
                LIMIT %s
            """
            params = (last_id, limit)

        with self._db.connection() as conn, conn.cursor() as cur:
            cur.execute(sql, params)
            return [dict(row) for row in cur.fetchall()]

    def fetch_alerts_since(
        self,
        last_id: int,
        asset_id: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """Fetch newly inserted alerts strictly after last_id in ascending ID order."""
        if asset_id:
            sql = """
                SELECT
                    id, alert_id, event_id, asset_id, rule_name, severity,
                    metric_name, metric_value, threshold_value, message,
                    status, detected_at, resolved_at
                FROM alerts
                WHERE id > %s AND asset_id = %s
                ORDER BY id ASC
                LIMIT %s
            """
            params: tuple[Any, ...] = (last_id, asset_id, limit)
        else:
            sql = """
                SELECT
                    id, alert_id, event_id, asset_id, rule_name, severity,
                    metric_name, metric_value, threshold_value, message,
                    status, detected_at, resolved_at
                FROM alerts
                WHERE id > %s
                ORDER BY id ASC
                LIMIT %s
            """
            params = (last_id, limit)

        with self._db.connection() as conn, conn.cursor() as cur:
            cur.execute(sql, params)
            return [dict(row) for row in cur.fetchall()]
