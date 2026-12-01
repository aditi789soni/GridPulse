"""GridPulse FastAPI REST and Server-Sent Events (SSE) application."""

import asyncio
import json
import logging
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Annotated, Any, Literal
from uuid import UUID, uuid4

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient
from fastapi import FastAPI, HTTPException, Path, Query, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

from gridpulse import __version__
from gridpulse.api.schemas import (
    AlertRecordResponse,
    AlertStatusUpdateRequest,
    AssetResponse,
    DispatchCommandRecordResponse,
    DLQRecordResponse,
    GridDisturbanceRequest,
    GridDisturbanceResponse,
    GridMetricsResponse,
    HealthResponse,
    LatestTelemetrySnapshot,
    PaginatedAlertsResponse,
    PaginatedAssetsResponse,
    PaginatedCommandsResponse,
    PaginatedDLQResponse,
    PaginatedTelemetryResponse,
    TelemetryRecordResponse,
)
from gridpulse.common.config import Settings, get_settings
from gridpulse.common.schemas import (
    AlertSeverity,
    AssetStatus,
    AssetType,
    DispatchAction,
    GridDisturbanceCommand,
)
from gridpulse.dashboard.router import STATIC_DIR as DASHBOARD_STATIC_DIR
from gridpulse.dashboard.router import router as dashboard_router
from gridpulse.storage.database import Database
from gridpulse.storage.queries import GridPulseQueries

logger = logging.getLogger("gridpulse.api")

ASSET_ID_PATTERN = r"^[A-Z0-9_-]{3,32}$"


def _round_opt(value: float | None, digits: int = 4) -> float | None:
    return round(float(value), digits) if value is not None else None


def _row_to_asset_response(row: dict[str, Any]) -> AssetResponse:
    latest = None
    if row.get("latest_event_id") is not None:
        latest = LatestTelemetrySnapshot(
            event_id=row["latest_event_id"],
            event_timestamp=row["latest_event_timestamp"],
            power_output_mw=row["latest_power_output_mw"],
            voltage_kv=row["latest_voltage_kv"],
            grid_frequency_hz=row["latest_grid_frequency_hz"],
            temperature_c=row["latest_temperature_c"],
            state_of_charge_pct=row.get("latest_state_of_charge_pct"),
            wind_speed_mps=row.get("latest_wind_speed_mps"),
            irradiance_wm2=row.get("latest_irradiance_wm2"),
        )
    return AssetResponse(
        asset_id=row["asset_id"],
        name=row["name"],
        asset_type=row["asset_type"],
        region=row["region"],
        rated_capacity_mw=row["rated_capacity_mw"],
        latitude=row["latitude"],
        longitude=row["longitude"],
        status=row["status"],
        updated_at=row["updated_at"],
        open_alerts_count=int(row.get("open_alerts_count", 0)),
        latest_telemetry=latest,
    )


def _metrics_dict_to_response(data: dict[str, Any]) -> GridMetricsResponse:
    return GridMetricsResponse(
        timestamp=datetime.now(tz=UTC),
        total_assets=int(data.get("total_assets", 0)),
        online_assets=int(data.get("online_assets", 0)),
        degraded_assets=int(data.get("degraded_assets", 0)),
        offline_assets=int(data.get("offline_assets", 0)),
        maintenance_assets=int(data.get("maintenance_assets", 0)),
        reporting_assets=int(data.get("reporting_assets", 0)),
        total_rated_capacity_mw=round(float(data.get("total_rated_capacity_mw", 0.0)), 3),
        total_power_output_mw=round(float(data.get("total_power_output_mw", 0.0)), 3),
        wind_power_mw=round(float(data.get("wind_power_mw", 0.0)), 3),
        solar_power_mw=round(float(data.get("solar_power_mw", 0.0)), 3),
        battery_net_power_mw=round(float(data.get("battery_net_power_mw", 0.0)), 3),
        avg_grid_frequency_hz=_round_opt(data.get("avg_grid_frequency_hz"), 4),
        min_grid_frequency_hz=_round_opt(data.get("min_grid_frequency_hz"), 4),
        max_grid_frequency_hz=_round_opt(data.get("max_grid_frequency_hz"), 4),
        avg_voltage_kv=_round_opt(data.get("avg_voltage_kv"), 3),
        avg_temperature_c=_round_opt(data.get("avg_temperature_c"), 2),
        latest_event_timestamp=data.get("latest_event_timestamp"),
        total_telemetry_rows=int(data.get("total_telemetry_rows", 0)),
        telemetry_rows_last_60s=int(data.get("telemetry_rows_last_60s", 0)),
        total_alerts=int(data.get("total_alerts", 0)),
        open_alerts=int(data.get("open_alerts", 0)),
        critical_open_alerts=int(data.get("critical_open_alerts", 0)),
        warning_open_alerts=int(data.get("warning_open_alerts", 0)),
        total_dlq_events=int(data.get("total_dlq_events", 0)),
        total_dispatch_commands=int(data.get("total_dispatch_commands", 0)),
        active_dispatch_commands=int(data.get("active_dispatch_commands", 0)),
        avg_recent_e2e_latency_ms=_round_opt(data.get("avg_recent_e2e_latency_ms"), 2),
    )


def _check_kafka_health(bootstrap_servers: str) -> tuple[bool, int]:
    """Perform a lightweight live Kafka broker connectivity probe."""
    try:
        admin = AdminClient(
            {
                "bootstrap.servers": bootstrap_servers,
                "socket.timeout.ms": 2000,
            }
        )
        metadata = admin.list_topics(timeout=2.0)
        broker_count = len(metadata.brokers)
        return broker_count > 0, broker_count
    except Exception:
        logger.exception("Kafka health check failed")
        return False, 0


def _format_sse(event_name: str, payload: dict[str, Any]) -> str:
    """Serialize a Server-Sent Event frame with JSON payload."""
    data_str = json.dumps(payload, default=str)
    return f"event: {event_name}\ndata: {data_str}\n\n"


def _publish_kafka_command(
    bootstrap_servers: str, topic: str, key: str, payload: bytes
) -> None:
    """Publish a single control-room orchestration command to Kafka synchronously."""
    producer = Producer({"bootstrap.servers": bootstrap_servers, "acks": "all"})
    errors: list[str] = []

    def _on_delivery(err: Any, _msg: Any) -> None:
        if err is not None:
            errors.append(str(err))

    producer.produce(topic=topic, key=key.encode("utf-8"), value=payload, on_delivery=_on_delivery)
    remaining = producer.flush(timeout=5.0)
    if remaining > 0 or errors:
        raise RuntimeError(f"Failed to publish command to {topic}: {errors}")


def create_app(
    postgres_dsn: str | None = None,
    kafka_bootstrap_servers: str | None = None,
) -> FastAPI:
    """Create and configure the GridPulse FastAPI application."""
    settings: Settings = get_settings()
    dsn = postgres_dsn or settings.postgres_dsn
    kafka_servers = kafka_bootstrap_servers or settings.kafka_bootstrap_servers

    @asynccontextmanager
    async def lifespan(app_instance: FastAPI) -> AsyncIterator[None]:
        db = Database(dsn=dsn, min_size=2, max_size=12)
        app_instance.state.db = db
        app_instance.state.queries = GridPulseQueries(db)
        app_instance.state.kafka_bootstrap_servers = kafka_servers
        app_instance.state.kafka_commands_topic = settings.kafka_commands_topic
        logger.info(
            "GridPulse FastAPI service started",
            extra={
                "version": __version__,
                "kafka_bootstrap_servers": kafka_servers,
                "postgres_host": settings.postgres_host,
            },
        )
        try:
            yield
        finally:
            db.close()
            logger.info("GridPulse FastAPI service shut down cleanly")

    app = FastAPI(
        title="GridPulse API",
        description=(
            "Real-Time Renewable Energy Grid Telemetry Ingestion and Orchestration API. "
            "Serves live asset status, 50 Hz telemetry history, anomaly alerts, "
            "grid-wide metrics, and Server-Sent Events (SSE) live streams backed by PostgreSQL."
        ),
        version=__version__,
        lifespan=lifespan,
        docs_url="/docs",
        redoc_url="/redoc",
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=settings.cors_origins_list,
        allow_credentials=False,
        allow_methods=["GET", "POST", "PATCH", "OPTIONS"],
        allow_headers=["Content-Type", "X-Request-ID"],
    )

    @app.middleware("http")
    async def observability_and_security_headers(request: Request, call_next: Any) -> Any:
        request_id = request.headers.get("X-Request-ID") or uuid4().hex[:12]
        start = time.perf_counter()
        try:
            response = await call_next(request)
        except Exception:
            duration_ms = round((time.perf_counter() - start) * 1000.0, 2)
            logger.exception(
                "Unhandled API exception",
                extra={
                    "request_id": request_id,
                    "method": request.method,
                    "path": request.url.path,
                    "duration_ms": duration_ms,
                },
            )
            return JSONResponse(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                content={"detail": "Internal server error", "request_id": request_id},
            )

        duration_ms = round((time.perf_counter() - start) * 1000.0, 2)
        response.headers["X-Request-ID"] = request_id
        response.headers["X-Process-Time-Ms"] = f"{duration_ms:.2f}"
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["X-Frame-Options"] = "DENY"
        response.headers["Referrer-Policy"] = "strict-origin-when-cross-origin"

        logger.info(
            "HTTP request completed",
            extra={
                "request_id": request_id,
                "method": request.method,
                "path": request.url.path,
                "status_code": response.status_code,
                "duration_ms": duration_ms,
            },
        )
        return response

    def _get_queries(request: Request) -> GridPulseQueries:
        return request.app.state.queries

    @app.get(
        "/health",
        response_model=HealthResponse,
        tags=["System"],
        summary="Live PostgreSQL and Apache Kafka health check",
    )
    async def get_health(request: Request) -> JSONResponse:
        db: Database = request.app.state.db
        pg_ok = await asyncio.to_thread(db.health_check)
        kafka_ok, broker_count = await asyncio.to_thread(
            _check_kafka_health, request.app.state.kafka_bootstrap_servers
        )
        healthy = pg_ok and kafka_ok
        payload = HealthResponse(
            status="healthy" if healthy else "degraded",
            version=__version__,
            timestamp=datetime.now(tz=UTC),
            postgres_connected=pg_ok,
            kafka_connected=kafka_ok,
            kafka_broker_count=broker_count,
        )
        http_code = status.HTTP_200_OK if healthy else status.HTTP_503_SERVICE_UNAVAILABLE
        return JSONResponse(status_code=http_code, content=payload.model_dump(mode="json"))

    @app.get(
        "/assets",
        response_model=PaginatedAssetsResponse,
        tags=["Assets"],
        summary="List renewable energy assets with latest telemetry and filtering",
    )
    async def list_assets(
        request: Request,
        asset_type: Annotated[AssetType | None, Query(description="Filter by asset category")] = None,
        region: Annotated[
            str | None,
            Query(min_length=2, max_length=64, pattern=r"^[a-z0-9-]+$", description="Grid region"),
        ] = None,
        asset_status: Annotated[
            AssetStatus | None, Query(alias="status", description="Filter by operational status")
        ] = None,
        search: Annotated[
            str | None,
            Query(min_length=1, max_length=64, description="Substring match on asset_id or name"),
        ] = None,
        limit: Annotated[int, Query(ge=1, le=200, description="Page size")] = 50,
        offset: Annotated[int, Query(ge=0, description="Pagination offset")] = 0,
    ) -> PaginatedAssetsResponse:
        queries = _get_queries(request)
        rows, total = await asyncio.to_thread(
            queries.list_assets,
            asset_type=asset_type.value if asset_type else None,
            region=region,
            status=asset_status.value if asset_status else None,
            search=search,
            limit=limit,
            offset=offset,
        )
        return PaginatedAssetsResponse(
            items=[_row_to_asset_response(row) for row in rows],
            total=total,
            limit=limit,
            offset=offset,
        )

    @app.get(
        "/assets/{asset_id}",
        response_model=AssetResponse,
        tags=["Assets"],
        summary="Get details and latest telemetry for a specific asset",
        responses={404: {"description": "Asset not found"}},
    )
    async def get_asset(
        request: Request,
        asset_id: Annotated[
            str, Path(pattern=ASSET_ID_PATTERN, description="Unique asset ID (e.g. WIND-001)")
        ],
    ) -> AssetResponse:
        queries = _get_queries(request)
        row = await asyncio.to_thread(queries.get_asset, asset_id)
        if row is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Asset '{asset_id}' not found",
            )
        return _row_to_asset_response(row)

    @app.get(
        "/assets/{asset_id}/telemetry",
        response_model=PaginatedTelemetryResponse,
        tags=["Telemetry"],
        summary="Query historical time-series telemetry for an asset",
        responses={
            400: {"description": "Invalid time window"},
            404: {"description": "Asset not found"},
        },
    )
    async def get_asset_telemetry(
        request: Request,
        asset_id: Annotated[
            str, Path(pattern=ASSET_ID_PATTERN, description="Unique asset ID (e.g. WIND-001)")
        ],
        start_time: Annotated[
            datetime | None, Query(description="Inclusive ISO-8601 UTC start timestamp")
        ] = None,
        end_time: Annotated[
            datetime | None, Query(description="Inclusive ISO-8601 UTC end timestamp")
        ] = None,
        limit: Annotated[int, Query(ge=1, le=1000, description="Page size")] = 100,
        offset: Annotated[int, Query(ge=0, description="Pagination offset")] = 0,
    ) -> PaginatedTelemetryResponse:
        if start_time is not None and end_time is not None and start_time > end_time:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="start_time must be less than or equal to end_time",
            )

        queries = _get_queries(request)
        exists = await asyncio.to_thread(queries.asset_exists, asset_id)
        if not exists:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Asset '{asset_id}' not found",
            )

        rows, total = await asyncio.to_thread(
            queries.get_asset_telemetry,
            asset_id=asset_id,
            start_time=start_time,
            end_time=end_time,
            limit=limit,
            offset=offset,
        )
        return PaginatedTelemetryResponse(
            asset_id=asset_id,
            items=[TelemetryRecordResponse(**row) for row in rows],
            total=total,
            limit=limit,
            offset=offset,
        )

    @app.get(
        "/alerts/active",
        response_model=PaginatedAlertsResponse,
        tags=["Alerts"],
        summary="List currently active (open) grid anomaly alerts",
    )
    async def get_active_alerts(
        request: Request,
        severity: Annotated[AlertSeverity | None, Query(description="Filter by severity")] = None,
        rule_name: Annotated[
            str | None,
            Query(min_length=2, max_length=64, pattern=r"^[a-z_]+$", description="Anomaly rule"),
        ] = None,
        asset_id: Annotated[
            str | None, Query(pattern=ASSET_ID_PATTERN, description="Filter by asset ID")
        ] = None,
        limit: Annotated[int, Query(ge=1, le=500, description="Page size")] = 50,
        offset: Annotated[int, Query(ge=0, description="Pagination offset")] = 0,
    ) -> PaginatedAlertsResponse:
        queries = _get_queries(request)
        rows, total = await asyncio.to_thread(
            queries.list_alerts,
            status="open",
            severity=severity.value if severity else None,
            rule_name=rule_name,
            asset_id=asset_id,
            limit=limit,
            offset=offset,
        )
        return PaginatedAlertsResponse(
            items=[AlertRecordResponse(**row) for row in rows],
            total=total,
            limit=limit,
            offset=offset,
        )

    @app.get(
        "/alerts",
        response_model=PaginatedAlertsResponse,
        tags=["Alerts"],
        summary="Query anomaly alert history with status, severity, rule, asset, and time filters",
        responses={400: {"description": "Invalid time window"}},
    )
    async def list_alerts(
        request: Request,
        alert_status: Annotated[
            Literal["open", "acknowledged", "resolved"] | None,
            Query(alias="status", description="Filter by alert status"),
        ] = None,
        severity: Annotated[AlertSeverity | None, Query(description="Filter by severity")] = None,
        rule_name: Annotated[
            str | None,
            Query(min_length=2, max_length=64, pattern=r"^[a-z_]+$", description="Anomaly rule"),
        ] = None,
        asset_id: Annotated[
            str | None, Query(pattern=ASSET_ID_PATTERN, description="Filter by asset ID")
        ] = None,
        start_time: Annotated[
            datetime | None, Query(description="Inclusive start detection timestamp")
        ] = None,
        end_time: Annotated[
            datetime | None, Query(description="Inclusive end detection timestamp")
        ] = None,
        limit: Annotated[int, Query(ge=1, le=500, description="Page size")] = 50,
        offset: Annotated[int, Query(ge=0, description="Pagination offset")] = 0,
    ) -> PaginatedAlertsResponse:
        if start_time is not None and end_time is not None and start_time > end_time:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="start_time must be less than or equal to end_time",
            )

        queries = _get_queries(request)
        rows, total = await asyncio.to_thread(
            queries.list_alerts,
            status=alert_status,
            severity=severity.value if severity else None,
            rule_name=rule_name,
            asset_id=asset_id,
            start_time=start_time,
            end_time=end_time,
            limit=limit,
            offset=offset,
        )
        return PaginatedAlertsResponse(
            items=[AlertRecordResponse(**row) for row in rows],
            total=total,
            limit=limit,
            offset=offset,
        )

    @app.patch(
        "/alerts/{alert_id}",
        response_model=AlertRecordResponse,
        tags=["Alerts"],
        summary="Acknowledge, resolve, or reopen a detected alert",
        responses={404: {"description": "Alert not found"}},
    )
    async def update_alert_status(
        request: Request,
        alert_id: UUID,
        body: AlertStatusUpdateRequest,
    ) -> AlertRecordResponse:
        queries = _get_queries(request)
        updated = await asyncio.to_thread(queries.update_alert_status, alert_id, body.status)
        if updated is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Alert '{alert_id}' not found",
            )
        return AlertRecordResponse(**updated)

    @app.get(
        "/dlq",
        response_model=PaginatedDLQResponse,
        tags=["Pipeline"],
        summary="Inspect rejected malformed messages stored in the Dead-Letter Queue audit table",
    )
    async def list_dlq_events(
        request: Request,
        limit: Annotated[int, Query(ge=1, le=200, description="Page size")] = 50,
        offset: Annotated[int, Query(ge=0, description="Pagination offset")] = 0,
    ) -> PaginatedDLQResponse:
        queries = _get_queries(request)
        rows, total = await asyncio.to_thread(queries.list_dlq_events, limit=limit, offset=offset)
        return PaginatedDLQResponse(
            items=[DLQRecordResponse(**row) for row in rows],
            total=total,
            limit=limit,
            offset=offset,
        )

    @app.get(
        "/commands",
        response_model=PaginatedCommandsResponse,
        tags=["Orchestration"],
        summary="List autonomous BESS dispatch commands issued to stabilize grid frequency",
    )
    async def list_dispatch_commands(
        request: Request,
        action: Annotated[DispatchAction | None, Query(description="Filter by dispatch action")] = None,
        asset_id: Annotated[
            str | None, Query(pattern=ASSET_ID_PATTERN, description="Filter by BESS asset ID")
        ] = None,
        limit: Annotated[int, Query(ge=1, le=200, description="Page size")] = 50,
        offset: Annotated[int, Query(ge=0, description="Pagination offset")] = 0,
    ) -> PaginatedCommandsResponse:
        queries = _get_queries(request)
        rows, total = await asyncio.to_thread(
            queries.list_dispatch_commands,
            action=action.value if action else None,
            asset_id=asset_id,
            limit=limit,
            offset=offset,
        )
        return PaginatedCommandsResponse(
            items=[DispatchCommandRecordResponse(**row) for row in rows],
            total=total,
            limit=limit,
            offset=offset,
        )

    @app.post(
        "/orchestration/disturbance",
        response_model=GridDisturbanceResponse,
        status_code=status.HTTP_202_ACCEPTED,
        tags=["Orchestration"],
        summary="Publish a controlled 50 Hz frequency disturbance to test closed-loop BESS auto-dispatch",
    )
    async def trigger_grid_disturbance(
        request: Request,
        body: GridDisturbanceRequest,
    ) -> GridDisturbanceResponse:
        cmd = GridDisturbanceCommand(delta_hz=body.delta_hz, reason=body.reason)
        topic = request.app.state.kafka_commands_topic
        await asyncio.to_thread(
            _publish_kafka_command,
            request.app.state.kafka_bootstrap_servers,
            topic,
            "GRID-FREQ",
            cmd.model_dump_json().encode("utf-8"),
        )
        logger.warning(
            "Published controlled frequency disturbance command to Kafka",
            extra={
                "command_id": str(cmd.command_id),
                "topic": topic,
                "delta_hz": cmd.delta_hz,
                "reason": cmd.reason,
            },
        )
        return GridDisturbanceResponse(
            command_id=cmd.command_id,
            topic=topic,
            delta_hz=cmd.delta_hz,
            reason=cmd.reason,
            issued_at=cmd.issued_at,
        )

    @app.get(
        "/metrics",
        response_model=GridMetricsResponse,
        tags=["Metrics"],
        summary="Live grid generation, 50 Hz frequency, alert counts, and ingestion metrics",
    )
    async def get_metrics(request: Request) -> GridMetricsResponse:
        queries = _get_queries(request)
        data = await asyncio.to_thread(queries.get_grid_metrics)
        return _metrics_dict_to_response(data)

    @app.get(
        "/stream/live",
        tags=["Real-Time Stream"],
        summary="Server-Sent Events (SSE) stream of live telemetry and anomaly alerts",
        description=(
            "Streams real-time `snapshot`, `telemetry`, `alert`, and `heartbeat` SSE events "
            "directly from PostgreSQL as the ingestion engine persists incoming Kafka data."
        ),
    )
    async def stream_live_events(
        request: Request,
        asset_id: Annotated[
            str | None,
            Query(pattern=ASSET_ID_PATTERN, description="Optional single asset_id filter"),
        ] = None,
        poll_interval_ms: Annotated[
            int, Query(ge=200, le=5000, description="Database poll interval in milliseconds")
        ] = 1000,
        max_events: Annotated[
            int | None,
            Query(ge=1, le=5000, description="Optional event cap before closing the SSE stream"),
        ] = None,
    ) -> StreamingResponse:
        queries = _get_queries(request)
        poll_seconds = poll_interval_ms / 1000.0

        async def event_generator() -> AsyncIterator[str]:
            emitted = 0
            last_tel_id, last_alert_id, last_cmd_id = await asyncio.to_thread(
                queries.get_latest_stream_cursors
            )

            # Send immediate live metrics snapshot upon connection
            metrics_data = await asyncio.to_thread(queries.get_grid_metrics)
            snapshot_payload = _metrics_dict_to_response(metrics_data).model_dump(mode="json")
            yield _format_sse("snapshot", snapshot_payload)
            emitted += 1
            if max_events is not None and emitted >= max_events:
                return

            while True:
                if await request.is_disconnected():
                    break

                await asyncio.sleep(poll_seconds)

                if await request.is_disconnected():
                    break

                new_telemetry = await asyncio.to_thread(
                    queries.fetch_telemetry_since, last_tel_id, asset_id, 200
                )
                new_alerts = await asyncio.to_thread(
                    queries.fetch_alerts_since, last_alert_id, asset_id, 100
                )
                new_commands = await asyncio.to_thread(
                    queries.fetch_commands_since, last_cmd_id, asset_id, 50
                )

                sent_any = False

                for row in new_telemetry:
                    last_tel_id = max(last_tel_id, int(row["id"]))
                    model = TelemetryRecordResponse(**row)
                    yield _format_sse("telemetry", model.model_dump(mode="json"))
                    emitted += 1
                    sent_any = True
                    if max_events is not None and emitted >= max_events:
                        return

                for row in new_alerts:
                    last_alert_id = max(last_alert_id, int(row["id"]))
                    model = AlertRecordResponse(**row)
                    yield _format_sse("alert", model.model_dump(mode="json"))
                    emitted += 1
                    sent_any = True
                    if max_events is not None and emitted >= max_events:
                        return

                for row in new_commands:
                    last_cmd_id = max(last_cmd_id, int(row["id"]))
                    model = DispatchCommandRecordResponse(**row)
                    yield _format_sse("command", model.model_dump(mode="json"))
                    emitted += 1
                    sent_any = True
                    if max_events is not None and emitted >= max_events:
                        return

                if not sent_any:
                    yield _format_sse(
                        "heartbeat",
                        {
                            "timestamp": datetime.now(tz=UTC).isoformat(),
                            "last_telemetry_id": last_tel_id,
                            "last_alert_id": last_alert_id,
                            "last_command_id": last_cmd_id,
                        },
                    )
                    emitted += 1
                    if max_events is not None and emitted >= max_events:
                        return

        return StreamingResponse(
            event_generator(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )

    app.mount(
        "/static",
        StaticFiles(directory=str(DASHBOARD_STATIC_DIR)),
        name="dashboard-static",
    )
    app.include_router(dashboard_router)

    return app


app = create_app()
