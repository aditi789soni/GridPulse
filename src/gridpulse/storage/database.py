"""PostgreSQL connection pool and schema management."""

import logging
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from types import TracebackType
from typing import Any, Self

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from gridpulse.common.config import REPO_ROOT, Settings, get_settings

logger = logging.getLogger(__name__)


def resolve_default_schema_path() -> Path:
    """Locate 001_init_schema.sql cleanly in both editable dev and containerized installs."""
    candidates = [
        REPO_ROOT / "infra" / "postgres" / "001_init_schema.sql",
        Path.cwd() / "infra" / "postgres" / "001_init_schema.sql",
        Path("/app/infra/postgres/001_init_schema.sql"),
    ]
    for candidate in candidates:
        if candidate.is_file():
            return candidate
    return candidates[0]


DEFAULT_SCHEMA_PATH = resolve_default_schema_path()


class Database:
    """Manages a PostgreSQL connection pool for GridPulse services."""

    def __init__(
        self,
        dsn: str | None = None,
        min_size: int = 1,
        max_size: int = 10,
        open_pool: bool = True,
    ) -> None:
        settings: Settings = get_settings()
        self._dsn = dsn or settings.postgres_dsn
        self._pool = ConnectionPool(
            conninfo=self._dsn,
            min_size=min_size,
            max_size=max_size,
            open=open_pool,
            kwargs={"row_factory": dict_row},
        )
        if open_pool:
            self._pool.wait(timeout=15.0)

    @contextmanager
    def connection(self) -> Iterator[psycopg.Connection[dict[str, Any]]]:
        """Yield a pooled connection that auto-commits on success and rolls back on error."""
        with self._pool.connection() as conn:
            yield conn

    def health_check(self) -> bool:
        """Return True if PostgreSQL responds to a lightweight SELECT 1 probe."""
        try:
            with self.connection() as conn, conn.cursor() as cur:
                cur.execute("SELECT 1 AS ok")
                row = cur.fetchone()
                return bool(row and row["ok"] == 1)
        except Exception:
            logger.exception("PostgreSQL health check failed")
            return False

    def apply_schema(self, schema_path: Path = DEFAULT_SCHEMA_PATH) -> None:
        """Apply the idempotent SQL schema file to the configured database."""
        sql = schema_path.read_text(encoding="utf-8")
        with self.connection() as conn:
            with conn.cursor() as cur:
                cur.execute(sql)
            conn.commit()
        logger.info("Applied PostgreSQL schema", extra={"schema_path": str(schema_path)})

    def close(self) -> None:
        """Close all connections in the pool."""
        self._pool.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.close()
