#!/usr/bin/env python3
"""Dagster pre-start: disable idle_session_timeout for dagster_storage DB.

PostgreSQL's idle_session_timeout (set to 10 min in docker-compose) kills idle
connections in the pool. Dagster's webserver can be idle for > 10 min between
user sessions → next run trigger hits a dead connection → "lost connection to
internal DB" error.

Fix: ALTER DATABASE dagster_storage SET idle_session_timeout = 0
This is a DB-level catalog change that persists across restarts and is
idempotent. It only affects dagster_storage, not dataplatform or other DBs.

Uses asyncpg (already in requirements.txt — no extra deps).
Non-fatal: if this fails (PG not ready yet, permission issue), dagster still
starts normally; connections may just drop after 10 min idle.

[2026-05-29] Added after recurring "lost connection" on run trigger.
"""
import asyncio
import os
import sys


async def main() -> None:
    try:
        import asyncpg  # type: ignore[import]
    except ImportError:
        print("[init_dagster_pg] asyncpg not available — skipping", file=sys.stderr)
        return

    pg_url = os.getenv(
        "DATABASE_URL_SYNC",
        "postgresql://root:root_password@postgres:5432/dataplatform",
    )
    # Connect to any DB as superuser — ALTER DATABASE doesn't require being
    # connected to the target DB; it's a catalog-level operation.
    # Strip asyncpg-incompatible params from URL (SQLAlchemy-style prefix).
    url = pg_url.replace("postgresql+asyncpg://", "postgresql://")
    # Point at dagster_storage instead of dataplatform for the connection.
    url = url.rsplit("/", 1)[0] + "/dagster_storage"

    try:
        conn = await asyncpg.connect(url, timeout=10)
        try:
            await conn.execute(
                "ALTER DATABASE dagster_storage SET idle_session_timeout = 0"
            )
            print(
                "[init_dagster_pg] dagster_storage: idle_session_timeout = 0 (disabled)"
            )
        finally:
            await conn.close()
    except Exception as exc:  # noqa: BLE001
        # Non-fatal — print warning and continue. Dagster will start regardless.
        print(
            f"[init_dagster_pg] Warning: could not disable idle_session_timeout "
            f"({type(exc).__name__}: {exc}). Connections may drop after 10 min idle.",
            file=sys.stderr,
        )


if __name__ == "__main__":
    asyncio.run(main())
