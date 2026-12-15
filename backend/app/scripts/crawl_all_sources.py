"""Trigger catalog refresh cho TẤT CẢ connection roles=source.

Dùng: docker exec dp_api python -m app.scripts.crawl_all_sources

Service-layer đã có guard: dedup-running, cooldown manual 60s, Dagster GraphQL
launch best-effort. Script này chỉ fan-out + in summary.
"""
from __future__ import annotations

import asyncio
import sys

from sqlalchemy import select

from app.core.database import AsyncSessionLocal
from app.models.connection import Connection
from app.repositories.catalog_repository import (
    CatalogCrawlRunRepository,
    SourceTableCacheRepository,
)
from app.repositories.connection_repository import ConnectionRepository
from app.services.catalog_crawler import CRAWLABLE_DB_TYPES
from app.services.catalog_service import CatalogService


async def main() -> int:
    triggered: list[tuple[str, str, str, str]] = []
    skipped: list[tuple[str, str, str]] = []
    errors: list[tuple[str, str, str]] = []

    async with AsyncSessionLocal() as db:
        rows = (
            await db.execute(
                select(Connection)
                .where(Connection.roles.any("source"))
                .where(Connection.db_type.in_(CRAWLABLE_DB_TYPES))
                .order_by(Connection.db_type, Connection.name)
            )
        ).scalars().all()

        svc = CatalogService(
            conn_repo=ConnectionRepository(db),
            cache_repo=SourceTableCacheRepository(db),
            run_repo=CatalogCrawlRunRepository(db),
        )

        for conn in rows:
            try:
                run = await svc.trigger_refresh(
                    conn.id, trigger_source="manual"
                )
                await db.commit()
                triggered.append(
                    (conn.name, conn.db_type, str(run.id), run.status)
                )
            except Exception as exc:  # noqa: BLE001
                await db.rollback()
                msg = str(exc).splitlines()[0][:120]
                # Conflict (cooldown / dedup) tách ra cho dễ đọc
                if "Vừa crawl" in msg or "dedup" in msg.lower():
                    skipped.append((conn.name, conn.db_type, msg))
                else:
                    errors.append((conn.name, conn.db_type, msg))

    print(f"\n=== SUMMARY ({len(triggered) + len(skipped) + len(errors)} sources) ===")
    print(f"Triggered : {len(triggered)}")
    for name, db_type, rid, st in triggered:
        print(f"  ✓ {db_type:10s} {name:25s} run={rid} status={st}")
    if skipped:
        print(f"Skipped   : {len(skipped)} (cooldown/dedup)")
        for name, db_type, msg in skipped:
            print(f"  ~ {db_type:10s} {name:25s} {msg}")
    if errors:
        print(f"Errors    : {len(errors)}")
        for name, db_type, msg in errors:
            print(f"  ✗ {db_type:10s} {name:25s} {msg}")

    return 0 if not errors else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
