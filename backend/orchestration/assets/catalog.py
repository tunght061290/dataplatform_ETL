"""Dagster op `catalog_sync_op` — Phase 3.6 (D-035 worker isolation).

run_config (Dagster trigger từ FastAPI hoặc schedule):
    ops:
      catalog_sync_op:
        config:
          connection_id: <uuid>
          crawl_run_id: <uuid>

Lifecycle:
1. Mở AsyncSession riêng (Dagster op không có FastAPI session scope)
2. Gọi `run_crawl_job()` → orchestrator handle: mark running → crawl batches
   → upsert cache → cleanup stale → mark success/failed
3. Op return dict metrics (crawled/skipped/stale_removed)

QUY TẮC (giống `seatunnel.py`):
- KHÔNG dùng `from __future__ import annotations` — Dagster 1.8 introspects
  Config qua type hint runtime.
- Per-table error đã handle ở crawler/service; op raise → Dagster mark failed.
"""
import asyncio
from typing import Any
from uuid import UUID

from dagster import Config, OpExecutionContext, op

from app.core.database import AsyncSessionLocal
from app.services.catalog_service import run_crawl_job


class CatalogSyncConfig(Config):
    connection_id: str
    crawl_run_id: str


async def _run(cfg: CatalogSyncConfig) -> dict[str, Any]:
    async with AsyncSessionLocal() as session:
        result = await run_crawl_job(
            session,
            connection_id=UUID(cfg.connection_id),
            crawl_run_id=UUID(cfg.crawl_run_id),
        )
        return result


@op
def catalog_sync_op(
    context: OpExecutionContext, config: CatalogSyncConfig
) -> dict[str, Any]:
    context.log.info(
        f"catalog_sync_op start connection={config.connection_id} "
        f"run={config.crawl_run_id}"
    )
    try:
        result = asyncio.run(_run(config))
        context.log.info(
            f"catalog_sync_op done crawled={result['tables_crawled']} "
            f"skipped={result['tables_skipped']} "
            f"stale_removed={result['stale_removed']}"
        )
        return result
    except Exception as e:
        context.log.error(f"catalog_sync_op failed: {e}")
        raise
