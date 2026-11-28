"""Dagster schedule `catalog_sync_schedule` — Phase 3.6.1 (D-035).

Cron `0 */6 * * *` — chạy mỗi 6h. Tại mỗi tick:
1. Query mọi connection có role='source'
2. Với từng connection: insert `catalog_crawl_runs` row 'pending'
3. Emit `RunRequest` với run_config trỏ tới connection_id + crawl_run_id

D-035 worker isolation: schedule chạy trong dagster-daemon, KHÔNG block
FastAPI. Crawl thật xảy ra trong `catalog_sync_op` (đã có sẵn).

KHÔNG dùng `from __future__ import annotations` — Dagster runtime introspect.
"""
import asyncio
from datetime import datetime, timezone

from dagster import DefaultScheduleStatus, RunRequest, ScheduleEvaluationContext, schedule
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from app.core.config import settings
from app.models.catalog import CatalogCrawlRun
from app.models.connection import Connection
from app.modules.settings.service import SettingsService


async def _read_enabled_flag(session: AsyncSession) -> bool:
    """[2026-05-28 hot-reload] Đọc cờ enabled từ `system_settings` mỗi tick
    để admin bật/tắt từ UI mà KHÔNG cần restart daemon. Fallback về env
    `CATALOG_SCHEDULE_ENABLED` nếu DB row chưa có (deploy lần đầu) hoặc DB
    không truy cập được (catalog_scheduling section trống = chưa cấu hình).

    LƯU Ý: `cron_schedule` arg của Dagster `@schedule` đọc ở module-load time,
    KHÔNG hot-reload được. Đổi cron expression vẫn cần restart `dagster-daemon`.
    """
    try:
        val = await SettingsService(session).get_value("catalog_scheduling", "enabled")
        if val is None:
            return bool(settings.CATALOG_SCHEDULE_ENABLED)
        return bool(val)
    except Exception:  # noqa: BLE001 — schedule tick KHÔNG được throw
        await session.rollback()
        return bool(settings.CATALOG_SCHEDULE_ENABLED)


async def _emit_run_requests(session: AsyncSession) -> list[RunRequest]:
    """Per-tick: lấy source connections + tạo crawl_run pending + RunRequest."""
    requests: list[RunRequest] = []
    # Connection.roles là ARRAY(String) — '@>' contains check
    conns = (
        await session.execute(
            select(Connection).where(Connection.roles.contains(["source"]))
        )
    ).scalars().all()
    if not conns:
        return []

    now = datetime.now(timezone.utc)
    for c in conns:
        # Connection đánh dấu auto_crawl_disabled → có schedule riêng (heavy
        # source). Không đưa vào global schedule để tránh crawl ngoài giờ.
        if (c.crawl_filter or {}).get("auto_crawl_disabled"):
            continue
        run = CatalogCrawlRun(
            connection_id=c.id,
            status="pending",
            trigger_source="schedule",
        )
        session.add(run)
        await session.flush()
        await session.refresh(run)
        requests.append(
            RunRequest(
                # Unique key tránh duplicate RunRequest trong cùng tick.
                run_key=f"catalog-{c.id}-{run.id}",
                run_config={
                    "ops": {
                        "catalog_sync_op": {
                            "config": {
                                "connection_id": str(c.id),
                                "crawl_run_id": str(run.id),
                            }
                        }
                    }
                },
                tags={
                    "connection_id": str(c.id),
                    "crawl_run_id": str(run.id),
                    "trigger_source": "schedule",
                    "scheduled_at": now.isoformat(),
                },
            )
        )
    await session.commit()
    return requests


async def _tick() -> tuple[bool, list[RunRequest]]:
    # One loop and one engine per tick. Two asyncio.run calls on the shared
    # app engine reused a pooled connection bound to the first, closed loop
    # ("attached to a different loop"), so every 6-hourly tick emitted nothing.
    engine = create_async_engine(settings.DATABASE_URL)
    try:
        async with AsyncSession(engine, expire_on_commit=False) as session:
            if not await _read_enabled_flag(session):
                return False, []
            return True, await _emit_run_requests(session)
    finally:
        await engine.dispose()


@schedule(
    # [2026-05-28] Cron + enable đọc từ settings (Layer 3 auto-refresh).
    # Default OFF — bank tự bật ở Settings → Feature Flags sau khi review sizing.
    cron_schedule=settings.CATALOG_SCHEDULE_CRON,
    job_name="catalog_sync_job",
    execution_timezone=settings.APP_TIMEZONE,
    # On/off lives in the settings flag below (hot-reloaded from the UI); a
    # STOPPED Dagster status silently overrode a flag that said "on".
    default_status=DefaultScheduleStatus.RUNNING,
)
def catalog_sync_schedule(context: ScheduleEvaluationContext):
    """Theo `CATALOG_SCHEDULE_CRON`: emit 1 RunRequest cho mỗi source connection.

    Empty list (no source connections, hoặc flag tắt) = skip-tick.

    [2026-05-28 hot-reload] Flag `enabled` đọc từ `system_settings` mỗi tick
    (qua `_read_enabled_flag()`) — admin bật/tắt ở Settings → Lập lịch &
    Tự động hóa → Quét nguồn. Env vẫn là fallback default.
    """
    try:
        enabled, requests = asyncio.run(_tick())
    except Exception as e:  # noqa: BLE001
        context.log.error(f"catalog_sync_schedule failed: {e}")
        return []
    if not enabled:
        context.log.info("catalog_sync_schedule skipped — enabled=False (DB/env)")
    return requests
