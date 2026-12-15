"""Dagster schedule `catalog_sync_schedule` — scheduled source catalog scan.

The Dagster schedule ticks every 5 minutes; the scan cadence itself is the
cron saved in Settings → Quét nguồn (`system_settings` section
`catalog_scheduling`, key `cron`), falling back to `CATALOG_SCHEDULE_CRON`.
Both the cron and the on/off flag are read on every tick, so a change made in
the UI applies within 5 minutes without restarting `dagster-daemon`.

On a tick where the cron has fired since the previous tick:
1. Query mọi connection có role='source'
2. Với từng connection: insert `catalog_crawl_runs` row 'pending'
3. Emit `RunRequest` với run_config trỏ tới connection_id + crawl_run_id

D-035 worker isolation: schedule chạy trong dagster-daemon, KHÔNG block
FastAPI. Crawl thật xảy ra trong `catalog_sync_op` (đã có sẵn).

KHÔNG dùng `from __future__ import annotations` — Dagster runtime introspect.
"""
import asyncio
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from croniter import croniter
from dagster import DefaultScheduleStatus, RunRequest, ScheduleEvaluationContext, schedule
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from app.core.config import settings
from app.models.catalog import CatalogCrawlRun
from app.models.connection import Connection
from app.services.catalog_crawler import CRAWLABLE_DB_TYPES
from app.modules.settings.service import SettingsService


# The Dagster schedule only polls; the real cadence is the configured cron.
TICK_MINUTES = 5
TICK_CRON = f"*/{TICK_MINUTES} * * * *"


async def _read_schedule(session: AsyncSession) -> tuple[bool, str]:
    """Read (enabled, cron) from `system_settings` on every tick.

    Missing values fall back to `CATALOG_SCHEDULE_ENABLED` /
    `CATALOG_SCHEDULE_CRON` (first deploy, nothing saved yet); an unreadable
    DB or an invalid stored cron falls back the same way.
    """
    enabled_val = cron_val = None
    try:
        svc = SettingsService(session)
        enabled_val = await svc.get_value("catalog_scheduling", "enabled")
        cron_val = await svc.get_value("catalog_scheduling", "cron")
    except Exception:  # noqa: BLE001 — schedule tick KHÔNG được throw
        await session.rollback()
    enabled = (
        bool(settings.CATALOG_SCHEDULE_ENABLED) if enabled_val is None else bool(enabled_val)
    )
    cron = str(cron_val).strip() if cron_val else ""
    if not cron or not croniter.is_valid(cron):
        cron = settings.CATALOG_SCHEDULE_CRON
    return enabled, cron


def _due_fire_time(cron: str, tick_time: datetime) -> datetime | None:
    """The cron fire time inside (tick_time - TICK_MINUTES, tick_time], if any.

    Evaluated in `APP_TIMEZONE`, the zone the UI shows schedules in. A cron
    that fires more often than every TICK_MINUTES runs at most once per tick.
    """
    local = tick_time.astimezone(ZoneInfo(settings.APP_TIMEZONE))
    last_fire = croniter(cron, local + timedelta(seconds=1)).get_prev(datetime)
    if last_fire > local - timedelta(minutes=TICK_MINUTES):
        return last_fire
    return None


async def _emit_run_requests(session: AsyncSession, fire_time: datetime) -> list[RunRequest]:
    """Per-tick: lấy source connections + tạo crawl_run pending + RunRequest."""
    requests: list[RunRequest] = []
    # Connection.roles là ARRAY(String) — '@>' contains check. Only types the
    # crawler reads: a snapshot_folder/file source failed its run every night.
    conns = (
        await session.execute(
            select(Connection).where(
                Connection.roles.contains(["source"]),
                Connection.db_type.in_(CRAWLABLE_DB_TYPES),
            )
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
                    "cron_fire_time": fire_time.isoformat(),
                    # dagster.yaml: at most two scheduled crawls at a time.
                    "dp/catalog_sync": "schedule",
                },
            )
        )
    await session.commit()
    return requests


async def _tick(tick_time: datetime) -> tuple[str, list[RunRequest]]:
    """Return (outcome, run requests); outcome explains an empty tick."""
    # One loop and one engine per tick. Two asyncio.run calls on the shared
    # app engine reused a pooled connection bound to the first, closed loop
    # ("attached to a different loop"), so every tick emitted nothing.
    engine = create_async_engine(settings.DATABASE_URL)
    try:
        async with AsyncSession(engine, expire_on_commit=False) as session:
            enabled, cron = await _read_schedule(session)
            if not enabled:
                return "disabled", []
            fire_time = _due_fire_time(cron, tick_time)
            if fire_time is None:
                return f"not due ({cron})", []
            return f"due {fire_time.isoformat()} ({cron})", await _emit_run_requests(
                session, fire_time
            )
    finally:
        await engine.dispose()


@schedule(
    # Polls every TICK_MINUTES; the scan cadence is the cron from Settings →
    # Quét nguồn (fallback CATALOG_SCHEDULE_CRON), re-read on every tick.
    cron_schedule=TICK_CRON,
    job_name="catalog_sync_job",
    execution_timezone=settings.APP_TIMEZONE,
    # On/off lives in the settings flag (hot-reloaded from the UI); a STOPPED
    # Dagster status silently overrode a flag that said "on".
    default_status=DefaultScheduleStatus.RUNNING,
)
def catalog_sync_schedule(context: ScheduleEvaluationContext):
    """Emit 1 RunRequest per source connection when the configured cron fires.

    Empty list (flag off, cron not due, or no source connections) = skip-tick.
    """
    tick_time = context.scheduled_execution_time or datetime.now(timezone.utc)
    try:
        outcome, requests = asyncio.run(_tick(tick_time))
    except Exception as e:  # noqa: BLE001
        context.log.error(f"catalog_sync_schedule failed: {e}")
        return []
    if not requests:
        context.log.debug(f"catalog_sync_schedule skipped — {outcome}")
    return requests
