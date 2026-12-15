"""Schedule crawl catalog hàng ngày 20:00 cho nguồn auto_crawl_disabled.

Phối hợp với catalog_sync_schedule (mỗi 6h): 6h SKIP các nguồn nặng được
đánh `crawl_filter.auto_crawl_disabled=true` (BSS/CCBS…); schedule này
LÀM PHẦN BỊ BỎ — crawl 20:00 hàng ngày sau giờ làm việc khi tải DB thấp.

KHÔNG dùng `from __future__ import annotations` — Dagster runtime introspect.
"""
import asyncio
from datetime import datetime, timezone

from dagster import RunRequest, ScheduleEvaluationContext, schedule
from sqlalchemy import select

from app.core.config import settings
from app.core.database import AsyncSessionLocal
from app.models.catalog import CatalogCrawlRun
from app.models.connection import Connection
from app.services.catalog_crawler import CRAWLABLE_DB_TYPES


async def _emit_nightly_run_requests() -> list[RunRequest]:
    """Tạo CatalogCrawlRun + RunRequest cho source connection auto_crawl_disabled."""
    requests: list[RunRequest] = []
    async with AsyncSessionLocal() as session:
        conns = (
            await session.execute(
                select(Connection).where(
                    Connection.roles.contains(["source"]),
                    Connection.db_type.in_(CRAWLABLE_DB_TYPES),
                )
            )
        ).scalars().all()

        now = datetime.now(timezone.utc)
        for c in conns:
            # Chỉ crawl nguồn nặng đã opt-out khỏi schedule 6h. Nguồn khác đã
            # được catalog_sync_schedule cover, tránh crawl trùng + tăng tải.
            if not (c.crawl_filter or {}).get("auto_crawl_disabled"):
                continue
            run = CatalogCrawlRun(
                connection_id=c.id,
                status="pending",
                trigger_source="schedule_nightly",
            )
            session.add(run)
            await session.flush()
            await session.refresh(run)
            requests.append(
                RunRequest(
                    run_key=f"catalog-nightly-{c.id}-{run.id}",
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
                        "trigger_source": "schedule_nightly",
                        "scheduled_at": now.isoformat(),
                    },
                )
            )
        await session.commit()
    return requests


@schedule(
    cron_schedule="0 20 * * *",
    job_name="catalog_sync_job",
    execution_timezone=settings.APP_TIMEZONE,
)
def catalog_nightly_schedule(context: ScheduleEvaluationContext):
    """20:00 hàng ngày (Asia/Ho_Chi_Minh) — crawl TẤT CẢ source connections."""
    try:
        return asyncio.run(_emit_nightly_run_requests())
    except Exception as e:  # noqa: BLE001
        context.log.error(f"catalog_nightly_schedule failed: {e}")
        return []
