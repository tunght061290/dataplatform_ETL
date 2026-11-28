"""When the next part of a reload campaign may start.

The nightly schedules own the sources; a reload takes what is left. A part
used to be queued as soon as the previous one ended, then waited up to 90
minutes on a busy source and failed, pausing the campaign — so the history
reloads of 27-29/09/2026 ran from an external script instead. Now a part is
not queued at all while:

1. the clock is inside the campaign's quiet window;
2. an older running campaign on the same source connection is not finished
   (one queue per connection, first come first served);
3. a schedule on the same connection is due within `yield_minutes`, or held
   past its time waiting for a source flag;
4. any run is using the source connection.

The reason is kept on the campaign so the page can say what it waits for.
"""
from __future__ import annotations

from datetime import datetime, time, timedelta
from typing import Any, Optional
from zoneinfo import ZoneInfo

from sqlalchemy import select

from app.core.config import settings
from app.models.pipeline import Pipeline
from app.models.pipeline_operations import BatchBackfill
from app.models.pipeline_run import PipelineRun

IN_FLIGHT = ("queued", "pending", "running", "waiting_source", "canceling")


def default_policy() -> dict[str, Any]:
    window = (settings.BATCH_BACKFILL_QUIET_WINDOW or "").strip()
    quiet_from, _, quiet_to = window.partition("-")
    return {
        "quiet_from": quiet_from.strip() or None,
        "quiet_to": quiet_to.strip() or None,
        "yield_minutes": settings.BATCH_BACKFILL_YIELD_MINUTES,
    }


def _clock(text: str) -> time:
    hours, minutes = text.split(":")
    return time(int(hours), int(minutes))


def _local(moment: datetime) -> datetime:
    return moment.astimezone(ZoneInfo(settings.APP_TIMEZONE))


def in_quiet_window(policy: dict[str, Any], now: datetime) -> bool:
    if not policy.get("quiet_from") or not policy.get("quiet_to"):
        return False
    start, end = _clock(policy["quiet_from"]), _clock(policy["quiet_to"])
    current = _local(now).time()
    if start == end:
        return False
    if start < end:
        return start <= current < end
    return current >= start or current < end  # crosses midnight


async def wait_reason(session, campaign, pipe, now: datetime) -> Optional[str]:
    """Why the next part may not start now, or None when it may."""
    policy = campaign.policy or default_policy()
    if in_quiet_window(policy, now):
        return (
            f"Ngoài giờ cho phép: đợt không chạy trong khung "
            f"{policy['quiet_from']}–{policy['quiet_to']}."
        )
    connection = pipe.source_connection_id
    older = (
        await session.execute(
            select(BatchBackfill.name, Pipeline.name)
            .join(Pipeline, Pipeline.id == BatchBackfill.pipeline_id)
            .where(
                Pipeline.source_connection_id == connection,
                BatchBackfill.status == "running",
                BatchBackfill.id != campaign.id,
                BatchBackfill.created_at < campaign.created_at,
            )
            .order_by(BatchBackfill.created_at)
            .limit(1)
        )
    ).first()
    if older:
        return f"Xếp hàng sau đợt '{older[0]}' (pipeline {older[1]}) trên cùng nguồn."
    horizon = now + timedelta(minutes=int(policy.get("yield_minutes") or 0))
    due = (
        await session.execute(
            select(Pipeline.name, Pipeline.next_run_at)
            .where(
                Pipeline.source_connection_id == connection,
                Pipeline.status == "active",
                Pipeline.schedule_type == "cron",
                Pipeline.next_run_at.is_not(None),
                Pipeline.next_run_at <= horizon,
            )
            .order_by(Pipeline.next_run_at)
            .limit(1)
        )
    ).first()
    if due:
        at = _local(due[1]).strftime("%H:%M %d/%m")
        if due[1] <= now:
            return f"Lịch của pipeline {due[0]} (đến hạn {at}) chưa chạy xong phần chờ điều kiện nguồn."
        return f"Nhường lịch chạy của pipeline {due[0]} lúc {at}."
    busy = (
        await session.execute(
            select(Pipeline.name, PipelineRun.run_number, PipelineRun.status)
            .join(Pipeline, Pipeline.id == PipelineRun.pipeline_id)
            .where(
                Pipeline.source_connection_id == connection,
                PipelineRun.status.in_(IN_FLIGHT),
            )
            .order_by(PipelineRun.created_at)
            .limit(1)
        )
    ).first()
    if busy:
        return f"Nguồn đang được pipeline {busy[0]} dùng (run #{busy[1]}, {busy[2]})."
    return None
