"""Durable in-app freshness alerts; one alert per late spell of a pipeline.

What the chat had to say about it (02/11/2026): "Bảng chậm nhất đã 16068 phút
chưa có lần nạp thành công; ngưỡng 4320 phút" — readable by nobody, and
measured over October it was also mostly noise. Of five alerts, four went off
while the platform was still retrying a run whose failure the chat had already
seen (on 29/10 V_CEM was "late" at 08:47 and loaded at 08:50), and the fifth
landed between two runs an operator was starting by hand. What it holds to now:

* **Name the table.** Every late table with since when and what its last
  attempt did (`batch_message.format_freshness_alert`), not a minute count.
* **Once per late spell.** `alerted_for` is cleared only when every table is
  fresh again. Adding a table, saving the pipeline or another table becoming
  the oldest does not re-arm it; the pipeline's next success closes the thread.
* **Not while someone is on it.** No alert while a run is in flight or the
  scheduler holds an occurrence for its start condition, nor within
  `_HOLD_AFTER_RUN` of a run the chat was deliberately not told about: one a
  person started, one the platform will retry, one waiting for its source.
  Dagster+ and Databricks likewise hold alerts until the retries are spent.
* **Not between scheduled runs.** A table is late only once a scheduled run
  has come round since its last load. A threshold shorter than the schedule —
  3 days on a monthly pipeline — otherwise called it late for most of every
  month, whatever the loads did.
* **A table never loaded counts.** It used to make the whole pipeline
  "unknown" and silence it: BSS_MONTHLY_INCREMENTAL's DBTT sat 11 days
  late, unreported, because DBTB_NV had not loaded once in a month.

Dagster 1.8 note: do not enable future annotations in sensor modules.
"""

import asyncio
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import structlog
from croniter import croniter
from dagster import DefaultSensorStatus, SensorEvaluationContext, sensor
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.config import settings
from app.models.pipeline import Pipeline
from app.models.pipeline_operations import PipelineOperationPolicy
from app.models.pipeline_run import PipelineRun
from app.modules.notifications.batch_message import freshness_body, freshness_title
from app.modules.notifications.models import Notification
from app.modules.notifications.resolver import SubscriptionResolver
from app.modules.notifications.schemas import NotificationEvent
from app.modules.notifications.operational import _dispatch_operational_event

# Long enough for the reconciler's spaced retries (20, 40, 60 minutes) and
# for an operator's next manual attempt; short enough that a retry which never
# comes still surfaces the same morning.
_HOLD_AFTER_RUN = timedelta(hours=3)
# A run "in flight" for longer than this is a lost row, not work in progress:
# it must not mute the alert for good.
_IN_FLIGHT_LIMIT = timedelta(hours=24)
_IN_FLIGHT = ("pending", "queued", "running", "canceling")
# Runs whose outcome the team chat was deliberately not sent
# (`operational._dispatch_operational_event`).
_QUIET_REASONS = frozenset({"manual_job", "will_retry", "source_wait"})
_LISTED = 6

_TABLES_SQL = text(
    """
    SELECT pt.id::text AS table_id, pt.sink_table AS table_name, pt.created_at,
           GREATEST(pt.last_success_at, s.at) AS last_success_at,
           l.status AS last_status, l.finished_at AS last_finished_at,
           l.error_message AS last_error, l.run_number AS last_run_number
    FROM pipeline_tables pt
    LEFT JOIN LATERAL (
        SELECT max(COALESCE(tr.finished_at, r.finished_at)) AS at
        FROM pipeline_table_runs tr
        JOIN pipeline_runs r ON r.id = tr.run_id
        WHERE tr.pipeline_table_id = pt.id AND tr.status = 'success'
    ) s ON true
    LEFT JOIN LATERAL (
        SELECT tr.status, COALESCE(tr.finished_at, r.finished_at) AS finished_at,
               tr.error_message, r.run_number
        FROM pipeline_table_runs tr
        JOIN pipeline_runs r ON r.id = tr.run_id
        WHERE tr.pipeline_table_id = pt.id
          AND tr.status IN ('success', 'failed', 'partial_success', 'canceled')
        ORDER BY COALESCE(tr.finished_at, r.finished_at) DESC NULLS LAST,
                 r.run_number DESC
        LIMIT 1
    ) l ON true
    WHERE pt.pipeline_id = :pid
    ORDER BY pt.ordinal
    """
)


def _utc(value):
    if value is not None and value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value


def _cron(pipe):
    if str(pipe.schedule_type or "") != "cron":
        return None
    return str(pipe.cron_expression or "").strip() or None


def _is_late(row, cron, limit, now) -> bool:
    since = _utc(row["last_success_at"]) or _utc(row["created_at"])
    if since is None or now - since <= limit:
        return False
    if cron is None:
        return True
    try:
        due = croniter(cron, since.astimezone(ZoneInfo(settings.APP_TIMEZONE))).get_next(datetime)
    except Exception:  # noqa: BLE001 — an unreadable cron is the scheduler's problem
        return True
    return due <= now


def _gate_holding(pipe, cron, now) -> bool:
    """Whether the scheduler is holding an occurrence for its start condition.

    No run exists yet, so nothing else says the pipeline is waiting. Same
    reading as the reconciler and the daily report: a next run time between
    the last occurrence and the following one, refreshed within 30 minutes.
    """
    waiting = _utc(pipe.next_run_at)
    if cron is None or waiting is None:
        return False
    try:
        local = now.astimezone(ZoneInfo(settings.APP_TIMEZONE))
        previous = croniter(cron, local).get_prev(datetime)
        following = croniter(cron, previous).get_next(datetime)
    except Exception:  # noqa: BLE001
        return False
    return previous < waiting < following and waiting > now - timedelta(minutes=30)


def _held(latest, in_flight, now) -> bool:
    """Whether the platform, or a person, is still working on this pipeline."""
    if in_flight:
        return True
    if latest is None:
        return False
    finished = _utc(latest.finished_at) or _utc(latest.started_at)
    if finished is None or now - finished >= _HOLD_AFTER_RUN:
        return False
    if str(latest.triggered_by or "") in {"manual", "api"}:
        return True
    told = ((latest.run_metadata or {}).get("batch_telegram") or {}).get("reason")
    return told in _QUIET_REASONS


def _source_wait(latest) -> bool:
    if latest is None:
        return False
    told = ((latest.run_metadata or {}).get("batch_telegram") or {}).get("reason")
    return told == "source_wait" or str(latest.error_message or "").lstrip().startswith(
        "Readiness timeout"
    )


def _describe(row) -> dict:
    from app.services.batch_failure import describe_batch_failure

    reason = None
    if row["last_error"]:
        described = describe_batch_failure(row["last_error"])
        reason = described.summary + (
            "" if described.code == "BATCH_EXECUTION_FAILED" else f" [{described.code}]"
        )
    stamp = _utc(row["last_success_at"])
    finished = _utc(row["last_finished_at"])
    return {
        "table": row["table_name"],
        "last_success_at": stamp.isoformat() if stamp else None,
        "last": {
            "status": row["last_status"],
            "finished_at": finished.isoformat() if finished else None,
            "run_number": row["last_run_number"],
            "reason": reason,
        } if row["last_status"] else None,
    }


async def _ledger_owed(session) -> set[str]:
    """Tables the period ledger is waiting on (OpenSpec 013): it tells the chat about them itself."""
    from app.modules.period_audit.ledger import OWED_TABLES_SQL

    # A database without migration 133 has no ledger.
    if not await session.scalar(text("SELECT to_regclass('batch_period_audits') IS NOT NULL")):
        return set()
    return {row[0] for row in (await session.execute(text(OWED_TABLES_SQL))).all()}


async def check_freshness(session, pid, now=None):
    now = now or datetime.now(timezone.utc)
    policy = await session.scalar(
        select(PipelineOperationPolicy)
        .where(
            PipelineOperationPolicy.pipeline_id == pid,
        )
        .with_for_update()
    )
    pipe = await session.get(Pipeline, pid)
    if (
        not policy
        or not policy.freshness_minutes
        or not pipe
        or pipe.status != "active"
    ):
        return 0
    rows = (await session.execute(_TABLES_SQL, {"pid": pid})).mappings().all()
    cron = _cron(pipe)
    limit = timedelta(minutes=policy.freshness_minutes)
    owed = await _ledger_owed(session)
    late = [row for row in rows if row["table_id"] not in owed and _is_late(row, cron, limit, now)]
    if not late:
        policy.alerted_for = None
        return 0
    if policy.alerted_for:
        return 0
    in_flight = await session.scalar(
        select(PipelineRun.id).where(
            PipelineRun.pipeline_id == pid,
            PipelineRun.status.in_(_IN_FLIGHT),
            PipelineRun.created_at > now - _IN_FLIGHT_LIMIT,
        ).limit(1)
    )
    latest = await session.scalar(
        select(PipelineRun)
        .where(PipelineRun.pipeline_id == pid)
        .order_by(PipelineRun.created_at.desc())
        .limit(1)
    )
    if _held(latest, in_flight, now) or _gate_holding(pipe, cron, now):
        return 0
    late.sort(key=lambda row: _utc(row["last_success_at"]) or _utc(row["created_at"]))
    following = None
    if cron:
        try:
            following = croniter(
                cron, now.astimezone(ZoneInfo(settings.APP_TIMEZONE))
            ).get_next(datetime).isoformat()
        except Exception:  # noqa: BLE001
            following = None
    data = {
        "system": getattr(settings, "TELEGRAM_SYSTEM_LABEL", ""),
        "threshold_minutes": policy.freshness_minutes,
        "tables_total": len(rows),
        "late_count": len(late),
        "late": [_describe(row) for row in late[:_LISTED]],
        "next_run_at": following,
        "source_wait": _source_wait(latest),
    }
    event = NotificationEvent(
        event_type="PIPELINE_FRESHNESS_LATE",
        severity="warning",
        resource_type="pipeline",
        resource_id=str(pid),
        resource_name=pipe.name,
        owner_user_id=pipe.created_by,
        title=freshness_title(pipe.name, data),
        body="",
        action_url=f"/pipelines/{pid}?tab=operations",
        event_metadata={"pipeline_id": str(pid), "freshness": data},
    )
    event.body = freshness_body(event, now=now)
    recipients = await SubscriptionResolver(session).resolve(event)
    for uid, _channels in recipients:
        session.add(
            Notification(
                user_id=uid,
                event_type=event.event_type,
                severity=event.severity,
                resource_type=event.resource_type,
                resource_id=event.resource_id,
                resource_name=event.resource_name,
                title=event.title,
                body=event.body,
                action_url=event.action_url,
                channels_requested=["in_app"],
                channels_dispatched=["in_app"],
                channels_failed=[],
            )
        )
    # This producer used to bypass team Telegram entirely. The periodic digest
    # independently retains late work even when a one-off notification fails.
    try:
        await _dispatch_operational_event(session, event, {})
    except Exception as exc:
        structlog.get_logger(__name__).warning("freshness_team_delivery_failed", error=type(exc).__name__)
    oldest = _utc(late[0]["last_success_at"]) or _utc(late[0]["created_at"])
    policy.alerted_for = oldest.isoformat()[:100]
    await session.flush()
    return len(recipients)


async def check_all():
    engine = create_async_engine(settings.DATABASE_URL, pool_size=2, max_overflow=0)
    Session = async_sessionmaker(engine, expire_on_commit=False)
    total = 0
    try:
        async with Session() as session:
            ids = (
                await session.scalars(
                    select(PipelineOperationPolicy.pipeline_id).where(
                        PipelineOperationPolicy.freshness_minutes.is_not(None)
                    )
                )
            ).all()
        for pid in ids:
            async with Session() as session:
                total += await check_freshness(session, pid)
                await session.commit()
        return total
    finally:
        await engine.dispose()


@sensor(minimum_interval_seconds=300, default_status=DefaultSensorStatus.RUNNING)
def batch_freshness_sensor(context: SensorEvaluationContext):
    context.log.info(f"Freshness notifications: {asyncio.run(check_all())}")
    return []
