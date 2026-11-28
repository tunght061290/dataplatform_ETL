"""Reconciliation event-driven sensor — fire after pipeline_run succeeds.

I1 Ingest Reconciliation, Migration 049, pre-tag v1.1.

Pattern
-------
Polling sensor (60s cadence). For each `pipeline_runs` row that
transitioned to `status='success'` since the cursor AND whose pipeline
has `reconciliation_enabled=True`:
1. Apply a 5-minute grace delay (skip runs whose `finished_at` is
   newer than `now - 5min`) — late-arriving rows still flushing to
   Iceberg can otherwise cause spurious UNMATCH.
2. Use the saved business `run_date`, then a saved scheduled occurrence.
   Only legacy runs without either use finished_at in the estate timezone.
   Invalid explicit dates are recorded as ERROR and retried, never replaced
   with a different day.
3. Call `run_reconciliation()` — never raises; logs ERROR row on
   failure.

Cursor = `pipeline_runs.finished_at` ISO string. We pick rows with
`status='success' AND finished_at > cursor`. Mirror of
`dq_after_pipeline_sensor` — same memory `feedback_dagster_sensor_engine_per_tick.md`
applies (fresh engine per tick).

QUY TẮC:
- KHÔNG `from __future__ import annotations` — Dagster strict.
- Fresh engine per tick.
- Per-pipeline failure log + continue, never raise out of evaluate.
"""
import asyncio
import json
import re
from datetime import date, datetime, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

import structlog
from dagster import (DefaultSensorStatus, SensorEvaluationContext, SkipReason,
                     sensor)
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.config import settings
from app.models.pipeline import Pipeline
from app.models.pipeline_run import PipelineRun
from app.services.reconciliation_service import run_reconciliation

logger = structlog.get_logger(__name__)

# Grace window — wait this long after pipeline_run finished_at before
# reconciling, to absorb late-arriving rows still flushing to Iceberg.
_GRACE_SECONDS = 300


class InvalidReconciliationDate(ValueError):
    """The run declares a business date that cannot safely be interpreted."""


def _business_run_date(run: PipelineRun, timezone_name: str) -> str:
    """Keep a waiting/retried run on its saved day, including past midnight."""
    metadata = run.run_metadata
    if metadata is None:
        metadata = {}
    if not isinstance(metadata, dict):
        raise InvalidReconciliationDate("Metadata của run không hợp lệ để xác định ngày đối soát")
    if "run_date" in metadata:
        value = metadata["run_date"]
        if not isinstance(value, str) or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
            raise InvalidReconciliationDate("run_date phải là ngày ISO YYYY-MM-DD hợp lệ")
        try:
            return date.fromisoformat(value).isoformat()
        except ValueError as exc:
            raise InvalidReconciliationDate("run_date phải là ngày ISO YYYY-MM-DD hợp lệ") from exc

    readiness = metadata.get("scheduled_readiness")
    if isinstance(readiness, dict) and "occurrence" in readiness:
        occurrence = readiness["occurrence"]
    elif "scheduled_occurrence" in metadata:
        occurrence = metadata["scheduled_occurrence"]
    else:
        # Historical runs have no saved business identity. Keep the legacy
        # timezone interpretation only when no explicit identity was supplied.
        return run.finished_at.astimezone(ZoneInfo(timezone_name)).date().isoformat()
    if not isinstance(occurrence, str):
        raise InvalidReconciliationDate("Thời điểm lịch đã lưu không hợp lệ")
    try:
        value = datetime.fromisoformat(occurrence.replace("Z", "+00:00"))
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("Missing occurrence timezone")
        return value.astimezone(ZoneInfo(timezone_name)).date().isoformat()
    except ValueError as exc:
        raise InvalidReconciliationDate("Thời điểm lịch đã lưu không hợp lệ") from exc


def _verification_summary(statuses: list[str], *, run_status: str | None = None) -> dict[str, Any]:
    normalized = [str(status).upper() for status in statuses]
    overall = (
        "ERROR" if "ERROR" in normalized
        else "UNMATCH" if "UNMATCH" in normalized
        else "MATCH" if normalized and all(status == "MATCH" for status in normalized)
        else "OBSERVED" if normalized and all(status in {"MATCH", "OBSERVED"} for status in normalized)
        else "NOT_CHECKED"
    )
    if overall == "MATCH" and run_status == "partial_success":
        overall = "PARTIAL_MATCH"
    return {
        "status": overall,
        "scope": "published_tables",
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "checks": len(normalized),
        "match": normalized.count("MATCH"),
        "unmatch": normalized.count("UNMATCH"),
        "error": normalized.count("ERROR"),
    }


async def _run(cursor_iso):
    """Returns (summary, new_cursor). New cursor = max finished_at of
    runs processed this tick, or unchanged if none."""
    summary: dict[str, Any] = {
        "runs_scanned": 0,
        "skipped_grace": 0,
        "skipped_disabled": 0,
        "executed": 0,
        "match": 0,
        "unmatch": 0,
        "error": 0,
        "retry_deferred": 0,
        # Catch-all for any future status classifier returns (e.g. WARN,
        # PARTIAL). Without this the count silently disappears.
        "other": 0,
    }
    engine = create_async_engine(
        settings.DATABASE_URL,
        pool_size=2,
        max_overflow=0,
        pool_pre_ping=True,
    )
    Session = async_sessionmaker(engine, expire_on_commit=False)
    new_cursor = cursor_iso
    cutoff = datetime.now(timezone.utc) - timedelta(seconds=_GRACE_SECONDS)
    try:
        async with Session() as session:
            cursor_dt = (datetime.fromisoformat(cursor_iso)
                         if cursor_iso else None)
            run_stmt = select(PipelineRun).where(
                PipelineRun.status.in_(["success", "partial_success"])
            )
            if cursor_dt is not None:
                run_stmt = run_stmt.where(PipelineRun.finished_at > cursor_dt)
            run_stmt = run_stmt.order_by(PipelineRun.finished_at.asc()).limit(50)
            runs = (await session.execute(run_stmt)).scalars().all()
            summary["runs_scanned"] = len(runs)

            for run in runs:
                if run.finished_at is None:
                    continue
                # Grace gate — leave new_cursor unchanged so we revisit
                # this row next tick when it has aged past the cutoff.
                if run.finished_at > cutoff:
                    summary["skipped_grace"] += 1
                    continue
                pipe = await session.get(Pipeline, run.pipeline_id)
                if pipe is None or not pipe.reconciliation_enabled:
                    summary["skipped_disabled"] += 1
                    new_cursor = run.finished_at.isoformat()
                    continue
                try:
                    ngay = _business_run_date(run, settings.APP_TIMEZONE)
                    # Per-table refactor (migration 061): list-returning API.
                    log_rows = await run_reconciliation(
                        session, pipe,
                        ngay=ngay,
                        pipeline_run=run,
                        flag_scheduled=True,
                        flag_backfill=False,
                    )
                    summary["executed"] += len(log_rows)
                    statuses: list[str] = []
                    for log_row in log_rows:
                        key = log_row.status.lower()
                        statuses.append(str(log_row.status).upper())
                        if key in ("match", "unmatch", "error"):
                            summary[key] += 1
                        else:
                            summary["other"] += 1
                    metadata = dict(run.run_metadata or {})
                    metadata["verification"] = _verification_summary(statuses, run_status=run.status)
                    run.run_metadata = metadata
                    await session.commit()
                except InvalidReconciliationDate as exc:
                    summary["error"] += 1
                    summary["retry_deferred"] += 1
                    logger.warning(
                        "reconciliation_sensor_invalid_business_date",
                        pipeline_id=str(pipe.id),
                        pipeline_run_id=str(run.id),
                        error=str(exc),
                    )
                    metadata = dict(run.run_metadata) if isinstance(run.run_metadata, dict) else {}
                    verification = _verification_summary(["ERROR"], run_status=run.status)
                    verification.update(
                        scope="business_date",
                        pipeline_run_id=str(run.id),
                        failure_code="invalid_business_date",
                        error_message=str(exc),
                        retry_deferred=True,
                    )
                    metadata["verification"] = verification
                    run.run_metadata = metadata
                    try:
                        await session.commit()
                    except Exception as persist_error:  # noqa: BLE001
                        logger.warning(
                            "reconciliation_sensor_date_error_not_saved",
                            pipeline_run_id=str(run.id),
                            error=str(persist_error),
                        )
                        await session.rollback()
                    # Even a persisted validation error must not advance the
                    # cursor. Correcting the explicit date lets the same run
                    # be reconciled on the next tick.
                    break
                except Exception as exc:  # noqa: BLE001
                    summary["error"] += 1
                    summary["retry_deferred"] += 1
                    logger.warning(
                        "reconciliation_sensor_pipeline_failed",
                        pipeline_id=str(pipe.id),
                        pipeline_run_id=str(run.id),
                        error=str(exc),
                    )
                    await session.rollback()
                    # Cursor must not cross a run whose transaction failed.
                    # Stop here so the next sensor tick retries this run; later
                    # rows remain behind the same durable cursor as well.
                    break
                new_cursor = run.finished_at.isoformat()
    finally:
        await engine.dispose()
    return summary, new_cursor


@sensor(
    minimum_interval_seconds=60,
    default_status=DefaultSensorStatus.RUNNING,
    name="reconciliation_trigger_sensor",
)
def reconciliation_trigger_sensor(context: SensorEvaluationContext):
    """Poll pipeline_runs every 60s, run reconciliation for pipelines
    that have `reconciliation_enabled=True` and have aged past the
    grace window.

    Bootstrap: first tick uses cursor=now() so historical runs don't
    backfill-flood the log table on first deploy.
    """
    raw_cursor = context.cursor
    bootstrap = not raw_cursor
    if bootstrap:
        cursor_iso = datetime.now(timezone.utc).isoformat()
    else:
        try:
            cursor_iso = json.loads(raw_cursor)
        except (ValueError, TypeError):
            cursor_iso = raw_cursor

    try:
        summary, new_cursor = asyncio.run(_run(cursor_iso))
    except Exception as exc:  # noqa: BLE001
        context.log.error(f"reconciliation_trigger_sensor fatal: {exc}")
        return SkipReason(f"poll error: {exc}")

    # Bootstrap MUST persist initial cursor — nếu không, mọi tick sau
    # cũng thấy `context.cursor=None`, lại bootstrap=now(), không bao giờ
    # bắt được run nào (filter finished_at > now() luôn empty). Bug live
    # 2026-05-26: sensor stuck null state khiến tab Reconciliation rỗng
    # cho mọi pipeline có recon_enabled mới.
    if bootstrap or (new_cursor and new_cursor != cursor_iso):
        context.update_cursor(json.dumps(new_cursor, default=str))

    context.log.info(
        f"reconciliation runs={summary['runs_scanned']} "
        f"executed={summary['executed']} match={summary['match']} "
        f"unmatch={summary['unmatch']} err={summary['error']} "
        f"grace_skip={summary['skipped_grace']}"
    )
    return SkipReason(
        f"runs={summary['runs_scanned']} executed={summary['executed']}"
    )
