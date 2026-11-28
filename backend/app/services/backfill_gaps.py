"""Slices a sliced incremental target is missing, and why each one is.

Expected values come from the schedule (`backfill_slices`), present values from
the target itself, and the last attempt at each value from the runs' recorded
`ingest_windows`. A value not at the target is:

- ``scheduled`` — a coming fire loads it anyway (a monthly period fired on the
  5th, 7th and 9th; the second day of a two-day window);
- ``pending`` — no scheduled run has finished since the fire that owns it (held
  for a source flag, still running);
- ``missing`` — everything that could have loaded it is over: reload it.

What was owed is judged by the configuration in force at each fire — the cron
and the table's slice expression of that time, from the pipeline's recorded
revisions — and only from when the table joined the pipeline. A stretch whose
configuration was never recorded (before revisions were kept) is not guessed:
its slices are listed as ``unknown``, never offered as missing.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Optional
from zoneinfo import ZoneInfo

from sqlalchemy import func, select

from app.core.config import settings
from app.models.pipeline_operations import PipelineRevision
from app.models.pipeline_run import PipelineRun
from app.models.pipeline_table import PipelineTableRun
from app.services import backfill_slices as slices
from app.services.batch_run_contract import requested_window
from app.services.starrocks_watermark import query_watermark_values
from app.templating.sql_render import SqlRenderError

TERMINAL = ("success", "failed", "partial_success", "canceled")
MAX_DAYS = 400


def default_window(pipe, now: datetime) -> tuple[date, date]:
    """From the day the pipeline was created — history before it is not its
    schedule's (BI keeps only month-ends of past months) — to today."""
    tz = ZoneInfo(settings.APP_TIMEZONE)
    today = now.astimezone(tz).date()
    created = pipe.created_at.astimezone(tz).date() if pipe.created_at else today
    return max(created, today - timedelta(days=MAX_DAYS)), today


async def last_scheduled_finish(session, pipe) -> Optional[datetime]:
    """Start of the latest finished run that could have loaded a fired slice:
    a scheduled one when the pipeline has a cron, any run otherwise."""
    statement = select(func.max(PipelineRun.created_at)).where(
        PipelineRun.pipeline_id == pipe.id, PipelineRun.status.in_(TERMINAL)
    )
    if slices.schedule_cron(pipe):
        statement = statement.where(PipelineRun.triggered_by == "schedule")
    return await session.scalar(statement)


async def _attempts(session, table, since: datetime) -> dict[str, dict[str, Any]]:
    """Value → the latest table run that was asked to load it."""
    rows = (
        await session.execute(
            select(
                PipelineTableRun.status,
                PipelineTableRun.rows_written,
                PipelineRun.id,
                PipelineRun.run_number,
                PipelineRun.created_at,
                PipelineRun.run_metadata,
            )
            .join(PipelineRun, PipelineRun.id == PipelineTableRun.run_id)
            .where(
                PipelineTableRun.pipeline_table_id == table.id,
                PipelineRun.created_at >= since,
            )
            .order_by(PipelineRun.created_at)
        )
    ).all()
    out: dict[str, dict[str, Any]] = {}
    for status, rows_written, run_id, number, created, metadata in rows:
        window = requested_window(SimpleNamespace(run_metadata=metadata, created_at=created), table)
        if window is None:
            continue
        try:
            values = slices.enumerate_values(window[0], window[1], table.watermark_value_kind)
        except (ValueError, KeyError):
            continue
        attempt = {
            "run_id": str(run_id), "run_number": number, "status": status,
            "rows_written": rows_written, "at": created,
        }
        for value in values:
            out[value] = attempt
    return out


# The first revision is the creation's when written this close to it.
_CREATION_SLACK = timedelta(minutes=10)


async def config_history(session, pipe, tables) -> list[tuple[datetime, Optional[datetime], Optional[dict]]]:
    """``[(from, until, configuration or None)]`` covering the pipeline's life.

    None marks a stretch whose configuration was not recorded. Revisions are
    written at creation and around every edit (`record_revision`), so each one
    is in force from its own time until the next.
    """
    from app.services.pipeline_operations import configuration

    created = pipe.created_at
    current = configuration(pipe, tables)
    revisions = (
        await session.execute(
            select(PipelineRevision.version, PipelineRevision.created_at, PipelineRevision.config)
            .where(PipelineRevision.pipeline_id == pipe.id)
            .order_by(PipelineRevision.version)
        )
    ).all()
    if not revisions:
        if int(pipe.version or 1) <= 1:
            return [(created, None, current)]  # never edited: today's is its only one
        edited = pipe.updated_at or created
        return [(created, edited, None), (edited, None, current)]
    out: list[tuple[datetime, Optional[datetime], Optional[dict]]] = []
    first_version, first_at, _cfg = revisions[0]
    start = created
    if first_version != 1 and first_at - created > _CREATION_SLACK:
        out.append((created, first_at, None))
        start = first_at
    for index, (version, at, config) in enumerate(revisions):
        begins = start if index == 0 else at
        ends = revisions[index + 1][1] if index + 1 < len(revisions) else None
        out.append((begins, ends, config))
    last_version = revisions[-1][0]
    if int(pipe.version or 1) > int(last_version) and pipe.updated_at:
        # Edited after the last recorded revision: in force since that edit.
        begins, _ends, config = out[-1]
        out[-1] = (begins, pipe.updated_at, config)
        out.append((pipe.updated_at, None, current))
    return out


def _table_as_configured(config: dict, table) -> Optional[SimpleNamespace]:
    """The table's settings in ``config``, or None when it was not part of it."""
    for row in config.get("tables") or []:
        if (
            str(row.get("sink_table") or "").casefold() == str(table.sink_table).casefold()
            and str(row.get("source_table") or "").casefold() == str(table.source_table).casefold()
        ):
            return SimpleNamespace(**{**row, "id": table.id})
    return None


def owed_values(history, pipe, table, since: date, until: date, now: datetime):
    """``(owed, unknown)``: value → the last past fire that should have loaded
    it, under the configuration then in force; and the values today's
    configuration would put in stretches whose own was not recorded."""
    tz = slices._tz()
    lo = datetime.combine(since, datetime.min.time(), tz)
    hi = min(datetime.combine(until, datetime.max.time(), tz), now.astimezone(tz))
    def day_of(moment: datetime) -> datetime:
        return datetime.combine(moment.astimezone(tz).date(), datetime.min.time(), tz)

    # A pipeline or table owes from the start of the day it was created, as the
    # report always counted; a configuration change takes effect when it was made.
    joined = getattr(table, "created_at", None)
    owed: dict[str, datetime] = {}
    unknown: dict[str, datetime] = {}
    for index, (begins, ends, config) in enumerate(history):
        start = max(lo, day_of(begins) if index == 0 else begins.astimezone(tz))
        if joined is not None:
            start = max(start, day_of(joined))
        end = min(hi, ends.astimezone(tz) - timedelta(microseconds=1)) if ends else hi
        if end < start:
            continue
        if config is None:
            as_of, setup, into = pipe, table, unknown
        else:
            setup = _table_as_configured(config, table)
            if setup is None:
                continue  # the table was not in the pipeline then
            as_of = SimpleNamespace(
                cron_expression=config.get("cron_expression"),
                schedule_type=config.get("schedule_type"),
                sync_mode=config.get("sync_mode") or pipe.sync_mode,
            )
            if slices.unsupported_reason(as_of, setup):
                continue  # not a sliced table then: nothing was owed
            into = owed
        for fire in slices.fires(as_of, start - timedelta(microseconds=1), end):
            for value in slices.slice_values(
                setup.watermark_initial, setup.watermark_value_kind, fire.date(),
            ):
                into[value] = fire
    for value in owed:
        unknown.pop(value, None)
    return owed, unknown


async def table_gaps(
    session, pipe, table, since: date, until: date, now: datetime,
    finished_at: Optional[datetime], history,
) -> dict[str, Any]:
    out: dict[str, Any] = {
        "table_id": str(table.id),
        "source_table": table.source_table,
        "sink_table": table.sink_table,
        "watermark_column": table.watermark_column,
        "value_kind": table.watermark_value_kind,
        "grain": slices.GRAIN.get(table.watermark_value_kind or ""),
        "supported": False, "reason": None, "error": None,
        "expected": 0, "present": 0, "missing": [], "pending": [], "scheduled": [],
        "unknown": [], "history_from": None,
    }
    reason = slices.unsupported_reason(pipe, table)
    if reason:
        return {**out, "reason": reason}
    kind = table.watermark_value_kind
    try:
        expected, guessed = owed_values(history, pipe, table, since, until, now)
        upcoming = slices.upcoming_values(pipe, table, now)
    except (SqlRenderError, ValueError) as exc:
        return {**out, "reason": "expression", "error": str(exc)[:300]}
    out["supported"] = True
    known = [b for b, _e, config in history if config is not None]
    out["history_from"] = min(known) if known else None
    if not expected and not guessed:
        return out
    ordered = sorted(expected, key=lambda v: slices.as_date(v, kind))
    every = sorted({*expected, *guessed}, key=lambda v: slices.as_date(v, kind))
    present, status = await query_watermark_values(
        pipe.sink_database or pipe.sink_schema or "", table.sink_table,
        table.watermark_column, kind, every[0], every[-1],
    )
    if present is None:
        return {**out, "error": "Không đọc được bảng đích; thử lại sau."}
    out["target_status"] = status
    attempts = await _attempts(
        session, table, datetime.combine(since, datetime.min.time(), timezone.utc) - timedelta(days=31)
    )
    out["expected"] = len(ordered)
    out["present"] = sum(1 for v in ordered if v in present)
    out["unknown"] = [
        {"value": v, "fire_at": guessed[v]}
        for v in sorted(guessed, key=lambda v: slices.as_date(v, kind)) if v not in present
    ]
    for value in ordered:
        if value in present:
            continue
        fire = expected[value]
        if value in upcoming:
            out["scheduled"].append({"value": value, "next_fire_at": upcoming[value]})
        elif finished_at is None or finished_at < fire:
            out["pending"].append({"value": value, "fire_at": fire})
        else:
            attempt = attempts.get(value)
            out["missing"].append({
                "value": value,
                "fire_at": fire,
                "last_attempt": attempt,
                # The last successful load of this value read nothing: the
                # source may simply have no data for it.
                "source_empty": bool(
                    attempt and attempt["status"] == "success" and not attempt["rows_written"]
                ),
            })
    return out


async def pipeline_gaps(session, pipe, tables, since: date, until: date, now: datetime):
    if until < since:
        raise ValueError("Ngày bắt đầu phải trước ngày kết thúc.")
    if (until - since).days > MAX_DAYS:
        raise ValueError(f"Khoảng kiểm tra tối đa {MAX_DAYS} ngày.")
    finished_at = await last_scheduled_finish(session, pipe)
    history = await config_history(session, pipe, tables)
    results = [
        await table_gaps(session, pipe, table, since, until, now, finished_at, history)
        for table in tables
        if (getattr(table, "sync_mode", None) or pipe.sync_mode) == "incremental"
        and table.watermark_column
    ]
    return {
        "since": since, "until": until, "generated_at": now,
        "last_scheduled_finish": finished_at, "tables": results,
    }
