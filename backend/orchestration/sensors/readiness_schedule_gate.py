"""Dispatch ready tables while keeping the remaining scheduled tables waiting.

A readiness check also gates a run from inside the run, but there the run has
already claimed its source connection and may poll for about ten minutes (the
orphan sweeper reaps a 'waiting_source' run at fifteen). That suits a source
that is late by minutes. BI completion flags (DB61 PARTB_ETL_DEF_FLAG, read
from BI ocdm_stage.stg_etl_log) are late by hours on some days: in the thirty
days to 29/09/2026 the T-1 HRM flags came at ~02:00-02:30 but up to 11:00. A
run waiting that long would keep every other BI pipeline off the BI source,
and a dispatcher waiting that long would hold one of Dagster's four run slots.

Table-bound checks apply only to their table. The native scheduler queues the
ready subset and retains the occurrence for the others, without occupying a
source or a Dagster slot. Durable run envelopes record which table IDs were
already dispatched, so repeated polls and daemon restarts cannot reload them.
Pipeline-wide checks still gate all tables. After the bounded wait, only the
remaining tables fire; their in-run checks report any readiness timeout. A
table the period ledger covers (OpenSpec 013) is not fired into a run that can
only time out: its never-loaded periods are written as owed, and the period
audit tick loads them when the source finishes.

A table whose slice the schedule loads again at a later occurrence is not held
at all: BI_MONTHLY_INCREMENTAL runs 9-15 of the month and every evening loads
last month, so a flag missing on the 10th is asked once and left to the 11th
(06/11/2026; holding it nine hours each evening only polled BI for a flag that
lands in office hours). On the last occurrence of such a slice the wait runs
as before; if it ends with the source still not ready, no run is fired into a
timeout — one message says the slice was missed, and someone reloads it
(Nạp bù (=)) if it is wanted. A table whose slice changes at every occurrence
(a daily T-1 load) is unchanged.

No `from __future__ import annotations` (Dagster sensor module rule).
"""
import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import UUID

import structlog
from croniter import croniter
from sqlalchemy import select, text

from app.core.config import settings
from app.modules.period_audit.ledger import ledger_table_ids, record_expected
from app.modules.period_audit.periods import expand_window
from app.modules.pipeline.readiness_template import render_check_sql, shared_period, window_of_table
from app.templating.sql_render import SqlRenderError

logger = structlog.get_logger(__name__)

_DUE_WITH_CHECKS_SQL = """
SELECT p.id AS pipeline_id, p.name AS pipeline_name, p.cron_expression, p.next_run_at,
       p.version AS pipeline_version,
       COALESCE(p.source_selector->>'mode', 'explicit') AS source_mode,
       t.id AS table_id, t.ordinal, t.sink_table,
       c.id AS check_id, c.name AS check_name, c.check_sql, c.connection_id,
       COALESCE(t.sync_mode, p.sync_mode) AS sync_mode, t.watermark_initial,
       t.watermark_value_kind
FROM pipelines p
LEFT JOIN pipeline_tables t ON t.pipeline_id = p.id
LEFT JOIN pipeline_readiness_checks c ON c.pipeline_id = p.id AND c.enabled
  AND (c.pipeline_table_id IS NULL OR c.pipeline_table_id = t.id)
WHERE p.schedule_type = 'cron'
  AND p.status = 'active'
  AND p.pipeline_type = 'batch'
  AND p.cron_expression IS NOT NULL
  AND p.next_run_at <= :now
  AND EXISTS (SELECT 1 FROM pipeline_readiness_checks enabled_check
              WHERE enabled_check.pipeline_id = p.id AND enabled_check.enabled)
"""


def within_wait(cron_expr: str, now: datetime, wait_minutes: int) -> bool:
    """Whether `now` is still inside the wait after the latest cron time."""
    scheduled = occurrence_at(cron_expr, now)
    return now < scheduled + timedelta(minutes=wait_minutes)


def occurrence_at(cron_expr: str, now: datetime) -> datetime:
    return croniter(cron_expr, now + timedelta(microseconds=1)).get_prev(datetime)


async def hold_unready(session_factory, now: datetime, *, enqueue_ready=None) -> list[UUID]:
    """Queue ready subsets and postpone only the tables still waiting.

    Returns the pipelines held this tick. The postponement uses the same
    compare-and-set on `next_run_at` as the scheduler, so a concurrent tick or
    an operator's schedule edit always wins. A check that errors counts as
    not ready; if it keeps failing, the in-run check reports the error once
    the wait is over.
    """
    from app.models.connection import Connection
    from app.models.pipeline_run import PipelineRun
    from app.modules.pipeline.readiness_service import _probe_check

    wait = settings.BATCH_READINESS_SCHEDULE_WAIT_MINUTES
    async with session_factory() as session:
        rows = (
            await session.execute(text(_DUE_WITH_CHECKS_SQL), {"now": now})
        ).mappings().all()
        if not rows:
            return []
        conn_ids = {r["connection_id"] for r in rows if r["connection_id"] is not None}
        conns = {
            c.id: c
            for c in (
                await session.execute(select(Connection).where(Connection.id.in_(conn_ids)))
            ).scalars().all()
        }
        try:
            ledger_ids = await ledger_table_ids(session) if enqueue_ready is not None else set()
        except Exception as exc:  # noqa: BLE001 — without the ledger the wait ends as it always did
            logger.warning("pipeline_scheduler_ledger_scope_failed", error=str(exc)[:300])
            ledger_ids = set()
    # The SQL a run fired now would check: today's run_date and the slice the
    # table's dynamic watermark resolves to for the original occurrence. An
    # unresolvable check holds its table; the in-run check reports the reason
    # when the bounded wait expires.
    sql_of: dict[int, str] = {}
    # (an earlier occurrence loads this slice too, a later one does), per table.
    shares: dict = {}
    for r in rows:
        if r["check_id"] is not None and r["table_id"] is not None and r["table_id"] not in shares:
            shares[r["table_id"]] = shared_period(
                SimpleNamespace(**r), r["cron_expression"], occurrence_at(r["cron_expression"], now))
    for i, r in enumerate(rows):
        if r["check_id"] is None:
            continue
        # Past the wait only a ledger table is asked again: if still not ready, it is owed, not fired.
        # So is a table whose slice another occurrence loads: deferred, or missed, not fired.
        if (not within_wait(r["cron_expression"], now, wait) and r["table_id"] not in ledger_ids
                and not any(shares.get(r["table_id"], (False, False)))):
            continue
        try:
            run_date = occurrence_at(r['cron_expression'], now).date()
            window = window_of_table(SimpleNamespace(**r), run_date=run_date)
            sql_of[i] = render_check_sql(r["check_sql"], run_date=run_date, window=window)
        except (ValueError, SqlRenderError) as exc:
            logger.warning(
                "pipeline_scheduler_readiness_unresolvable",
                pipeline_id=str(r["pipeline_id"]), check=r["check_name"], error=str(exc)[:300],
            )

    # Probe outside any transaction: an Oracle probe may take up to 30 s.
    probes = sorted({(r["connection_id"], sql_of[i]) for i, r in enumerate(rows)
                     if i in sql_of and r["connection_id"] in conns})
    results = await asyncio.gather(*(_probe_check(conns[cid], sql) for cid, sql in probes))
    passed = {key for key, (count, _err) in zip(probes, results) if count}
    probe_errors = {key: err for key, (count, err) in zip(probes, results) if not count and err}
    missed_items: list[dict] = []

    groups: dict[UUID, list] = {}
    for i, r in enumerate(rows):
        groups.setdefault(r["pipeline_id"], []).append((i, r))

    retry_at = now + timedelta(minutes=settings.BATCH_READINESS_SCHEDULE_POLL_MINUTES)
    held: list[UUID] = []
    async with session_factory() as session:
        for pipeline_id, entries in groups.items():
            first = entries[0][1]
            occurrence = occurrence_at(first['cron_expression'], now).astimezone(timezone.utc).isoformat()
            tables = {r["table_id"]: r["ordinal"] for _, r in entries if r["table_id"] is not None}
            waiting_checks = [
                r["check_name"] for i, r in entries
                if i in sql_of and (r["connection_id"], sql_of[i]) not in passed
            ]
            failing = {
                r["table_id"] for i, r in entries
                if r["check_id"] is not None and (
                    # Rendering errors belong to this table too. Its in-run
                    # check will report them after the bounded wait.
                    i not in sql_of or (r["connection_id"], sql_of[i]) not in passed
                )
            }
            open_wait = within_wait(first["cron_expression"], now, wait)
            split = enqueue_ready is not None and tables and first["source_mode"] == 'explicit'
            # Tables not asked this tick, or whose check could not be rendered:
            # they keep the old path, and the in-run check reports the reason.
            unasked = {r["table_id"] for i, r in entries if r["check_id"] is not None and i not in sql_of}
            # Not ready, and a later occurrence loads the same slice: left to it.
            # Not ready on the last occurrence of a shared slice, wait over: missed.
            deferred: set = set()
            missed: set = set()
            if split:
                for tid in failing - unasked:
                    earlier, later = shares.get(tid, (False, False))
                    if later:
                        deferred.add(tid)
                    elif earlier and not open_wait and tid not in ledger_ids:
                        missed.add(tid)
            blocked = (failing - deferred) if open_wait else set()
            # A ledger table still not ready when the wait ends: the periods of its window it owes.
            owed_periods: dict = {}
            when = occurrence_at(first['cron_expression'], now)
            if split and not open_wait:
                for tid in failing - unasked - deferred:
                    if tid not in ledger_ids:
                        continue
                    row = next(r for _, r in entries if r["table_id"] == tid)
                    try:
                        window = window_of_table(SimpleNamespace(**row), run_date=when.date())
                    except (ValueError, SqlRenderError):
                        window = None
                    periods = expand_window(*window, row["watermark_value_kind"]) if window else []
                    if periods:
                        owed_periods[tid] = periods
            owed = set(owed_periods)
            try:
                async with session.begin_nested():
                    assigned: set[str] = set()
                    if split:
                        previous = (await session.scalars(select(PipelineRun).where(
                            PipelineRun.pipeline_id == pipeline_id,
                            PipelineRun.run_metadata['scheduled_readiness']['occurrence'].astext == occurrence,
                        ))).all()
                        assigned = {
                            tid for run in previous
                            for tid in run.run_metadata['scheduled_readiness']['table_ids']
                        }
                    # Fully ready pipelines keep the existing whole-run path.
                    # Once split, the occurrence stays table-scoped to its end.
                    if not blocked and not assigned and not owed and not deferred and not missed:
                        continue
                    remaining = {tid: ordinal for tid, ordinal in tables.items() if str(tid) not in assigned}
                    ready = {tid: ordinal for tid, ordinal in remaining.items()
                             if tid not in blocked and tid not in owed
                             and tid not in deferred and tid not in missed}
                    if not split:
                        ready = {}
                    in_flight = False
                    if ready:
                        in_flight = (await session.scalar(select(PipelineRun.id).where(
                            PipelineRun.pipeline_id == pipeline_id,
                            PipelineRun.status.in_(['queued', 'pending', 'running', 'waiting_source', 'canceling']),
                        ).limit(1))) is not None
                    if in_flight:
                        ready = {}
                    pending = (set(remaining) - set(ready) - owed - deferred - missed) if split else blocked
                    # Missed is said once, when the occurrence closes; while
                    # another table still waits (a run in flight) it waits too.
                    missed_now = set() if pending else missed & set(remaining)
                    if pending:
                        pending |= missed & set(remaining)
                    next_at = retry_at if pending else croniter(first["cron_expression"], now).get_next(datetime)
                    upd = await session.execute(text(
                        "UPDATE pipelines SET next_run_at=:next_at "
                        "WHERE id=:id AND next_run_at=:expected AND version=:version "
                        "AND status='active' AND schedule_type='cron' AND cron_expression=:cron"
                    ), {
                        "next_at": next_at, "id": pipeline_id, "expected": first["next_run_at"],
                        "version": first["pipeline_version"], "cron": first["cron_expression"],
                    })
                    if upd.rowcount == 0:
                        continue
                    if ready:
                        key = f"pipeline-cron-tables-{pipeline_id}-{occurrence}-" + ','.join(sorted(str(t) for t in ready))
                        await enqueue_ready(
                            session, pipeline_id, key, 'schedule',
                            f"scheduled run {occurrence}: {len(ready)} ready tables",
                            table_ordinals=list(ready.values()), table_ids=list(ready), occurrence=occurrence,
                        )
                        logger.info('pipeline_scheduler_ready_tables', pipeline_id=str(pipeline_id),
                                    table_ids=sorted(str(t) for t in ready), occurrence=occurrence)
                    left = sorted(str(t) for t in deferred & set(remaining))
                    if left:
                        logger.info('pipeline_scheduler_readiness_deferred', pipeline_id=str(pipeline_id),
                                    table_ids=left, occurrence=occurrence)
                    for tid in sorted(missed_now, key=str):
                        missed_items.append(_missed_item(entries, tid, sql_of, passed, probe_errors, when))
                    if missed_now:
                        logger.info('pipeline_scheduler_readiness_missed', pipeline_id=str(pipeline_id),
                                    table_ids=sorted(str(t) for t in missed_now), occurrence=occurrence)
                    for tid in sorted(owed & set(remaining), key=str):
                        written = await record_expected(
                            session, tid, owed_periods[tid], when.astimezone(timezone.utc))
                        logger.info('pipeline_scheduler_readiness_owed', pipeline_id=str(pipeline_id),
                                    table_id=str(tid), occurrence=occurrence, periods=written)
                    if pending:
                        held.append(pipeline_id)
                        logger.info(
                            "pipeline_scheduler_readiness_hold", pipeline_id=str(pipeline_id),
                            waiting_checks=sorted(set(waiting_checks)),
                            waiting_table_ids=sorted(str(t) for t in pending),
                            retry_at=next_at.isoformat(),
                        )
            except Exception as exc:
                # The schedule advance and envelope are in one savepoint.
                # A failed envelope cannot consume this occurrence or stop a
                # healthy pipeline from being considered in the same tick.
                logger.exception('pipeline_scheduler_readiness_dispatch_failed',
                                 pipeline_id=str(pipeline_id), error=str(exc)[:300])
                # Do not let Phase 1 run the entire pipeline as a fallback.
                # Leave this occurrence for the next poll; other pipelines
                # retain their independent savepoints.
                upd = await session.execute(text(
                    "UPDATE pipelines SET next_run_at=:next_at "
                    "WHERE id=:id AND next_run_at=:expected"
                ), {"next_at": retry_at, "id": pipeline_id, "expected": first['next_run_at']})
                if upd.rowcount:
                    held.append(pipeline_id)
        await session.commit()
    if missed_items:
        await _tell_missed(session_factory, missed_items, wait)
    return held


def _missed_item(entries, tid, sql_of, passed, probe_errors, when) -> dict:
    """What the chat is told about one table whose slice the schedule missed."""
    own = [(i, r) for i, r in entries if r["table_id"] == tid]
    row = own[0][1]
    try:
        window = window_of_table(SimpleNamespace(**row), run_date=when.date())
    except (ValueError, SqlRenderError):
        window = None
    waiting, errors = [], []
    for i, r in own:
        key = (r["connection_id"], sql_of.get(i))
        if r["check_id"] is None or key in passed:
            continue
        if r["check_name"] not in waiting:
            waiting.append(r["check_name"])
        if probe_errors.get(key):
            errors.append(str(probe_errors[key])[:120])
    return {
        "pipeline_id": str(row["pipeline_id"]), "pipeline": row["pipeline_name"],
        "table_id": str(tid), "table": row["sink_table"], "window": window,
        "checks": waiting, "errors": errors, "occurrence": when.astimezone(timezone.utc).isoformat(),
    }


def missed_event(items: list[dict], wait_minutes: int):
    """One message for every slice missed in a tick (a late source holds back several tables)."""
    from app.modules.notifications.batch_message import duration_text
    from app.modules.notifications.schemas import NotificationEvent

    system = getattr(settings, "TELEGRAM_SYSTEM_LABEL", "")
    lines = [
        f"Lượt cuối của kỳ đã chờ {duration_text(wait_minutes)} mà điều kiện bắt đầu chưa đạt. "
        "Không tạo lượt chạy hỏng và không tự nạp kỳ này nữa; cần thì Nạp bù (=) đúng kỳ khi nguồn có:",
    ]
    for it in items[:20]:
        lo, hi = it["window"] or (None, None)
        period = "" if lo is None else f" — kỳ {lo}" + ("" if hi in (None, lo) else f"–{hi}")
        line = f"• {it['pipeline']}: {it['table']}{period}"
        if it["checks"]:
            line += f" (chờ: {', '.join(it['checks'][:3])})"
        if it["errors"]:
            line += f" — lỗi hỏi nguồn: {it['errors'][0]}"
        lines.append(line)
    if len(items) > 20:
        lines.append(f"… và {len(items) - 20} bảng khác")
    pipelines = {it["pipeline_id"] for it in items}
    return NotificationEvent(
        event_type="PIPELINE_FRESHNESS_LATE",
        severity="warning",
        resource_type="readiness_schedule",
        resource_id=system or "schedule",
        resource_name=f"{len(items)} bảng",
        title=f"HẾT LỊCH CHỜ NGUỒN · {len(items)} bảng" + (f" · {system}" if system else ""),
        body="\n".join(lines),
        action_url=f"/pipelines/{next(iter(pipelines))}" if len(pipelines) == 1 else None,
        event_metadata={
            "kind": "readiness_missed",
            "tables": [it["table_id"] for it in items],
            "dedupe": "missed:" + ",".join(sorted(f"{it['table_id']}@{it['occurrence']}" for it in items)),
        },
    )


async def _tell_missed(session_factory, items: list[dict], wait_minutes: int) -> None:
    """Never lets the message cost the scheduler its tick: the occurrence is already closed."""
    from app.modules.notifications.emit import emit_event

    try:
        async with session_factory() as session:
            await emit_event(session, missed_event(items, wait_minutes))
            await session.commit()
    except Exception as exc:  # noqa: BLE001
        logger.warning("pipeline_scheduler_readiness_missed_notify_failed", error=str(exc)[:300])
