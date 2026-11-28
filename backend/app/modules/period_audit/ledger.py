"""Period ledger (OpenSpec 013): a period the schedule owed waits here for its source.

When the scheduler's wait for a table's start condition ran out
(BATCH_READINESS_SCHEDULE_WAIT_MINUTES), the gate used to fire the table
anyway: the run timed out inside, the reconciler's three reruns timed out the
same way, and the next day's success hid the missed period for good (ACCS
31/10/2026). Now the gate writes the periods of the table's window that were
never loaded as `expected`, with the occurrence that owed them, and leaves the
table out of the run. This tick asks the table's start condition for that
occurrence again — every tick on the first day, every third tick after — and
when it passes queues that occurrence's load of the table, as the reconciler
would. The load hands its periods back to the period audit (`record_loads`),
which compares them like any first load. A period still owed after LEDGER_DAYS,
or whose load failed MAX_ATTEMPTS times, is `abandoned`: a person's.

Only the tables the period audit reads (an Oracle source in
PERIOD_AUDIT_SOURCES, a dynamic window of day or month keys, a start condition
on the source's ETL log), and only while it repairs (PERIOD_AUDIT_MODE=repair).
"""
from __future__ import annotations

import json
import time
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Optional
from uuid import UUID
from zoneinfo import ZoneInfo

import structlog
from sqlalchemy import text

from app.core.config import settings

logger = structlog.get_logger(__name__)

LEDGER_DAYS = 7
MAX_ATTEMPTS = 3
# The auto-retry sensor retries a failed load first (10, 20… minutes apart).
RETRY_AFTER = timedelta(minutes=60)
# Every tick (10 minutes) on the first day, every third tick after.
DENSE = timedelta(days=1)
MAX_PROBES_PER_TICK = 10
IN_FLIGHT = ("pending", "queued", "running", "waiting_source", "canceling")
FAILED_RUN = ("failed", "canceled", "cancelled", "partial_success")

# Tables with a period the ledger owes, for the reconciler and the late-data alert (asyncpg).
OWED_TABLES_SQL = "SELECT DISTINCT pipeline_table_id::text FROM batch_period_audits WHERE state = 'expected'"

_TOLD_PREFIX = "dp:period_ledger:told:"
_TOLD_TTL_SEC = 30 * 24 * 3600


def enabled() -> bool:
    return (settings.PERIOD_AUDIT_MODE or "").strip().lower() == "repair"


def _utc(value: Optional[datetime]) -> Optional[datetime]:
    if value is None:
        return None
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def _local(value: datetime) -> datetime:
    return value.astimezone(ZoneInfo(settings.APP_TIMEZONE))


async def ledger_table_ids(session) -> set[UUID]:
    """The tables whose owed periods the gate may leave to the ledger."""
    if not enabled():
        return set()
    from app.modules.period_audit.service import audited_tables

    return {t.id for t in await audited_tables(session) if not t.full and t.steps is not None}


async def record_expected(session, table_id: UUID, periods: list[str], occurrence: datetime) -> list[str]:
    """Write the never-loaded periods of one owed window as expected; returns them.

    A period already loaded (a window that overlaps the last one re-reads a
    day) stays with the period audit, which reloads it when the source
    finishes it again. A period already expected keeps the occurrence that
    owed it first.
    """
    if not periods:
        return []
    rows = (await session.execute(text(
        """
        INSERT INTO batch_period_audits AS a (pipeline_table_id, period, state, expected_since, expected_until)
        SELECT :t, p, 'expected', :since, :until FROM unnest(CAST(:periods AS text[])) AS p
        ON CONFLICT (pipeline_table_id, period) DO UPDATE
           SET state = 'expected', expected_since = EXCLUDED.expected_since,
               expected_until = EXCLUDED.expected_until, expected_run_id = NULL,
               errors = 0, error = NULL, updated_at = now()
         WHERE a.loaded_at IS NULL AND a.state <> 'expected'
        RETURNING a.period
        """
    ), {"t": table_id, "periods": list(periods), "since": occurrence,
        "until": occurrence + timedelta(days=LEDGER_DAYS)})).scalars().all()
    return sorted(rows)


# ─── tick ──────────────────────────────────────────────────────────────────

async def _checks(session, table_ids: list[UUID]) -> dict[UUID, list[dict]]:
    """Each table's enabled start conditions (its own and the pipeline's), with its window."""
    rows = (await session.execute(text(
        """
        SELECT t.id AS table_id, COALESCE(t.sync_mode, p.sync_mode) AS sync_mode, t.watermark_initial,
               c.name, c.check_sql, c.connection_id
        FROM pipeline_tables t
        JOIN pipelines p ON p.id = t.pipeline_id
        JOIN pipeline_readiness_checks c ON c.pipeline_id = p.id AND c.enabled
          AND (c.pipeline_table_id IS NULL OR c.pipeline_table_id = t.id)
        WHERE t.id = ANY(:ids)
        """
    ), {"ids": table_ids})).mappings().all()
    out: dict[UUID, list[dict]] = {}
    for r in rows:
        out.setdefault(r["table_id"], []).append(dict(r))
    return out


async def _source_ready(session, checks: list[dict], occurrence: datetime) -> tuple[bool, Optional[str]]:
    """Whether every start condition of the table passes for that occurrence, as the gate asked it.

    (False, reason) when a condition cannot be built for it at all.
    """
    from app.models.connection import Connection
    from app.modules.pipeline.readiness_service import _probe_check
    from app.modules.pipeline.readiness_template import render_check_sql, window_of_table
    from app.templating.sql_render import SqlRenderError

    run_date = _local(occurrence).date()
    for chk in checks:
        try:
            window = window_of_table(SimpleNamespace(**chk), run_date=run_date)
            sql = render_check_sql(chk["check_sql"], run_date=run_date, window=window)
        except (ValueError, SqlRenderError) as exc:
            return False, f"không dựng được điều kiện '{chk['name']}': {exc}"
        conn = await session.get(Connection, chk["connection_id"])
        if conn is None:
            return False, f"điều kiện '{chk['name']}' trỏ tới kết nối không còn"
        count, _err = await _probe_check(conn, sql)
        if not count:
            return False, None
    return True, None


async def _enqueue_occurrence(table, occurrence: datetime, periods: list[str]) -> UUID:
    from app.core.database import AsyncSessionLocal
    from app.repositories.connection_repository import ConnectionRepository
    from app.repositories.pipeline_repository import PipelineRepository
    from app.repositories.pipeline_run_repository import PipelineRunRepository
    from app.repositories.pipeline_table_repository import PipelineTableRepository, PipelineTableRunRepository
    from app.services.pipeline_run_service import PipelineRunService

    async with AsyncSessionLocal() as db:
        svc = PipelineRunService(
            run_repo=PipelineRunRepository(db), pipe_repo=PipelineRepository(db), conn_repo=ConnectionRepository(db),
            table_repo=PipelineTableRepository(db), table_run_repo=PipelineTableRunRepository(db),
        )
        try:
            # The occurrence's own load of this table, late: its date is the run date, so the window,
            # the start condition and the sync flag are the ones the schedule owed.
            run = await svc.enqueue(
                table.pipeline_id, None,
                reason=(f"sổ kỳ: {table.sink_table} kỳ {', '.join(periods)} của lần chạy "
                        f"{_local(occurrence):%Y-%m-%dT%H:%M}, nguồn đã xong"),
                triggered_by="reconcile",
                table_ordinals=[table.ordinal], table_ids=[table.id],
                scheduled_occurrence=occurrence.isoformat(),
            )
            await db.commit()
            return run.id
        finally:
            await svc.aclose()


async def tick(session, tables, started: float, *, now: Optional[datetime] = None) -> dict[str, Any]:
    """Give up on what is past saving, then ask the sources and queue at most one load."""
    from app.modules.period_audit.service import _host_free_gb

    scope = {t.id: t for t in tables if not t.full and t.steps is not None}
    out: dict[str, Any] = {"owed": 0, "probed": 0, "queued": None, "abandoned": []}
    if not scope:
        return out
    now = now or datetime.now(timezone.utc)
    rows = (await session.execute(text(
        """
        SELECT a.pipeline_table_id, a.period, a.expected_since, a.expected_until, a.errors,
               r.status AS run_status, r.created_at AS run_created_at, r.finished_at AS run_finished_at,
               r.error_message AS run_error
        FROM batch_period_audits a
        LEFT JOIN pipeline_runs r ON r.id = a.expected_run_id
        WHERE a.state = 'expected' AND a.pipeline_table_id = ANY(:ids)
        """
    ), {"ids": list(scope)})).mappings().all()
    owed: dict[tuple[UUID, datetime], list] = {}
    for r in rows:
        owed.setdefault((r["pipeline_table_id"], _utc(r["expected_since"])), []).append(r)
    out["owed"] = len(rows)

    due: list[tuple[UUID, datetime, list[str]]] = []
    waiting: set[UUID] = set()
    for (table_id, since), group in sorted(owed.items(), key=lambda kv: kv[0][1]):
        # A table's owed loads go in the schedule's order: a later one waits for the earlier.
        if table_id in waiting:
            continue
        first = group[0]
        status, why = first["run_status"], None
        if now >= _utc(first["expected_until"]):
            why = f"nguồn chưa xong sau {LEDGER_DAYS} ngày"
        elif status in IN_FLIGHT:
            waiting.add(table_id)
            continue
        elif status == "success":
            finished = _utc(first["run_finished_at"])
            if finished is None or now - finished < timedelta(minutes=30):
                waiting.add(table_id)
                continue  # the audit records the load on its next tick
            why = "lượt nạp của lần chạy đã xong nhưng không gồm kỳ này"
        elif status in FAILED_RUN:
            if int(first["errors"] or 0) >= MAX_ATTEMPTS:
                why = f"nạp lỗi {MAX_ATTEMPTS} lần: {str(first['run_error'] or '')[:200]}"
            elif _utc(first["run_finished_at"] or first["run_created_at"]) > now - RETRY_AFTER:
                waiting.add(table_id)
                continue
        if why:
            await session.execute(text(
                "UPDATE batch_period_audits SET state = 'abandoned', error = :e, updated_at = now() "
                "WHERE pipeline_table_id = :t AND expected_since = :s AND state = 'expected'"
            ), {"e": why, "t": table_id, "s": since})
            out["abandoned"].append({"table_id": table_id, "periods": sorted(r["period"] for r in group),
                                     "since": since, "why": why})
            continue
        waiting.add(table_id)
        if now - since > DENSE and (now.minute // 10) % 3 != 0:
            continue
        due.append((table_id, since, sorted(r["period"] for r in group)))
    await session.commit()
    if not due or _host_free_gb() < float(settings.PERIOD_AUDIT_MIN_FREE_GB):
        return out

    busy = {r[0] for r in (await session.execute(text(
        "SELECT DISTINCT pipeline_id FROM pipeline_runs WHERE status = ANY(:s)"), {"s": list(IN_FLIGHT)})).all()}
    checks = await _checks(session, sorted({table_id for table_id, _, _ in due}))
    guard = timedelta(minutes=int(settings.PERIOD_AUDIT_SCHEDULE_GUARD_MIN))
    for table_id, since, periods in due:
        if out["probed"] >= MAX_PROBES_PER_TICK or time.monotonic() - started > int(settings.PERIOD_AUDIT_TICK_BUDGET_SEC):
            break
        table = scope[table_id]
        if table.pipeline_id in busy or table.next_run_at is None or table.next_run_at - now < guard:
            continue
        out["probed"] += 1
        try:
            ready, broken = await _source_ready(session, checks.get(table_id, []), since)
        except Exception as exc:  # noqa: BLE001 — a probe that fails is "not yet"
            logger.info("period_ledger_probe_failed", table=table.sink_table, error=str(exc)[:200])
            continue
        if broken:
            await session.execute(text(
                "UPDATE batch_period_audits SET state = 'abandoned', error = :e, updated_at = now() "
                "WHERE pipeline_table_id = :t AND expected_since = :s AND state = 'expected'"
            ), {"e": broken[:1000], "t": table_id, "s": since})
            await session.commit()
            out["abandoned"].append({"table_id": table_id, "periods": periods, "since": since, "why": broken})
            continue
        if not ready:
            continue
        try:
            run_id = await _enqueue_occurrence(table, since, periods)
        except Exception as exc:  # noqa: BLE001 — busy source / concurrent run: next tick
            logger.info("period_ledger_load_not_queued", table=table.sink_table, error=str(exc)[:200])
            continue
        await session.execute(text(
            "UPDATE batch_period_audits SET expected_run_id = :run, errors = errors + 1, error = NULL, "
            "updated_at = now() WHERE pipeline_table_id = :t AND expected_since = :s AND state = 'expected'"
        ), {"run": run_id, "t": table_id, "s": since})
        await session.commit()
        out["queued"] = {"table": table.sink_table, "periods": periods, "run_id": str(run_id)}
        break
    return out


# ─── notify ─────────────────────────────────────────────────────────────────
# At most one message per tick and kind: tables whose first period entered the
# ledger, tables with none left, periods given up. A late source holds back a
# dozen tables at once; one message each was a dozen messages (dry run 04/11).
# What the chat has been told is kept in Redis per table.

_HEADS = {"open": "KỲ CHỜ NGUỒN", "closed": "ĐÃ NẠP KỲ TRỄ", "abandoned": "KỲ TRỄ QUÁ HẠN"}


def _shown(periods: list[str]) -> str:
    return ", ".join(periods[:6]) + (f" (+{len(periods) - 6})" if len(periods) > 6 else "")


def _event(phase: str, items: list[dict]):
    """items: {"table", "periods", "since"?, "why"?} — one line each."""
    from app.modules.notifications.schemas import NotificationEvent

    system = getattr(settings, "TELEGRAM_SYSTEM_LABEL", "")
    lines = []
    for it in items[:20]:
        t = it["table"]
        line = f"• {t.pipeline_name}: {t.sink_table} — kỳ {_shown(it['periods'])}"
        if phase == "open" and it.get("since"):
            line += f" (hạn {_local(it['since'] + timedelta(days=LEDGER_DAYS)):%d/%m %H:%M})"
        if phase == "abandoned":
            line += f": {it['why']}"
        lines.append(line)
    if len(items) > 20:
        lines.append(f"… và {len(items) - 20} bảng khác")
    lead = {
        "open": (f"Hết {int(settings.BATCH_READINESS_SCHEDULE_WAIT_MINUTES)} phút chờ điều kiện bắt đầu mà nguồn "
                 "chưa xong. Không tạo lượt chạy hỏng; hệ thống tự nạp khi nguồn xong:"),
        "closed": "Nguồn đã xong, đã nạp:",
        "abandoned": "Không tự nạp được nữa, cần người xử lý (Nạp bù (=) đúng kỳ khi nguồn có):",
    }[phase]
    tables = [it["table"] for it in items]
    return NotificationEvent(
        event_type="PIPELINE_FRESHNESS_LATE",
        severity="info" if phase == "closed" else ("error" if phase == "abandoned" else "warning"),
        resource_type="period_ledger",
        resource_id=system or "ledger",
        resource_name=f"{len(items)} bảng",
        title=f"{_HEADS[phase]} · {len(items)} bảng" + (f" · {system}" if system else ""),
        body="\n".join([lead, *lines]),
        action_url=f"/pipelines/{tables[0].pipeline_id}" if len({t.pipeline_id for t in tables}) == 1 else None,
        event_metadata={"kind": "period_ledger", "phase": phase,
                        "tables": [str(t.id) for t in tables],
                        "dedupe": f"{phase}:" + ",".join(sorted(f"{it['table'].id}:{'/'.join(it['periods'])}"
                                                                for it in items))},
    )


async def notify(session, tables, abandoned: list[dict]) -> int:
    import redis.asyncio as aioredis
    from app.modules.notifications.emit import emit_event_standalone

    scope = {t.id: t for t in tables if not t.full and t.steps is not None}
    if not scope:
        return 0
    rows = (await session.execute(text(
        "SELECT pipeline_table_id, period, expected_since FROM batch_period_audits "
        "WHERE state = 'expected' AND pipeline_table_id = ANY(:ids)"
    ), {"ids": list(scope)})).all()
    expected: dict[UUID, list] = {}
    for table_id, period, since in rows:
        expected.setdefault(table_id, []).append((period, _utc(since)))
    opened, closed = [], []
    client = aioredis.from_url(str(settings.REDIS_URL), decode_responses=True)
    try:
        keys = [f"{_TOLD_PREFIX}{table_id}" for table_id in scope]
        stored = dict(zip(scope, await client.mget(keys)))
        for table_id, table in scope.items():
            told = json.loads(stored[table_id]) if stored[table_id] else None
            owed = expected.get(table_id, [])
            key = f"{_TOLD_PREFIX}{table_id}"
            if owed and told is None:
                periods = sorted(p for p, _ in owed)
                opened.append({"table": table, "periods": periods, "since": min(s for _, s in owed)})
                await client.set(key, json.dumps({"periods": periods}), ex=_TOLD_TTL_SEC)
            elif owed:
                periods = sorted(set(told["periods"]) | {p for p, _ in owed})
                if periods != told["periods"]:
                    await client.set(key, json.dumps({"periods": periods}), ex=_TOLD_TTL_SEC)
            elif told is not None:
                states = dict((await session.execute(text(
                    "SELECT period, state FROM batch_period_audits WHERE pipeline_table_id = :t AND period = ANY(:p)"
                ), {"t": table_id, "p": list(told["periods"])})).all())
                loaded = [p for p in told["periods"] if states.get(p) not in (None, "expected", "abandoned")]
                if loaded:
                    closed.append({"table": table, "periods": loaded})
                await client.delete(key)
    finally:
        await client.aclose()
    given_up = [{**a, "table": scope[a["table_id"]]} for a in abandoned if a["table_id"] in scope]
    events = [_event(phase, items) for phase, items in (("open", opened), ("closed", closed),
                                                        ("abandoned", given_up)) if items]
    for event in events:
        await emit_event_standalone(event)
    return len(events)
