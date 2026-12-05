"""The period audit tick (OpenSpec 012). See the package docstring.

One tick: record the periods loads have written, read the source versions of
those periods from the ETL log the readiness checks use, compare a bounded
number of due periods with the source, then (mode `repair`) queue at most one
reload. Every guard that protects the loads is checked before any source or
target query is sent.
"""
from __future__ import annotations

import asyncio
import json
import time
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Any, Optional
from uuid import UUID
from zoneinfo import ZoneInfo

import structlog
from sqlalchemy import text

from app.core.config import settings
from app.core.lake_namespaces import ingest_namespace
from app.modules.period_audit import compare as cmp
from app.modules.period_audit import ledger
from app.modules.period_audit.periods import (
    FULL_TABLE,
    CheckSteps,
    check_steps,
    expand_window,
    log_period_to_table_period,
    sample_value,
)

logger = structlog.get_logger(__name__)

IN_FLIGHT = ("pending", "queued", "running", "waiting_source", "canceling", "publishing")
FAILED_RUN = ("failed", "canceled", "cancelled", "partial_success")
_SAFE_NAME = __import__("re").compile(r"^[A-Za-z0-9_$#.]+$")
SETTLE = timedelta(minutes=5)
ERROR_RETRY = timedelta(minutes=30)
MAX_ERRORS = 3
REPAIR_RETRY_AFTER_FAILURE = timedelta(hours=6)
# One reload, then the comparison after it decides; a period still wrong is a person's (audit 27/10/2026).
MAX_REPAIRS_PER_PERIOD = 1
# Loads that reload the same window every day. Their reload of a period that matched, from a source that
# has not finished it again since, brings nothing to compare.
ROUTINE_TRIGGERS = ("schedule", "reconcile")
# A period compared, repaired or skipped by the scan: the table's slice is within LOOKBACK_DAYS of today
# by its own date. The day it was loaded does not count: a reload of history yesterday is still history.
_IN_SCAN = ("({a}period = '*' OR (length({a}period) = 8 AND {a}period >= :day_cut) "
            "OR (length({a}period) = 6 AND {a}period >= :month_cut))")


def _scan_cutoffs() -> dict[str, str]:
    day = datetime.now(ZoneInfo(settings.APP_TIMEZONE)).date() - timedelta(days=int(settings.PERIOD_AUDIT_LOOKBACK_DAYS))
    return {"day_cut": day.strftime("%Y%m%d"), "month_cut": day.strftime("%Y%m")}
NOTIFY_FRESH = timedelta(days=2)


@dataclass
class AuditedTable:
    id: UUID
    pipeline_id: UUID
    pipeline_name: str
    ordinal: int
    source_schema: str
    source_table: str
    sink_table: str
    sync_mode: str
    period_column: Optional[str]
    period_kind: Optional[str]
    numeric_profile: Optional[dict]
    next_run_at: Optional[datetime]
    source_connection_id: UUID
    steps: Optional[CheckSteps]
    check_connection_id: Optional[UUID]
    sink_database: str = field(default_factory=ingest_namespace)

    @property
    def full(self) -> bool:
        return self.sync_mode != "incremental"


def _utc(value: Optional[datetime]) -> Optional[datetime]:
    if value is None:
        return None
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def _host_free_gb() -> float:
    try:
        with open("/proc/meminfo") as fh:
            for line in fh:
                if line.startswith("MemAvailable:"):
                    return int(line.split()[1]) / 1048576
    except OSError:
        pass
    return 0.0


# ─── tables ────────────────────────────────────────────────────────────────

async def audited_tables(session) -> list[AuditedTable]:
    slugs = [s.strip().lower() for s in (settings.PERIOD_AUDIT_SOURCES or "").split(",") if s.strip()]
    if not slugs:
        return []
    rows = (await session.execute(text(
        """
        SELECT t.id, t.pipeline_id, p.name AS pipeline_name, t.ordinal, t.source_schema, t.source_table,
               t.sink_table, t.sync_mode, t.watermark_column, t.watermark_value_kind, t.numeric_profile,
               p.next_run_at, p.source_connection_id, p.sink_database,
               (SELECT json_agg(json_build_object('sql', rc.check_sql, 'conn', rc.connection_id))
                  FROM pipeline_readiness_checks rc
                 WHERE rc.pipeline_table_id = t.id AND rc.enabled) AS checks
        FROM pipeline_tables t
        JOIN pipelines p ON p.id = t.pipeline_id
        JOIN connections c ON c.id = p.source_connection_id
        WHERE p.status = 'active' AND COALESCE(p.pipeline_type, 'batch') = 'batch'
          AND jsonb_typeof(p.snapshot_config) IS DISTINCT FROM 'object' AND c.db_type = 'oracle' AND lower(c.slug) = ANY(:slugs)
          AND t.source_set IS NULL
        """
    ), {"slugs": slugs})).mappings().all()
    out: list[AuditedTable] = []
    for r in rows:
        incremental = r["sync_mode"] == "incremental"
        if incremental and (not r["watermark_column"] or r["watermark_value_kind"] not in ("yyyymmdd", "yyyymm")):
            continue
        steps, check_conn = None, None
        for chk in r["checks"] or []:
            parsed = check_steps(chk.get("sql") or "")
            if parsed is not None and _SAFE_NAME.match(parsed.log_table):
                steps, check_conn = parsed, UUID(str(chk["conn"]))
                break
        out.append(AuditedTable(
            id=r["id"], pipeline_id=r["pipeline_id"], pipeline_name=r["pipeline_name"], ordinal=r["ordinal"],
            source_schema=r["source_schema"], source_table=r["source_table"], sink_table=r["sink_table"],
            sync_mode=r["sync_mode"], period_column=r["watermark_column"] if incremental else None,
            period_kind=r["watermark_value_kind"] if incremental else None,
            numeric_profile=r["numeric_profile"], next_run_at=_utc(r["next_run_at"]),
            source_connection_id=r["source_connection_id"],
            steps=steps if incremental else None, check_connection_id=check_conn if incremental else None,
            sink_database=r["sink_database"] or ingest_namespace(),
        ))
    return out


# ─── loads ─────────────────────────────────────────────────────────────────

def loaded_periods(table: AuditedTable, window: Any, finished_at: Optional[datetime]) -> list[tuple[str, datetime]]:
    """The periods one successful table run wrote, with when it committed them."""
    if table.full:
        return [(FULL_TABLE, finished_at)] if finished_at else []
    if not isinstance(window, dict) or window.get("mode") != "incremental":
        return []
    when = window.get("completed_at")
    try:
        at = _utc(datetime.fromisoformat(when)) if when else finished_at
    except ValueError:
        at = finished_at
    if at is None:
        return []
    return [(p, at) for p in expand_window(window.get("lo"), window.get("hi"), table.period_kind)]


async def record_loads(session, tables: list[AuditedTable]) -> int:
    if not tables:
        return 0
    by_id = {t.id: t for t in tables}
    rows = (await session.execute(text(
        """
        SELECT tr.pipeline_table_id AS table_id, tr.run_id, tr.finished_at, r.triggered_by,
               r.metadata->'ingest_windows'->t.sink_table AS win
        FROM pipeline_table_runs tr
        JOIN pipeline_runs r ON r.id = tr.run_id
        JOIN pipeline_tables t ON t.id = tr.pipeline_table_id
        WHERE tr.status = 'success' AND tr.pipeline_table_id = ANY(:ids)
          AND tr.finished_at > now() - make_interval(days => :days)
        """
    ), {"ids": list(by_id), "days": int(settings.PERIOD_AUDIT_LOOKBACK_DAYS)})).mappings().all()
    latest: dict[tuple[UUID, str], tuple[datetime, UUID, bool]] = {}
    for r in rows:
        table = by_id[r["table_id"]]
        for period, at in loaded_periods(table, r["win"], _utc(r["finished_at"])):
            key = (table.id, period)
            if key not in latest or at > latest[key][0]:
                latest[key] = (at, r["run_id"], r["triggered_by"] in ROUTINE_TRIGGERS)
    if not latest:
        return 0
    # A routine reload keeps a match whose source has not finished the period again since it was
    # compared (T-7..T-1 windows reload seven matching days a day). A first load, a repair or a
    # person's reload is compared; so is every full load, whose source moves on daily.
    keep = ("(CAST(:routine AS boolean) AND a.state = 'match' AND a.period <> '*' "
            "AND (a.source_version IS NULL OR a.source_version <= a.validated_at))")
    await session.execute(text(
        f"""
        INSERT INTO batch_period_audits AS a (pipeline_table_id, period, loaded_at, loaded_run_id, state)
        VALUES (:t, :p, :at, :run, 'pending')
        ON CONFLICT (pipeline_table_id, period) DO UPDATE
           SET loaded_at = EXCLUDED.loaded_at, loaded_run_id = EXCLUDED.loaded_run_id, updated_at = now(),
               state = CASE WHEN {keep} THEN a.state ELSE 'pending' END,
               validations = CASE WHEN {keep} THEN a.validations ELSE 0 END,
               errors = CASE WHEN {keep} THEN a.errors ELSE 0 END,
               diff = CASE WHEN {keep} THEN a.diff END,
               error = CASE WHEN {keep} THEN a.error END
         WHERE a.loaded_at IS NULL OR EXCLUDED.loaded_at > a.loaded_at
        """
    ), [{"t": t, "p": p, "at": at, "run": run, "routine": routine}
        for (t, p), (at, run, routine) in latest.items()])
    await session.commit()
    return len(latest)


# ─── Oracle access (one session, in a thread) ──────────────────────────────

class _Oracle:
    def __init__(self, params: dict[str, Any]):
        self.params = params
        self.db = None

    def _open(self):
        if self.db is None:
            from app.services.codegen.numeric_profile import _connect_oracle_sync

            self.db = _connect_oracle_sync(self.params)
            self.db.call_timeout = int(settings.PERIOD_AUDIT_QUERY_TIMEOUT_SEC) * 1000
        return self.db

    def _query(self, sql: str, binds: dict, one: bool):
        cur = self._open().cursor()
        try:
            cur.execute(sql, binds)
            return cur.fetchone() if one else cur.fetchall()
        finally:
            cur.close()

    async def query(self, sql: str, binds: Optional[dict] = None, *, one: bool = False):
        return await asyncio.to_thread(self._query, sql, binds or {}, one)

    def close(self) -> None:
        if self.db is not None:
            try:
                self.db.close()
            except Exception:  # noqa: BLE001
                pass
            self.db = None


async def _oracle_for(session, connection_id: UUID) -> _Oracle:
    from app.models.connection import Connection
    from app.services.codegen.numeric_profile import conn_params_from_connection

    conn = await session.get(Connection, connection_id)
    return _Oracle(conn_params_from_connection(conn))


# ─── layer 3: source versions ──────────────────────────────────────────────

def source_versions(
    steps: CheckSteps, log_rows: list[tuple], tz: ZoneInfo,
) -> dict[str, tuple[Optional[datetime], bool]]:
    """Per table period: latest end of the check's steps, and whether one is still running.

    `log_rows`: (processor, task, log period value, max end, running count).
    """
    out: dict[str, tuple[Optional[datetime], bool]] = {}
    for proc, task, value, max_end, running in log_rows:
        if not any(p == proc and (t is None or t == task) for p, t in steps.steps):
            continue
        period = log_period_to_table_period(value, steps)
        end = max_end.replace(tzinfo=tz).astimezone(timezone.utc) if isinstance(max_end, datetime) else None
        prev_end, prev_running = out.get(period, (None, False))
        newest = max([e for e in (prev_end, end) if e is not None], default=None)
        out[period] = (newest, prev_running or bool(running))
    return out


_SOURCE_LOG_READ_KEY = "period_audit:source_log_read"
_SOURCE_LOG_RETRY_SEC = 3600


async def _mark_source_log_read(client, key: str, ttl_sec: int) -> None:
    try:
        await client.set(key, datetime.now(timezone.utc).isoformat(), ex=ttl_sec)
    except Exception as exc:  # noqa: BLE001 — the next tick asks Redis again
        logger.warning("period_audit_log_mark_failed", key=key, error=str(exc)[:300])


async def record_source_versions(session, tables: list[AuditedTable]) -> int:
    groups: dict[tuple[UUID, str, str], list[AuditedTable]] = {}
    for t in tables:
        if t.steps is not None and t.check_connection_id is not None:
            groups.setdefault((t.check_connection_id, t.steps.log_table, t.steps.log_period_column), []).append(t)
    if not groups:
        return 0
    tz = ZoneInfo(settings.APP_TIMEZONE)
    # Each read is a query on the source. Read every 10 minutes all day, it was
    # ~290 a day on BI from SS and SR while the BI DBA killed our sessions
    # (05/11/2026): now only in the repair hours, once per
    # PERIOD_AUDIT_SOURCE_LOG_EVERY_HOURS per source log.
    if not repair_hours_open(datetime.now(tz).hour, settings.PERIOD_AUDIT_REPAIR_HOURS):
        return 0
    import redis.asyncio as aioredis

    every_sec = max(1, int(settings.PERIOD_AUDIT_SOURCE_LOG_EVERY_HOURS)) * 3600
    since = int((date.today() - timedelta(days=int(settings.PERIOD_AUDIT_LOOKBACK_DAYS) + 31)).strftime("%Y%m%d"))
    updates: list[dict[str, Any]] = []
    client = aioredis.from_url(str(settings.REDIS_URL), decode_responses=True)
    try:
        for (conn_id, log_table, column), members in groups.items():
            key = f"{_SOURCE_LOG_READ_KEY}:{conn_id}:{log_table}".lower()
            try:
                if await client.exists(key):
                    continue
            except Exception as exc:  # noqa: BLE001 — cannot tell when it was read: leave the source alone
                logger.warning("period_audit_log_read_skipped", log_table=log_table, error=str(exc)[:300])
                continue
            procs = sorted({p for t in members for p, _ in t.steps.steps})
            binds = {f"p{i}": p for i, p in enumerate(procs)}
            binds["since"] = since
            sql = (
                f"SELECT ETL_PROCESSOR_NAME, ETL_TASK_NAME, {column}, MAX(ETL_ENDTIME), "
                f"SUM(CASE WHEN ETL_ENDTIME IS NULL AND ETL_STARTTIME > SYSDATE - 1 THEN 1 ELSE 0 END) "
                f"FROM {log_table} WHERE {column} >= :since "
                f"AND ETL_PROCESSOR_NAME IN ({', '.join(':p%d' % i for i in range(len(procs)))}) "
                f"GROUP BY ETL_PROCESSOR_NAME, ETL_TASK_NAME, {column}"
            )
            oracle = None
            try:
                oracle = await _oracle_for(session, conn_id)
                rows = await oracle.query(sql, binds)
            except Exception as exc:  # noqa: BLE001 — the log is advisory; the comparison still runs
                logger.warning("period_audit_log_read_failed", log_table=log_table, error=str(exc)[:300])
                # A read the source cut off is tried again an hour later, not every tick.
                await _mark_source_log_read(client, key, _SOURCE_LOG_RETRY_SEC)
                continue
            finally:
                if oracle is not None:
                    oracle.close()
            await _mark_source_log_read(client, key, every_sec)
            for t in members:
                for period, (version, running) in source_versions(t.steps, rows, tz).items():
                    updates.append({"t": t.id, "p": period, "v": version, "r": running})
    finally:
        await client.aclose()
    if updates:
        await session.execute(text(
            """
            UPDATE batch_period_audits
               SET source_version = :v, source_running = :r, source_checked_at = now(), updated_at = now()
             WHERE pipeline_table_id = :t AND period = :p
            """
        ), updates)
        await session.commit()
    return len(updates)


# ─── layer 4: comparison ───────────────────────────────────────────────────

class SkipCheck(Exception):
    """This period is not compared until its next load (the reason says why)."""


def _is_timeout(exc: BaseException) -> bool:
    msg = str(exc)
    return isinstance(exc, asyncio.TimeoutError) or any(
        s in msg for s in ("DPY-4024", "DPY-4011", "ORA-03156", "call timeout", "ORA-01013"))


@dataclass
class _Meta:
    source_cols: list[cmp.SourceColumn]
    sub_column: Optional[str]
    period_is_number: bool


async def _source_meta(oracle: _Oracle, table: AuditedTable) -> _Meta:
    rows = await oracle.query(
        "SELECT COLUMN_NAME, DATA_TYPE, DATA_PRECISION, DATA_SCALE FROM ALL_TAB_COLUMNS "
        "WHERE OWNER = :o AND TABLE_NAME = :t ORDER BY COLUMN_ID",
        {"o": table.source_schema, "t": table.source_table},
    )
    cols = [cmp.SourceColumn(r[0], str(r[1]), r[2], r[3]) for r in rows]
    sub = await oracle.query(
        "SELECT COLUMN_NAME FROM ALL_SUBPART_KEY_COLUMNS WHERE OWNER = :o AND NAME = :t ORDER BY COLUMN_POSITION",
        {"o": table.source_schema, "t": table.source_table},
    )
    period_type = next((c.data_type for c in cols if table.period_column and c.name.upper() == table.period_column.upper()), "")
    return _Meta(cols, sub[0][0] if len(sub) == 1 else None, period_type.upper() in cmp.NUMBER_SOURCE)


class _Target:
    """The Lake target: Iceberg tables read through StarRocks, one connection per tick.

    Counts only — StarRocks sums of wide decimals are not exact (19+ digits) —
    and the server cancels a query past PERIOD_AUDIT_QUERY_TIMEOUT_SEC itself.
    """

    sums = False

    def __init__(self):
        self.conn = None
        self.catalog = settings.STARROCKS_ICEBERG_CATALOG
        self.database = None

    async def _ensure(self) -> None:
        if self.conn is None:
            import aiomysql

            from app.core.starrocks_dsn import parse_starrocks_dsn

            dsn = parse_starrocks_dsn(settings.STARROCKS_URL)
            self.conn = await aiomysql.connect(**dsn.aiomysql_kwargs(connect_timeout=20, include_db=False),
                                               autocommit=True)
            async with self.conn.cursor() as cur:
                await cur.execute(f"SET query_timeout = {int(settings.PERIOD_AUDIT_QUERY_TIMEOUT_SEC)}")

    async def query(self, sql: str, params: tuple = (), *, one: bool = False):
        await self._ensure()
        cur = await self.conn.cursor()
        try:
            await asyncio.wait_for(cur.execute(sql, params), timeout=int(settings.PERIOD_AUDIT_QUERY_TIMEOUT_SEC) + 10)
            return await (cur.fetchone() if one else cur.fetchall())
        finally:
            await cur.close()

    def use(self, database: str) -> None:
        self.database = database

    def table(self, name: str) -> str:
        return f"`{self.catalog}`.`{self.database}`.`{name}`"

    async def columns(self, name: str) -> list[cmp.TargetColumn]:
        rows = await self.query(
            f"SELECT COLUMN_NAME, DATA_TYPE, NUMERIC_SCALE FROM `{self.catalog}`.information_schema.columns "
            "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s", (self.database, name),
        )
        return [cmp.TargetColumn(str(r[0]), str(r[1]).lower(), r[2]) for r in rows]

    def close(self) -> None:
        if self.conn is not None:
            self.conn.close()
            self.conn = None


async def compare_period(
    oracle: _Oracle, target: _Target, table: AuditedTable, period: str, attempt: int,
    meta_cache: dict[UUID, _Meta],
) -> dict[str, Any]:
    """Compare one period (or the whole table) on one sub-partition when there is one."""
    meta = meta_cache.get(table.id)
    if meta is None:
        meta = meta_cache[table.id] = await _source_meta(oracle, table)
    target.use(table.sink_database)
    tcols = await target.columns(table.sink_table)
    if not tcols:
        raise RuntimeError(f"không thấy bảng đích {table.sink_table}")
    tnames = {c.name.upper(): c.name for c in tcols}
    tgt_table = target.table(table.sink_table)
    src_where, tgt_where, binds, params = [], [], {}, []
    if not table.full:
        pcol = table.period_column
        if pcol.upper() not in tnames:
            raise RuntimeError(f"đích thiếu cột kỳ {pcol}")
        value: Any = int(period) if meta.period_is_number else period
        src_where.append(f'"{pcol}" = :p')
        binds["p"] = value
        tgt_where.append(f"`{tnames[pcol.upper()]}` = %s")
        params.append(value)
    sample = None
    sub = meta.sub_column if meta.sub_column and meta.sub_column.upper() in tnames else None
    if sub:
        values = await target.query(
            f"SELECT DISTINCT `{tnames[sub.upper()]}` FROM {tgt_table}"
            + (f" WHERE {' AND '.join(tgt_where)}" if tgt_where else ""), tuple(params),
        )
        sample = sample_value([v[0] for v in values if v[0] is not None], period, attempt)
    scope = "phân vùng con"
    if sample is not None:
        src_where.append(f'"{sub}" = :s')
        binds["s"] = sample
        tgt_where.append(f"`{tnames[sub.upper()]}` = %s")
        params.append(sample)
    else:
        rows = await target.query(
            f"SELECT COUNT(*) FROM {tgt_table}" + (f" WHERE {' AND '.join(tgt_where)}" if tgt_where else ""),
            tuple(params), one=True,
        )
        if int(rows[0] or 0) > int(settings.PERIOD_AUDIT_FULL_MAX_ROWS):
            raise SkipCheck(
                f"{int(rows[0]):,} dòng, nguồn không có phân vùng con: không quét nguồn, "
                "dựa vào đối chiếu số dòng lúc nạp"
            )
        scope = "cả kỳ"
    plan = cmp.build_plan(
        meta.source_cols, tcols,
        source_table=f'"{table.source_schema}"."{table.source_table}"', target_table=tgt_table,
        where_source=" AND ".join(src_where) or "1 = 1", where_target=" AND ".join(tgt_where) or "1 = 1",
        numeric_profile=table.numeric_profile, with_sums=target.sums,
    )
    started = time.monotonic()
    src_row = await oracle.query(plan.source_sql, binds, one=True)
    src_secs = time.monotonic() - started
    tgt_row = await target.query(plan.target_sql, tuple(params), one=True)
    result = cmp.compare(plan, list(src_row), list(tgt_row))
    result["sample"] = {
        "scope": scope, "column": sub if sample is not None else None,
        "value": sample if sample is None or isinstance(sample, (int, str)) else str(sample),
        "columns": len(plan.columns), "sums": len(plan.sums), "missing_in_target": plan.missing_in_target,
        "source_seconds": round(src_secs, 1),
    }
    return result


async def _free_readers(session, connection_ids: set[UUID]) -> dict[UUID, int]:
    from app.models.connection import Connection
    from app.services.source_reader_pool import source_reader_budget, source_reader_usage

    free: dict[UUID, int] = {}
    for cid in connection_ids:
        conn = await session.get(Connection, cid)
        if conn is None:
            free[cid] = 0
            continue
        try:
            budget = source_reader_budget(conn)
            used, _ = await source_reader_usage(session, cid, budget=budget)
            free[cid] = budget - used
        except Exception as exc:  # noqa: BLE001 — unknown capacity means no check
            logger.warning("period_audit_reader_budget_failed", connection_id=str(cid), error=str(exc)[:200])
            free[cid] = 0
    return free


async def validate_due(session, tables: list[AuditedTable], started: float) -> list[dict[str, Any]]:
    by_id = {t.id: t for t in tables}
    if not by_id:
        return []
    busy = {r[0] for r in (await session.execute(text(
        "SELECT DISTINCT pipeline_id FROM pipeline_runs WHERE status = ANY(:s)"), {"s": list(IN_FLIGHT)})).all()}
    cutoffs = _scan_cutoffs()
    # History reloaded by hand is not scanned on a schedule: say so once instead of leaving it pending.
    await session.execute(text(
        f"""
        UPDATE batch_period_audits
           SET state = 'skipped', error = :why, updated_at = now()
         WHERE pipeline_table_id = ANY(:ids) AND state = 'pending' AND NOT {_IN_SCAN.format(a='')}
        """
    ), {"ids": list(by_id), "why": f"kỳ cũ hơn {int(settings.PERIOD_AUDIT_LOOKBACK_DAYS)} ngày: không đối chiếu định kỳ",
        **cutoffs})
    await session.commit()
    # Compared once after each load that brings something new (record_loads), and once more only
    # when the source has finished the period again since; never just because a day went by.
    due = (await session.execute(text(
        f"""
        SELECT pipeline_table_id, period, validations, state, loaded_at, loaded_run_id, repair_run_id,
               repair_count, source_running
        FROM batch_period_audits
        WHERE pipeline_table_id = ANY(:ids) AND loaded_at IS NOT NULL AND {_IN_SCAN.format(a='')}
          AND loaded_at < now() - CAST(:settle AS interval)
          AND (
                (validations = 0 AND state = 'pending')
             OR (state = 'error' AND errors < :max_errors AND validated_at < now() - CAST(:retry AS interval))
             OR (state = 'match' AND period <> '*' AND source_version > validated_at AND NOT source_running)
          )
        ORDER BY loaded_at DESC
        LIMIT 60
        """
    ), {"ids": list(by_id), "settle": SETTLE, "retry": ERROR_RETRY, "max_errors": MAX_ERRORS,
        **cutoffs})).mappings().all()
    if not due:
        return []
    free = await _free_readers(session, {by_id[r["pipeline_table_id"]].source_connection_id for r in due})
    oracles: dict[UUID, _Oracle] = {}
    target = _Target()
    meta_cache: dict[UUID, _Meta] = {}
    results: list[dict[str, Any]] = []
    try:
        for row in due:
            if len(results) >= int(settings.PERIOD_AUDIT_MAX_CHECKS_PER_TICK):
                break
            if time.monotonic() - started > int(settings.PERIOD_AUDIT_TICK_BUDGET_SEC):
                break
            table = by_id[row["pipeline_table_id"]]
            if table.pipeline_id in busy or row["source_running"]:
                continue
            if free.get(table.source_connection_id, 0) < int(settings.PERIOD_AUDIT_MIN_FREE_READERS):
                continue
            oracle = oracles.get(table.source_connection_id)
            if oracle is None:
                oracle = oracles[table.source_connection_id] = await _oracle_for(session, table.source_connection_id)
            period = row["period"]
            try:
                res = await compare_period(oracle, target, table, period, int(row["validations"]), meta_cache)
            except Exception as exc:  # noqa: BLE001 — a failed check is never a mismatch
                skipped = isinstance(exc, SkipCheck) or _is_timeout(exc)
                reason = str(exc) if isinstance(exc, SkipCheck) else (
                    f"quá {settings.PERIOD_AUDIT_QUERY_TIMEOUT_SEC}s, bỏ qua tới lần nạp sau: {exc}" if skipped else str(exc))
                await session.execute(text(
                    "UPDATE batch_period_audits SET state = :state, error = :e, validated_at = now(), "
                    "errors = errors + :inc, updated_at = now() WHERE pipeline_table_id = :t AND period = :p"
                ), {"state": "skipped" if skipped else "error", "e": reason[:1000], "inc": 0 if skipped else 1,
                    "t": table.id, "p": period})
                await session.commit()
                results.append({"table": table.sink_table, "period": period,
                                "state": "skipped" if skipped else "error", "error": reason[:300]})
                if "1712" in str(exc) or _is_timeout(exc):  # a busy engine: leave it alone this tick
                    break
                continue
            state = "match" if res["match"] else "mismatch"
            if not table.full and res["rows_source"] == 0 and res["rows_target"] > 0:
                # The source keeps a few months (BI ~90 days); the target keeps history. Not a fault,
                # and never repairable: the range reload refuses to empty a period the source lost.
                await session.execute(text(
                    "UPDATE batch_period_audits SET state = 'skipped', error = :e, validated_at = now(), "
                    "rows_source = 0, rows_target = :rt, diff = NULL, updated_at = now() "
                    "WHERE pipeline_table_id = :t AND period = :p"
                ), {"e": "nguồn không còn kỳ này (đã xoá theo hạn giữ); đích giữ nguyên",
                    "rt": res["rows_target"], "t": table.id, "p": period})
                await session.commit()
                results.append({"table": table.sink_table, "period": period, "state": "skipped",
                                "error": "nguồn đã xoá kỳ"})
                continue
            unresolved = (state == "mismatch" and row["repair_run_id"] is not None
                          and row["loaded_run_id"] == row["repair_run_id"])
            await session.execute(text(
                """
                UPDATE batch_period_audits
                   SET state = :state, validations = validations + 1, validated_at = now(),
                       sample = CAST(:sample AS jsonb), diff = CAST(:diff AS jsonb), error = NULL,
                       rows_source = :rs, rows_target = :rt,
                       unresolved = unresolved OR :unresolved, updated_at = now()
                 WHERE pipeline_table_id = :t AND period = :p
                """
            ), {"state": state, "sample": json.dumps(res["sample"], default=str),
                "diff": json.dumps(res["diff"][:80], default=str) if res["diff"] else None,
                "rs": res["rows_source"], "rt": res["rows_target"], "unresolved": unresolved,
                "t": table.id, "p": period})
            await session.commit()
            results.append({"table": table.sink_table, "pipeline": table.pipeline_name, "period": period,
                            "state": state, "unresolved": unresolved, "loaded_at": row["loaded_at"],
                            "recheck": int(row["validations"]) == 1, "rows": [res["rows_source"], res["rows_target"]],
                            "columns": [d["column"] for d in res["diff"]][:12], "sample": res["sample"]})
    finally:
        for o in oracles.values():
            o.close()
        target.close()
    return results


# ─── repair ────────────────────────────────────────────────────────────────

def repair_hours_open(hour: int, spec: str) -> bool:
    """Whether a reload may be queued at this local hour. "22-6" is 22:00 to 06:00; empty is any hour."""
    spec = (spec or "").strip()
    if not spec:
        return True
    start, end = (int(part) % 24 for part in spec.split("-", 1))
    if start == end:
        return True
    return start <= hour < end if start < end else (hour >= start or hour < end)


async def repair_one(session, tables: list[AuditedTable]) -> Optional[dict[str, Any]]:
    """Queue at most one reload, when every guard allows it."""
    by_id = {t.id: t for t in tables}
    if not by_id:
        return None
    # A reload reads the source again; the BI DBA killed our sessions over afternoon reloads (04/11/2026).
    if not repair_hours_open(datetime.now(ZoneInfo(settings.APP_TIMEZONE)).hour, settings.PERIOD_AUDIT_REPAIR_HOURS):
        return None
    if _host_free_gb() < float(settings.PERIOD_AUDIT_MIN_FREE_GB):
        return None
    in_flight = await session.scalar(text(
        "SELECT count(*) FROM batch_period_audits a JOIN pipeline_runs r ON r.id = a.repair_run_id "
        "WHERE r.status = ANY(:s)"), {"s": list(IN_FLIGHT)})
    if in_flight:
        return None
    today = await session.scalar(text(
        "SELECT count(*) FROM batch_period_audits WHERE repair_requested_at > now() - interval '24 hours'"))
    if int(today or 0) >= int(settings.PERIOD_AUDIT_MAX_REPAIRS_PER_DAY):
        return None
    busy = {r[0] for r in (await session.execute(text(
        "SELECT DISTINCT pipeline_id FROM pipeline_runs WHERE status = ANY(:s)"), {"s": list(IN_FLIGHT)})).all()}
    # Never while the source is writing the period: a mismatch recorded earlier is no reason to
    # reload it mid-run (audit 27/10/2026); the comparison after the source finishes decides.
    candidates = (await session.execute(text(
        f"""
        SELECT a.pipeline_table_id, a.period, a.state, a.loaded_at, a.source_version, a.repair_count,
               a.repair_requested_at, r.status AS repair_status
        FROM batch_period_audits a
        LEFT JOIN pipeline_runs r ON r.id = a.repair_run_id
        WHERE a.pipeline_table_id = ANY(:ids) AND NOT a.unresolved AND a.repair_count < :max_repairs
          AND {_IN_SCAN.format(a='a.')} AND NOT a.source_running
          AND (a.state = 'mismatch' OR a.source_version > a.loaded_at + interval '1 minute')
          AND (a.repair_requested_at IS NULL OR a.repair_requested_at < a.loaded_at
               OR (r.status = ANY(:failed) AND a.repair_requested_at < now() - CAST(:retry AS interval)))
        ORDER BY (a.state = 'mismatch') DESC, a.loaded_at DESC
        LIMIT 20
        """
    ), {"ids": list(by_id), "max_repairs": MAX_REPAIRS_PER_PERIOD, **_scan_cutoffs(),
        "failed": list(FAILED_RUN), "retry": REPAIR_RETRY_AFTER_FAILURE})).mappings().all()
    now = datetime.now(timezone.utc)
    guard = timedelta(minutes=int(settings.PERIOD_AUDIT_SCHEDULE_GUARD_MIN))
    for c in candidates:
        table = by_id[c["pipeline_table_id"]]
        if table.pipeline_id in busy:
            continue
        if table.next_run_at is None or table.next_run_at - now < guard:
            continue
        reason = "mismatch" if c["state"] == "mismatch" else "source_rerun"
        try:
            run_id = await _enqueue_reload(table, c["period"], reason)
        except Exception as exc:  # noqa: BLE001 — busy source / concurrent run: try next tick
            logger.info("period_audit_repair_not_queued", table=table.sink_table, period=c["period"], error=str(exc)[:200])
            continue
        await session.execute(text(
            """
            UPDATE batch_period_audits
               SET repair_reason = :reason, repair_requested_at = now(), repair_run_id = :run,
                   repair_count = repair_count + 1, updated_at = now()
             WHERE pipeline_table_id = :t AND period = :p
            """
        ), {"reason": reason, "run": run_id, "t": table.id, "p": c["period"]})
        await session.commit()
        return {"table": table.sink_table, "pipeline": table.pipeline_name, "period": c["period"],
                "reason": reason, "run_id": str(run_id)}
    return None


async def _enqueue_reload(table: AuditedTable, period: str, reason: str) -> UUID:
    from app.core.database import AsyncSessionLocal
    from app.repositories.connection_repository import ConnectionRepository
    from app.repositories.pipeline_repository import PipelineRepository
    from app.repositories.pipeline_run_repository import PipelineRunRepository
    from app.repositories.pipeline_table_repository import PipelineTableRepository, PipelineTableRunRepository
    from app.services.pipeline_run_service import PipelineRunService

    why = "lệch nguồn" if reason == "mismatch" else "nguồn đã chạy lại kỳ này"
    async with AsyncSessionLocal() as db:
        svc = PipelineRunService(
            run_repo=PipelineRunRepository(db), pipe_repo=PipelineRepository(db), conn_repo=ConnectionRepository(db),
            table_repo=PipelineTableRepository(db), table_run_repo=PipelineTableRunRepository(db),
        )
        try:
            if table.full:
                run = await svc.enqueue(table.pipeline_id, None, reason=f"kiểm kỳ: {table.sink_table} {why}",
                                        triggered_by="manual", table_ordinals=[table.ordinal],
                                        table_ids=[table.id])
            else:
                run = await svc.enqueue(
                    table.pipeline_id, None, reason=f"kiểm kỳ: {table.sink_table} kỳ {period} {why}",
                    triggered_by="manual",
                    backfill_tables=[{"table_id": str(table.id), "backfill_from": period, "backfill_to": period}],
                )
            await db.commit()
            return run.id
        finally:
            await svc.aclose()


# ─── notify ────────────────────────────────────────────────────────────────
# 02/11/2026: "Kiểm kỳ đã nạp: 3 kỳ lệch nguồn" every ten minutes on both systems for hours. The source
# had rewritten two columns over 25 days of one table; this audit reloads one period per tick and every
# tick that queued a reload posted. Now the chat hears of a table once when its periods differ from the
# source, again only when a period needs a person, and a quiet reply when none differs any more. What it
# has been told is kept in Redis per table; the reloads themselves post nothing.

_TOLD_PREFIX = "dp:period_audit:told:"
_TOLD_TTL_SEC = 90 * 24 * 3600


def _needs_person(row) -> Optional[str]:
    """Why a differing period will not be put right by the audit itself, if it will not."""
    if row["unresolved"]:
        return "đã tự nạp lại, vẫn lệch"
    if int(row["repair_count"] or 0) < MAX_REPAIRS_PER_PERIOD or row["repair_status"] in IN_FLIGHT:
        return None
    if row["repair_status"] in FAILED_RUN:
        return "lượt tự nạp lại bị lỗi"
    checked, asked = _utc(row["validated_at"]), _utc(row["repair_requested_at"])
    if checked and asked and checked > asked:
        return "đã tự nạp lại, vẫn lệch"
    return None


def _confirmed(row, now: datetime) -> bool:
    """Seen twice, or on a load of the last two days — a first look at old data may catch the source mid-write."""
    loaded = _utc(row["loaded_at"])
    return int(row["validations"] or 0) >= 2 or bool(loaded and now - loaded < NOTIFY_FRESH)


def _diff_columns(rows) -> list[str]:
    columns: list[str] = []
    for r in rows:
        diff = r["diff"]
        if isinstance(diff, str):
            diff = json.loads(diff)
        for d in diff or []:
            if d.get("column") and d["column"] not in columns:
                columns.append(d["column"])
    return columns


def _event(table: AuditedTable, phase: str, mode: str, told: dict, *, rows=(), stuck=None,
           fixed: int = 0, left=()):
    from app.modules.notifications.batch_message import period_audit_lines, period_audit_title
    from app.modules.notifications.schemas import NotificationEvent

    stuck = stuck or {}
    data = {
        "phase": phase, "mode": mode, "system": getattr(settings, "TELEGRAM_SYSTEM_LABEL", ""),
        "pipeline": table.pipeline_name, "table": table.sink_table,
        "periods": sorted(r["period"] for r in rows), "columns": _diff_columns(rows)[:12],
        "rows_differ": sum(1 for r in rows if r["rows_source"] != r["rows_target"]),
        "stuck": [{"period": p, "why": why} for p, why in sorted(stuck.items())],
        "fixed": fixed, "left": sorted(left),
        "per_day": int(settings.PERIOD_AUDIT_MAX_REPAIRS_PER_DAY),
        "lookback_days": int(settings.PERIOD_AUDIT_LOOKBACK_DAYS),
    }
    return NotificationEvent(
        event_type="RECONCILIATION_UNMATCH",
        severity="info" if phase == "closed" else "warning",
        resource_type="pipeline_table",
        resource_id=str(table.id),
        resource_name=table.sink_table,
        title=period_audit_title(data),
        body="\n".join(period_audit_lines(data)),
        action_url=f"/pipelines/{table.pipeline_id}",
        event_metadata={"kind": "period_audit", "pipeline_id": str(table.pipeline_id), "period_audit": data,
                        "dedupe": f"{phase}:{told['opened_at']}:{','.join(sorted(stuck))}"},
    )


async def _change(session, table: AuditedTable, rows, told: Optional[dict], mode: str, now: datetime):
    """(event or None, what the chat knows after it) when that changes; None when nothing does."""
    stuck = {r["period"]: why for r in rows if (why := _needs_person(r))}
    periods = sorted(r["period"] for r in rows)
    if told is None:
        if not stuck and not any(_confirmed(r, now) for r in rows):
            return None
        told = {"opened_at": now.isoformat(), "periods": periods, "stuck": sorted(stuck)}
        return _event(table, "open", mode, told, rows=rows, stuck=stuck), told
    if not rows:
        states = dict((await session.execute(text(
            "SELECT period, state FROM batch_period_audits WHERE pipeline_table_id = :t AND period = ANY(:p)"
        ), {"t": table.id, "p": list(told["periods"])})).all())
        fixed = sum(1 for state in states.values() if state == "match")
        left = [p for p, state in states.items() if state == "mismatch"]
        return _event(table, "closed", mode, told, fixed=fixed, left=left), None
    new = {p: why for p, why in stuck.items() if p not in told.get("stuck", [])}
    known = {**told, "periods": sorted(set(told["periods"]) | set(periods)),
             "stuck": sorted(set(told.get("stuck", [])) | set(stuck))}
    if known == told:
        return None
    return (_event(table, "stuck", mode, told, stuck=new) if new else None), known


async def notify(session, tables: list[AuditedTable], mode: str) -> int:
    """Post what changed for the chat since the last tick, per table. Returns the messages emitted."""
    by_id = {t.id: t for t in tables}
    if not by_id:
        return 0
    rows = (await session.execute(text(
        f"""
        SELECT a.pipeline_table_id, a.period, a.validations, a.loaded_at, a.validated_at, a.unresolved,
               a.repair_count, a.repair_requested_at, a.rows_source, a.rows_target, a.diff,
               r.status AS repair_status
        FROM batch_period_audits a
        LEFT JOIN pipeline_runs r ON r.id = a.repair_run_id
        WHERE a.pipeline_table_id = ANY(:ids) AND a.state = 'mismatch' AND {_IN_SCAN.format(a='a.')}
        """
    ), {"ids": list(by_id), **_scan_cutoffs()})).mappings().all()
    differing: dict[UUID, list] = {}
    for r in rows:
        differing.setdefault(r["pipeline_table_id"], []).append(r)

    import redis.asyncio as aioredis
    from app.modules.notifications.emit import emit_event_standalone

    now = datetime.now(timezone.utc)
    emitted = 0
    client = aioredis.from_url(str(settings.REDIS_URL), decode_responses=True)
    try:
        keys = [f"{_TOLD_PREFIX}{table_id}" for table_id in by_id]
        stored = dict(zip(by_id, await client.mget(keys)))
        for table_id, table in by_id.items():
            told = json.loads(stored[table_id]) if stored[table_id] else None
            change = await _change(session, table, differing.get(table_id, []), told, mode, now)
            if change is None:
                continue
            event, told = change
            if event is not None:
                await emit_event_standalone(event)
                emitted += 1
            key = f"{_TOLD_PREFIX}{table_id}"
            if told is None:
                await client.delete(key)
            else:
                await client.set(key, json.dumps(told), ex=_TOLD_TTL_SEC)
    finally:
        await client.aclose()
    return emitted


# ─── tick ──────────────────────────────────────────────────────────────────

async def run_period_audit(*, mode: Optional[str] = None, do_notify: bool = True) -> dict[str, Any]:
    from app.core.database import AsyncSessionLocal

    mode = (mode or settings.PERIOD_AUDIT_MODE or "off").strip().lower()
    if mode not in ("report", "repair"):
        return {"mode": mode}
    started = time.monotonic()
    async with AsyncSessionLocal() as session:
        tables = await audited_tables(session)
        loads = await record_loads(session, tables)
        versions = await record_source_versions(session, tables)
        # Periods the schedule could not load wait for their source (OpenSpec 013).
        owed = await ledger.tick(session, tables, started) if mode == "repair" else {}
        results = await validate_due(session, tables, started)
        repair = await repair_one(session, tables) if mode == "repair" else None
        if do_notify:
            try:
                await notify(session, tables, mode)
                if mode == "repair":
                    await ledger.notify(session, tables, owed.get("abandoned", []))
            except Exception as exc:  # noqa: BLE001 — an alert that fails does not undo the audit
                logger.warning("period_audit_notify_failed", error=str(exc)[:300])
    summary = {
        "mode": mode, "tables": len(tables), "periods_recorded": loads, "source_versions": versions,
        "checked": len(results), "mismatch": sum(1 for r in results if r["state"] == "mismatch"),
        "errors": sum(1 for r in results if r["state"] == "error"), "repair": repair,
        "owed": owed.get("owed", 0), "owed_queued": owed.get("queued"),
        "seconds": round(time.monotonic() - started, 1),
    }
    logger.info("period_audit_tick", **{k: v for k, v in summary.items() if k not in ("repair", "owed_queued")},
                repair=(repair or {}).get("run_id"), owed_queued=(owed.get("queued") or {}).get("run_id"))
    return summary
