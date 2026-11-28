"""Readiness check service — M1a (proposal §RC).

Scope
-----
1. CRUD cho `pipeline_readiness_checks` (create/update/delete/list).
2. `poll_until_ready_or_timeout(pipeline_id, run_id)` — async loop chạy
   bên trong Dagster source-readiness op. AND-only (RC-1): tất cả check
   enabled phải return ≥1 row trong cùng tick mới coi là ready.

Design choices
--------------
- KHÔNG raise khi timeout — return dict để caller (op) tự quyết định
  ghi metadata + raise Failure (RC-3).
- Polling cadence dùng `min(check.poll_interval_seconds)` để tick
  thường xuyên đủ cho check nhanh nhất; mỗi check vẫn được honor timeout
  riêng (caller dùng aggregate timeout = max(checks.timeout_seconds)).
- KHÔNG cache kết quả check → mỗi tick run lại toàn bộ enabled checks.
  Cost rất thấp (operator typical: 1-3 check, mỗi check 1 row probe).
- structlog: log mỗi attempt + kết luận; KHÔNG log check_sql content
  (có thể chứa table/schema nhạy cảm) — chỉ log check_id + name + status.
"""
from __future__ import annotations

import asyncio
import re
import time
from typing import Any
from uuid import UUID

import structlog
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import NotFoundException
from app.core.security import decrypt_password
from app.models.connection import Connection
from app.models.pipeline import Pipeline, PipelineReadinessCheck
from app.models.pipeline_table import PipelineTable
from app.modules.pipeline.exceptions import InvalidReadinessSqlError
from app.modules.pipeline.readiness_sql_validator import validate_readiness_sql
from app.modules.pipeline.readiness_template import (
    ensure_slice_available,
    preview_check_sql,
)

logger = structlog.get_logger(__name__)


class ReadinessService:
    def __init__(self, session: AsyncSession):
        self.session = session

    # ── CRUD ────────────────────────────────────────────────────────────

    async def list_checks_for_pipeline(
        self, pipeline_id: UUID
    ) -> list[PipelineReadinessCheck]:
        result = await self.session.execute(
            select(PipelineReadinessCheck)
            .where(PipelineReadinessCheck.pipeline_id == pipeline_id)
            .order_by(PipelineReadinessCheck.created_at.asc())
        )
        return list(result.scalars().all())

    async def get_check(
        self, check_id: UUID, pipeline_id: UUID | None = None
    ) -> PipelineReadinessCheck:
        conditions = [PipelineReadinessCheck.id == check_id]
        if pipeline_id is not None:
            conditions.append(PipelineReadinessCheck.pipeline_id == pipeline_id)
        result = await self.session.execute(
            select(PipelineReadinessCheck).where(*conditions)
        )
        row = result.scalar_one_or_none()
        if row is None:
            raise NotFoundException(f"Readiness check {check_id} không tồn tại.")
        return row

    async def _ensure_pipeline(self, pipeline_id: UUID) -> Pipeline:
        result = await self.session.execute(
            select(Pipeline).where(Pipeline.id == pipeline_id)
        )
        pipe = result.scalar_one_or_none()
        if pipe is None:
            raise NotFoundException(f"Pipeline {pipeline_id} không tồn tại.")
        return pipe

    async def _ensure_connection(self, connection_id: UUID) -> Connection:
        result = await self.session.execute(
            select(Connection).where(Connection.id == connection_id)
        )
        conn = result.scalar_one_or_none()
        if conn is None:
            raise NotFoundException(f"Connection {connection_id} không tồn tại.")
        return conn

    async def _ensure_pipeline_table(
        self, pipeline_id: UUID, pipeline_table_id: UUID
    ) -> PipelineTable:
        result = await self.session.execute(
            select(PipelineTable).where(
                PipelineTable.id == pipeline_table_id,
                PipelineTable.pipeline_id == pipeline_id,
            )
        )
        table = result.scalar_one_or_none()
        if table is None:
            raise NotFoundException(
                f"Pipeline table {pipeline_table_id} không thuộc pipeline {pipeline_id}."
            )
        return table

    async def create_check(
        self,
        *,
        pipeline_id: UUID,
        pipeline_table_id: UUID | None = None,
        name: str,
        connection_id: UUID,
        check_sql: str,
        poll_interval_seconds: int = 60,
        timeout_seconds: int = 7200,
        enabled: bool = True,
    ) -> PipelineReadinessCheck:
        await self._ensure_pipeline(pipeline_id)
        table = None
        if pipeline_table_id is not None:
            table = await self._ensure_pipeline_table(pipeline_id, pipeline_table_id)
        await self._ensure_connection(connection_id)
        validate_readiness_sql(check_sql)
        _ensure_variables(check_sql, table)

        check = PipelineReadinessCheck(
            pipeline_id=pipeline_id,
            pipeline_table_id=pipeline_table_id,
            name=name,
            connection_id=connection_id,
            check_sql=check_sql,
            poll_interval_seconds=poll_interval_seconds,
            timeout_seconds=timeout_seconds,
            enabled=enabled,
        )
        self.session.add(check)
        await self.session.flush()
        await self.session.refresh(check)
        return check

    async def update_check(
        self,
        check_id: UUID,
        *,
        pipeline_id: UUID | None = None,
        pipeline_table_id: UUID | None = None,
        pipeline_table_id_provided: bool = False,
        name: str | None = None,
        connection_id: UUID | None = None,
        check_sql: str | None = None,
        poll_interval_seconds: int | None = None,
        timeout_seconds: int | None = None,
        enabled: bool | None = None,
    ) -> PipelineReadinessCheck:
        check = await self.get_check(check_id, pipeline_id=pipeline_id)
        if pipeline_table_id_provided:
            if pipeline_table_id is not None:
                await self._ensure_pipeline_table(check.pipeline_id, pipeline_table_id)
            check.pipeline_table_id = pipeline_table_id
        if connection_id is not None:
            await self._ensure_connection(connection_id)
            check.connection_id = connection_id
        if check_sql is not None:
            validate_readiness_sql(check_sql)
            check.check_sql = check_sql
        if check_sql is not None or pipeline_table_id_provided:
            table = None
            if check.pipeline_table_id is not None:
                table = await self._ensure_pipeline_table(check.pipeline_id, check.pipeline_table_id)
            _ensure_variables(check.check_sql, table)
        if name is not None:
            check.name = name
        if poll_interval_seconds is not None:
            check.poll_interval_seconds = poll_interval_seconds
        if timeout_seconds is not None:
            check.timeout_seconds = timeout_seconds
        if enabled is not None:
            check.enabled = enabled
        await self.session.flush()
        await self.session.refresh(check)
        return check

    async def preview_sql(
        self, pipeline_id: UUID, sql: str, pipeline_table_id: UUID | None = None
    ) -> str:
        """Validate `sql` and return it as a run started now would send it."""
        validate_readiness_sql(sql)
        table = None
        if pipeline_table_id is not None:
            table = await self._ensure_pipeline_table(pipeline_id, pipeline_table_id)
        try:
            return preview_check_sql(sql, table)
        except ValueError as exc:
            raise InvalidReadinessSqlError(str(exc)) from exc

    async def delete_check(
        self, check_id: UUID, pipeline_id: UUID | None = None
    ) -> None:
        check = await self.get_check(check_id, pipeline_id=pipeline_id)
        await self.session.delete(check)
        await self.session.flush()

    # ── Polling ─────────────────────────────────────────────────────────

    async def snapshot_for_poll(
        self, pipeline_id: UUID, table_ordinals: list[int] | None = None
    ) -> tuple[list[PipelineReadinessCheck], dict[UUID, Connection]]:
        """Phase-1 of readiness polling: fetch enabled checks + expunge
        per-connection snapshots from the session.

        Caller MUST commit/close the owning session BEFORE invoking
        `poll_with_snapshots` — otherwise the long sleep inside the poll
        loop will kill the underlying asyncpg conn and SA's auto-rollback
        at session-context exit will raise (root cause of orphan
        2026-05-26).
        """
        checks = await self.list_checks_for_pipeline(pipeline_id)
        enabled = [c for c in checks if c.enabled]
        if table_ordinals is not None:
            table_rows = (
                await self.session.execute(
                    select(PipelineTable.id).where(
                        PipelineTable.pipeline_id == pipeline_id,
                        PipelineTable.ordinal.in_(table_ordinals),
                    )
                )
            ).scalars().all()
            allowed_table_ids = set(table_rows)
            enabled = [
                c
                for c in enabled
                if c.pipeline_table_id is None
                or c.pipeline_table_id in allowed_table_ids
            ]
        conn_snapshots: dict[UUID, Connection] = {}
        for c in enabled:
            if c.connection_id in conn_snapshots:
                continue
            snap = await self._ensure_connection(c.connection_id)
            self.session.expunge(snap)
            conn_snapshots[c.connection_id] = snap
        for c in enabled:
            self.session.expunge(c)
        return enabled, conn_snapshots

    async def poll_until_ready_or_timeout(
        self, pipeline_id: UUID, run_id: UUID
    ) -> dict[str, Any]:
        """AND-loop chờ mọi check enabled return ≥1 row.

        Note: this method snapshots+polls INSIDE the caller's session. It is
        kept for unit tests where polling completes in milliseconds. In
        production (Dagster op) the caller MUST use `snapshot_for_poll` +
        `poll_with_snapshots` so the session is released before the long
        sleep — see `orchestration/ops/source_readiness_op.py`.

        Returns
        -------
        ``{"ready": bool, "attempts": [...], "failed_check_id": uuid|null,
        "elapsed_s": int}``. KHÔNG raise on timeout/check error.
        """
        enabled, conn_snapshots = await self.snapshot_for_poll(pipeline_id)
        return await poll_with_snapshots(
            pipeline_id, run_id, enabled, conn_snapshots
        )


async def poll_with_snapshots(
    pipeline_id: UUID,
    run_id: UUID,
    enabled: list[PipelineReadinessCheck],
    conn_snapshots: dict[UUID, Connection],
    rendered: dict[UUID, Any] | None = None,
) -> dict[str, Any]:
    """Stateless AND-poll loop — no SQLAlchemy session needed.

    `rendered` maps a templated check to its SQL for this run, or to the
    ValueError that made it unresolvable (see readiness_template); waiting
    cannot fix the latter, so the poll stops at once and reports it.

    `_probe_check` opens its own fresh asyncpg/aiomysql conn per call, so
    the caller's SA session/engine can (and SHOULD) be disposed before
    invoking this. Long `asyncio.sleep(tick_seconds)` between ticks
    otherwise causes the SA pool conn to die → rollback-on-exit fails.
    """
    if not enabled:
        return {
            "ready": True,
            "attempts": [],
            "failed_check_id": None,
            "elapsed_s": 0,
        }

    # Tick cadence = nhỏ nhất; aggregate timeout = max(per-check timeout)
    # vì AND logic — pipeline phải đợi check chậm nhất.
    tick_seconds = max(1, min(c.poll_interval_seconds for c in enabled))
    started = time.monotonic()
    deadline = started + max(c.timeout_seconds for c in enabled)
    attempts: list[dict[str, Any]] = []

    log = logger.bind(
        pipeline_id=str(pipeline_id),
        run_id=str(run_id),
        enabled_count=len(enabled),
    )
    log.info("readiness_poll_start", tick_s=tick_seconds)

    while True:
        all_ready = True
        failed_id: UUID | None = None
        for check in enabled:
            conn = conn_snapshots[check.connection_id]
            sql = (rendered or {}).get(check.id, check.check_sql)
            if isinstance(sql, Exception):
                rows, err = None, str(sql)
            else:
                rows, err = await _probe_check(conn, sql)
            attempts.append(
                {
                    "check_id": str(check.id),
                    "check_name": check.name,
                    "ts": time.time(),
                    "rows": rows,
                    "error": err,
                }
            )
            if err is not None or rows is None or rows < 1:
                all_ready = False
                failed_id = check.id
                log.debug(
                    "readiness_probe_not_ready",
                    check_id=str(check.id),
                    rows=rows,
                    error=err,
                )
                break  # bail this tick early — AND logic

        if all_ready:
            elapsed_s = int(time.monotonic() - started)
            log.info(
                "readiness_poll_ready",
                elapsed_s=elapsed_s,
                attempts=len(attempts),
            )
            return {
                "ready": True,
                "attempts": attempts,
                "failed_check_id": None,
                "elapsed_s": elapsed_s,
            }

        unresolvable = isinstance((rendered or {}).get(failed_id), Exception)
        if unresolvable or time.monotonic() >= deadline:
            elapsed_s = int(time.monotonic() - started)
            log.warning(
                "readiness_poll_timeout",
                failed_check_id=str(failed_id) if failed_id else None,
                attempts=len(attempts),
                elapsed_s=elapsed_s,
            )
            return {
                "ready": False,
                "attempts": attempts,
                # str() — keep JSON-serializable + consistent with the
                # ready path (None) and audit/Failure payloads which already
                # str() this. A raw UUID here crashed json.dumps in the op's
                # metadata persist (TypeError: Object of type UUID is not
                # JSON serializable).
                "failed_check_id": str(failed_id) if failed_id else None,
                "elapsed_s": elapsed_s,
            }

        await asyncio.sleep(tick_seconds)


def _ensure_variables(sql: str, table: PipelineTable | None) -> None:
    try:
        ensure_slice_available(sql, table)
    except ValueError as exc:
        raise InvalidReadinessSqlError(str(exc)) from exc


# ── Driver helpers ───────────────────────────────────────────────────────


def _completed_flag_rows(rows, columns=()) -> int:
    """An ETL flag exposing ETL_ENDTIME is ready only after completion.

    Generic existence probes keep row-presence semantics. Built-in migrated
    BI flags select ETL_ENDTIME but many do not filter NULL in their SQL;
    a start record must not release a table before the ETL finished.
    """
    names = [str(c).strip('"`').rsplit('.', 1)[-1].casefold() for c in columns]
    indexes = [i for i, name in enumerate(names) if name == "etl_endtime"]
    if not indexes:
        return len(rows)
    return sum(all(row[i] is not None and row[i] != "" for i in indexes) for row in rows)


_ETL_LOG_RE = re.compile(r"\b((?:\w+\.)?STG_ETL_LOG)\b", re.I)
_ETL_PROCESSOR_RE = re.compile(r"ETL_PROCESSOR_NAME\s*=\s*'([^']+)'", re.I)
_RENDERED_PERIOD_RE = re.compile(
    r"\b(DATA_PROCESS_DAY|DAY_KEY)\s*(?:=\s*(\d{6,8})\b|BETWEEN\s+(\d{6,8})\s+AND\s+(\d{6,8})\b)", re.I,
)


def _rerun_probe(sql: str) -> tuple[str, dict] | None:
    """A count of the flag's steps the source is running again for the flag's periods.

    A flag that asks "has this period finished" also passes while the source
    runs the period again after it finished (audit 27/10/2026). A run counts
    as again when it is still open, started after the step's latest finished
    run, and started within a day: export steps leave open rows behind that
    never close (13 a step in 90 days), and an older one must not hold the
    flag forever. None when the rendered check names no ETL-log step and
    period.
    """
    log = _ETL_LOG_RE.search(sql)
    processors = sorted(set(_ETL_PROCESSOR_RE.findall(sql)))
    period = _RENDERED_PERIOD_RE.search(sql)
    if not (log and processors and period):
        return None
    column = period.group(1).upper()
    lo, hi = (period.group(2), period.group(2)) if period.group(2) else (period.group(3), period.group(4))
    binds: dict[str, Any] = {"lo": int(lo), "hi": int(hi)}
    binds.update({f"p{i}": p for i, p in enumerate(processors)})
    names = ", ".join(f":p{i}" for i in range(len(processors)))
    table = log.group(1)
    return (
        f"SELECT COUNT(*) FROM {table} o WHERE o.{column} BETWEEN :lo AND :hi "
        f"AND o.ETL_PROCESSOR_NAME IN ({names}) AND o.ETL_ENDTIME IS NULL AND o.ETL_STARTTIME > SYSDATE - 1 "
        f"AND o.ETL_STARTTIME > (SELECT MAX(d.ETL_STARTTIME) FROM {table} d WHERE d.{column} = o.{column} "
        f"AND d.ETL_PROCESSOR_NAME = o.ETL_PROCESSOR_NAME AND d.ETL_ENDTIME IS NOT NULL)",
        binds,
    )


def _source_rerunning(db, sql: str) -> bool:
    probe = _rerun_probe(sql)
    if probe is None:
        return False
    try:
        with db.cursor() as cur:
            cur.execute(*probe)
            row = cur.fetchone()
        return bool(row and row[0])
    except Exception as exc:  # noqa: BLE001 — an extra guard; the flag itself has answered
        logger.warning("readiness_rerun_probe_failed", error=str(exc)[:200])
        return False



async def _probe_check(
    conn: Connection, check_sql: str
) -> tuple[int | None, str | None]:
    """Run check_sql against the connection. Return (row_count, err).

    Row count = 1 if any row returned (we don't need exact — AND logic only
    cares ≥1). On any driver exception → (None, err_msg). 30s per-attempt
    hard timeout to avoid stuck connection lock.
    """
    try:
        password = decrypt_password(conn.encrypted_password, conn.password_iv)
        if conn.db_type == "postgresql":
            rows = await asyncio.wait_for(
                _probe_postgresql(conn, password, check_sql), timeout=30
            )
        elif conn.db_type == "mysql":
            rows = await asyncio.wait_for(
                _probe_mysql(conn, password, check_sql), timeout=30
            )
        elif conn.db_type == "oracle":
            rows = await asyncio.wait_for(
                asyncio.to_thread(_probe_oracle_sync, conn, password, check_sql),
                timeout=30,
            )
        else:
            return None, f"db_type {conn.db_type!r} chưa hỗ trợ readiness"
        return rows, None
    except asyncio.TimeoutError:
        return None, "timeout 30s khi probe check"
    except Exception as e:  # noqa: BLE001
        return None, f"probe failed: {e}"


async def _probe_postgresql(conn: Connection, password: str, sql: str) -> int:
    import asyncpg

    pgconn = await asyncpg.connect(
        host=conn.host,
        port=conn.port,
        user=conn.username,
        password=password,
        database=conn.database_name,
        ssl="require" if conn.ssl_enabled else False,
    )
    try:
        rows = await pgconn.fetch(sql)
        columns = list(rows[0].keys()) if rows and hasattr(rows[0], "keys") else ()
        return _completed_flag_rows(rows, columns)
    finally:
        await pgconn.close()


async def _probe_mysql(conn: Connection, password: str, sql: str) -> int:
    import aiomysql

    ssl_ctx = None
    if conn.ssl_enabled:
        import ssl as ssl_lib

        ssl_ctx = ssl_lib.create_default_context()
    myconn = await aiomysql.connect(
        host=conn.host,
        port=conn.port,
        user=conn.username,
        password=password,
        db=conn.database_name,
        ssl=ssl_ctx,
        autocommit=True,
    )
    try:
        async with myconn.cursor() as cur:
            await cur.execute(sql)
            rows = await cur.fetchall()
            columns = [c[0] for c in (getattr(cur, "description", None) or ())]
            return _completed_flag_rows(rows, columns)
    finally:
        myconn.close()


def _probe_oracle_sync(conn: Connection, password: str, sql: str) -> int:
    """[2026-09-29] Oracle sources (BI completion flags in
    ocdm_stage.stg_etl_log, migrated from DB61 PARTB_ETL_DEF_FLAG). Thick
    mode because some sources are Oracle 11g; the call timeout stays under the
    caller's 30 s so a slow dictionary surfaces as a DB error."""
    import oracledb

    from app.core.oracle_client import ensure_thick_mode

    ensure_thick_mode()
    db = oracledb.connect(
        user=conn.username, password=password,
        dsn=f"{conn.host}:{conn.port}/{conn.database_name}", tcp_connect_timeout=10,
    )
    try:
        db.call_timeout = 25_000
        ready = 0
        with db.cursor() as cur:
            cur.execute(sql.strip().rstrip(";"))
            columns = [c[0] for c in (getattr(cur, "description", None) or ())]
            has_completion = any(str(c).casefold() == "etl_endtime" for c in columns)
            while True:
                rows = cur.fetchmany(100 if has_completion else 1)
                if not rows:
                    break
                if _completed_flag_rows(rows, columns):
                    ready = 1
                    break
        if ready and _source_rerunning(db, sql):
            return 0
        return ready
    finally:
        db.close()
