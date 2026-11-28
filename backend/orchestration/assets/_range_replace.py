"""Replace an incremental range without opening a hole (proposal 009, F03).

A retry of a failed incremental run, and every explicit backfill, used to
DELETE the range it was about to reload and commit that delete before
SeaTunnel started. From that commit until the load finished the serving table
was short by exactly that range — and if the load failed, it stayed short until
someone retried.

The shape every warehouse that does this safely shares (dbt delete+insert on
Snowflake, Databricks `REPLACE WHERE`) is that the new rows exist somewhere
else before the old ones go away, and the swap is one transaction:

1. **Stage.** Before submitting, `CREATE TABLE <sink>__rr_<run8> LIKE <sink>`,
   and point that table's sink block at the staging table. Nothing touches the
   serving table.
2. **Load** into the empty staging table. A failed or killed load leaves the
   serving table exactly as it was.
3. **Verify** the staged rows: the job finished, no errored rows, the sink
   counter is attributed to this table and equals what is staged, and no
   staged row falls outside `[lo, hi]` (NULL included) — a row outside the
   range would survive the next delete of that range and duplicate.
4. **Publish** in one SingleStore transaction: DELETE the range from the
   serving table, INSERT … SELECT from staging, COMMIT. Readers see the old
   range until the commit and the new range after it.
5. The cursor is committed afterwards by the normal finalizer, then staging is
   dropped. Anything left behind is collected by `sweep_orphan_tables`.

A table whose serving table does not exist yet has nothing to protect and loads
directly, as before.
"""
from __future__ import annotations

import json
import re
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Optional

import aiomysql
import asyncpg
import structlog

from app.core.config import settings
from app.core.lakehouse_dsn import parse_lakehouse_dsn

logger = structlog.get_logger(__name__)

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")
_ORPHAN_RE = re.compile(r"^(?P<base>.+)__(?P<kind>rr|bak)_(?P<run>[0-9a-f]{8})$")
# Staging of a failed run is kept this long for inspection before the sweep.
ORPHAN_RETENTION_HOURS = 6
ORPHAN_DROPS_PER_SWEEP = 50


class RangeReplaceError(RuntimeError):
    """The staged range cannot be published; the serving table is untouched."""


@dataclass(frozen=True)
class RangeSlice:
    table_name: str
    watermark_column: str
    lo: str
    hi: Optional[str]
    lower_inclusive: bool = True
    upper_inclusive: bool = True
    # [OpenSpec 011] A source set replaces an explicit set of period values
    # (MMYYYY does not sort as time, so never a lo..hi range) or, for a
    # snapshot, the whole table; `source_set` carries what the staged rows
    # must contain member by member.
    scope_values: tuple[str, ...] = ()
    scope_all: bool = False
    source_set: Optional[dict] = field(default=None, compare=False, hash=False)
    # The table's source filter in target column names: the run reads
    # `window AND filter`, so the replace removes that and no more.
    scope_filter: str = ""


def _ident(value: str, label: str = "Tên bảng") -> str:
    if not _IDENT_RE.fullmatch(value or ""):
        raise RangeReplaceError(f"{label} không hợp lệ: {value!r}")
    return value


def staging_name(base: str, run_id: str) -> str:
    suffix = f"__rr_{str(run_id).replace('-', '')[:8]}"
    return _ident(f"{base[: 64 - len(suffix)]}{suffix}")


def _parse_slice(item: dict) -> RangeSlice:
    scope = item.get("scope") or {}
    scope_all = bool(scope.get("all"))
    values = tuple(str(v) for v in (scope.get("values") or []))
    if scope and not scope_all and not values:
        raise ValueError("phạm vi thay theo tập giá trị rỗng")
    column = str(item.get("watermark_column") or "")
    scope_filter = str(item.get("scope_filter") or "").strip()
    if scope_filter:
        from app.core.exceptions import ValidationException
        from app.services.source_filter import validate_source_filter

        try:
            validate_source_filter(scope_filter)
        except ValidationException as exc:
            raise ValueError(f"bộ lọc phạm vi không hợp lệ: {exc}") from exc
    return RangeSlice(
        table_name=_ident(str(item["table_name"])),
        watermark_column="" if scope_all else _ident(column, "Cột watermark"),
        lo=str(item["lo"]),
        hi=(str(item["hi"]) if item.get("hi") is not None else None),
        lower_inclusive=bool(item.get("lower_inclusive", True)),
        upper_inclusive=bool(item.get("upper_inclusive", True)),
        scope_values=values,
        scope_all=scope_all,
        source_set=item.get("source_set") if isinstance(item.get("source_set"), dict) else None,
        scope_filter=scope_filter,
    )


def parse_plan(plan_json: str) -> list[RangeSlice]:
    if not plan_json:
        return []
    try:
        plan = json.loads(plan_json)
        return [_parse_slice(item) for item in plan.get("slices") or []]
    except (KeyError, TypeError, ValueError) as exc:
        raise RangeReplaceError(f"Kế hoạch thay dải không hợp lệ: {exc}") from exc


def range_predicate(s: RangeSlice) -> tuple[str, tuple]:
    """The same predicate `delete_watermark_slices` used, with bound values."""
    if s.scope_all:
        return "1=1", ()
    if s.scope_values:
        marks = ", ".join(["%s"] * len(s.scope_values))
        return f"`{s.watermark_column}` IN ({marks})", tuple(s.scope_values)
    column = f"`{s.watermark_column}`"
    lower_op = ">=" if s.lower_inclusive else ">"
    upper_op = "<=" if s.upper_inclusive else "<"
    if s.hi is None:
        return f"{column} {lower_op} %s", (s.lo,)
    if s.hi == s.lo and s.lower_inclusive and s.upper_inclusive:
        return f"{column} = %s", (s.lo,)
    return f"{column} {lower_op} %s AND {column} {upper_op} %s", (s.lo, s.hi)


def _database() -> str:
    from app.core.lakehouse_dsn import managed_lakehouse_database

    return _ident(managed_lakehouse_database(), "Database")


async def _connect(*, autocommit: bool):
    cfg = parse_lakehouse_dsn(settings.LAKEHOUSE_URL or settings.STARROCKS_URL)
    kwargs = cfg.aiomysql_kwargs(connect_timeout=30, include_db=False)
    kwargs["db"] = _database()
    return await aiomysql.connect(**kwargs, autocommit=autocommit)


async def _existing(cur, names: list[str]) -> set[str]:
    if not names:
        return set()
    placeholders = ", ".join(["%s"] * len(names))
    await cur.execute(
        "SELECT TABLE_NAME FROM information_schema.tables "
        f"WHERE TABLE_SCHEMA=%s AND TABLE_NAME IN ({placeholders})",
        (_database(), *names),
    )
    return {str(r[0]) for r in await cur.fetchall()}


async def prepare(slices: list[RangeSlice], run_id: str) -> dict[str, str]:
    """Create an empty staging table per slice whose serving table exists.

    Returns {serving table: staging table}. Recreated if a previous delivery of
    the same run left one, so a staging table never carries rows it did not
    get from this load.
    """
    conn = await _connect(autocommit=True)
    try:
        cur = await conn.cursor()
        try:
            present = await _existing(cur, [s.table_name for s in slices])
            mapping: dict[str, str] = {}
            for s in slices:
                if s.table_name not in present:
                    continue
                staging = staging_name(s.table_name, run_id)
                await cur.execute(f"DROP TABLE IF EXISTS `{staging}`")
                await cur.execute(f"CREATE TABLE `{staging}` LIKE `{s.table_name}`")
                mapping[s.table_name] = staging
            return mapping
        finally:
            await cur.close()
    finally:
        conn.close()


async def existing_mapping(slices: list[RangeSlice], run_id: str) -> dict[str, str]:
    """For a later wave: the staging tables the first wave created."""
    candidates = {s.table_name: staging_name(s.table_name, run_id) for s in slices}
    conn = await _connect(autocommit=True)
    try:
        cur = await conn.cursor()
        try:
            present = await _existing(cur, list(candidates.values()))
        finally:
            await cur.close()
    finally:
        conn.close()
    return {base: staging for base, staging in candidates.items() if staging in present}


def redirect_sinks(hocon: str, mapping: dict[str, str]) -> str:
    """Point each staged table's sink block at its staging table.

    The job config is rendered as JSON (seatunnel_job.hocon.j2). If it cannot
    be parsed the run must not continue: loading straight into the serving
    table would reintroduce the hole this exists to remove.
    """
    if not mapping:
        return hocon
    try:
        doc = json.loads(hocon)
    except ValueError as exc:
        raise RangeReplaceError(
            "Không đọc được cấu hình job để chuyển nạp sang bảng tạm; dừng lại "
            "thay vì ghi thẳng vào bảng đang phục vụ"
        ) from exc
    wanted = {base.casefold(): staging for base, staging in mapping.items()}
    redirected: set[str] = set()
    for sink in doc.get("sink") or []:
        table = str(sink.get("table") or "")
        prefix, _, name = table.rpartition(".")
        staging = wanted.get(name.casefold())
        if staging:
            sink["table"] = f"{prefix}.{staging}" if prefix else staging
            redirected.add(name.casefold())
    missing = sorted(set(wanted) - redirected)
    if missing:
        raise RangeReplaceError(
            "Không tìm thấy khối sink cho: " + ", ".join(missing)
            + "; dừng lại thay vì ghi thẳng vào bảng đang phục vụ"
        )
    return json.dumps(doc, ensure_ascii=False, indent=2)


async def _run_rows(meta, run_id: str) -> dict[str, asyncpg.Record]:
    rows = await meta.fetch(
        """
        SELECT ptr.id, ptr.sink_table, ptr.status, ptr.rows_written, ptr.rows_errored,
               pr.metadata AS run_metadata
        FROM pipeline_table_runs ptr
        JOIN pipeline_runs pr ON pr.id = ptr.run_id
        WHERE ptr.run_id = $1::uuid
        """,
        run_id,
    )
    return {str(r["sink_table"]).casefold(): r for r in rows}


def _sink_count(row: asyncpg.Record) -> Optional[int]:
    metadata = row["run_metadata"]
    if isinstance(metadata, str):
        try:
            metadata = json.loads(metadata)
        except ValueError:
            metadata = {}
    metric = ((metadata or {}).get("transport_reconciliation") or {}).get(str(row["sink_table"]))
    if not isinstance(metric, dict) or not metric.get("sink_attributed"):
        return None
    try:
        return int(metric.get("sink_count") if metric.get("sink_count") is not None else row["rows_written"])
    except (TypeError, ValueError):
        return None


async def publish(
    slices: list[RangeSlice], mapping: dict[str, str], run_id: str
) -> dict[str, Any]:
    """Verify each staged range and replace it in one transaction per table.

    A table that fails verification keeps its serving range untouched, its
    staging table for inspection, and its table run is marked failed so the
    cursor is not committed over rows that were never published.
    """
    result: dict[str, Any] = {"published": {}, "failures": {}}
    if not mapping:
        return result
    dsn = settings.DATABASE_URL.replace("postgresql+asyncpg://", "postgresql://", 1)
    meta = await asyncpg.connect(dsn)
    conn = await _connect(autocommit=False)
    try:
        runs = await _run_rows(meta, run_id)
        cur = await conn.cursor()
        try:
            for s in slices:
                staging = mapping.get(s.table_name)
                if not staging:
                    continue
                row = runs.get(s.table_name.casefold())
                try:
                    evidence = await _verify_and_swap(cur, conn, s, staging, row)
                except Exception as exc:  # noqa: BLE001 — per table, recorded
                    await conn.rollback()
                    message = (
                        f"Không thay dải {s.table_name}: {str(exc)[:600]}. Dải đang "
                        f"phục vụ giữ nguyên; bảng tạm {staging} giữ lại để kiểm tra."
                    )
                    result["failures"][s.table_name] = message
                    if row is not None and row["status"] == "success":
                        await meta.execute(
                            "UPDATE pipeline_table_runs SET status='failed', error_message=$1 "
                            "WHERE id=$2",
                            message[:1000],
                            row["id"],
                        )
                    continue
                result["published"][s.table_name] = evidence
                # DDL on its own autocommit connection: SingleStore refuses DDL
                # inside a multi-statement transaction, and this connection
                # runs with autocommit off for the swap. MySQL would commit
                # implicitly, which is why the MySQL acceptance run could not
                # have caught it.
                try:
                    await drop_staging(staging)
                    evidence["staging_dropped"] = True
                except Exception as exc:  # noqa: BLE001 — the sweep collects it
                    evidence["staging_dropped"] = False
                    evidence["staging_cleanup_error"] = str(exc)[:300]
        finally:
            await cur.close()
    finally:
        conn.close()
        await meta.close()
    return result


async def drop_staging(staging: str) -> None:
    conn = await _connect(autocommit=True)
    try:
        cur = await conn.cursor()
        try:
            await cur.execute(f"DROP TABLE IF EXISTS `{_ident(staging)}`")
        finally:
            await cur.close()
    finally:
        conn.close()


async def _verify_and_swap(cur, conn, s: RangeSlice, staging: str, row) -> dict[str, Any]:
    if row is None:
        raise RangeReplaceError("không có bản ghi chạy cho bảng này")
    if row["status"] != "success":
        raise RangeReplaceError(f"lần nạp kết thúc ở trạng thái {row['status']}")
    if int(row["rows_errored"] or 0):
        raise RangeReplaceError(f"có {row['rows_errored']} dòng lỗi khi nạp")
    predicate, params = range_predicate(s)
    await cur.execute(f"SELECT COUNT(*) FROM `{staging}`")
    staged = int((await cur.fetchone())[0])
    await cur.execute(
        f"SELECT COUNT(*) FROM `{staging}` "
        f"WHERE `{s.watermark_column}` IS NULL OR NOT ({predicate})",
        params,
    )
    outside = int((await cur.fetchone())[0])
    if outside:
        raise RangeReplaceError(
            f"{outside} dòng trong bảng tạm nằm ngoài dải [{s.lo}, {s.hi or '∞'}] "
            "hoặc không có giá trị watermark — publish sẽ tạo bản trùng ở lần thay dải sau"
        )
    written = _sink_count(row)
    if written is None:
        raise RangeReplaceError(
            "SeaTunnel không gán được số dòng đã ghi cho bảng này nên không xác "
            f"nhận được bảng tạm đủ dòng ({staged} dòng)"
        )
    if written != staged:
        raise RangeReplaceError(
            f"SeaTunnel báo đã ghi {written} dòng nhưng bảng tạm có {staged}"
        )
    await cur.execute(
        "SELECT COLUMN_NAME FROM information_schema.columns "
        "WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s ORDER BY ORDINAL_POSITION",
        (_database(), s.table_name),
    )
    columns = ", ".join(f"`{r[0]}`" for r in await cur.fetchall())
    # Close the read-only transaction the checks above opened, then run the
    # swap as one explicit transaction.
    await conn.commit()
    # Timings go into the run's evidence: how long the range was being
    # rewritten is what an operator weighs against readers and other writers.
    began = datetime.now(timezone.utc)
    t0 = time.monotonic()
    await cur.execute("BEGIN")
    await cur.execute(f"DELETE FROM `{s.table_name}` WHERE {predicate}", params)
    deleted = max(int(cur.rowcount or 0), 0)
    t_deleted = time.monotonic()
    await cur.execute(
        f"INSERT INTO `{s.table_name}` ({columns}) SELECT {columns} FROM `{staging}`"
    )
    inserted = max(int(cur.rowcount or 0), 0)
    t_inserted = time.monotonic()
    if inserted != staged:
        raise RangeReplaceError(
            f"chèn được {inserted} dòng nhưng bảng tạm có {staged}; huỷ giao dịch"
        )
    await conn.commit()
    t_committed = time.monotonic()
    timing = {
        "began_at": began.isoformat(),
        "committed_at": datetime.now(timezone.utc).isoformat(),
        "delete_seconds": round(t_deleted - t0, 3),
        "insert_seconds": round(t_inserted - t_deleted, 3),
        "commit_seconds": round(t_committed - t_inserted, 3),
        "transaction_seconds": round(t_committed - t0, 3),
    }
    logger.info(
        "batch_range_replaced",
        table=s.table_name, deleted=deleted, inserted=inserted,
        lo=s.lo, hi=s.hi, **timing,
    )
    return {"deleted": deleted, "inserted": inserted, "staged": staged,
            "lo": s.lo, "hi": s.hi, **timing}


async def sweep_orphan_tables() -> dict[str, Any]:
    """Drop `__rr_<run8>` staging and `__bak_<run8>` backups nobody owns.

    A table is dropped only when every run whose id starts with its suffix has
    ended more than ORPHAN_RETENTION_HOURS ago (or no such run exists), and —
    for a backup — no open publish intent names it.
    """
    dsn = settings.DATABASE_URL.replace("postgresql+asyncpg://", "postgresql://", 1)
    meta = await asyncpg.connect(dsn)
    dropped: list[str] = []
    kept: dict[str, str] = {}
    try:
        conn = await _connect(autocommit=True)
        try:
            cur = await conn.cursor()
            await cur.execute(
                "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA=%s "
                "AND (TABLE_NAME LIKE %s OR TABLE_NAME LIKE %s)",
                (_database(), "%\\_\\_rr\\_%", "%\\_\\_bak\\_%"),
            )
            names = [str(r[0]) for r in await cur.fetchall()]
            for name in names:
                if len(dropped) >= ORPHAN_DROPS_PER_SWEEP:
                    break
                match = _ORPHAN_RE.match(name)
                if not match:
                    continue
                run8 = match.group("run")
                runs = await meta.fetch(
                    "SELECT status, finished_at FROM pipeline_runs "
                    "WHERE replace(id::text, '-', '') LIKE $1 || '%'",
                    run8,
                )
                busy = [
                    r for r in runs
                    if r["status"] in ("pending", "queued", "running")
                    or r["finished_at"] is None
                ]
                recent = await meta.fetchval(
                    "SELECT COUNT(*) FROM pipeline_runs WHERE replace(id::text, '-', '') "
                    "LIKE $1 || '%' AND finished_at > NOW() - make_interval(hours => $2)",
                    run8,
                    ORPHAN_RETENTION_HOURS,
                )
                if busy or recent:
                    kept[name] = "run in flight or ended recently"
                    continue
                if match.group("kind") == "bak":
                    intent = await meta.fetchval(
                        "SELECT COUNT(*) FROM batch_publish_intents WHERE backup_table=$1 "
                        "AND phase IN ('pending','base_moved','published','failed')",
                        name,
                    )
                    if intent:
                        kept[name] = "named by a publish intent"
                        continue
                await cur.execute(f"DROP TABLE IF EXISTS `{_ident(name)}`")
                dropped.append(name)
                logger.warning("batch_orphan_table_dropped", table=name)
            await cur.close()
        finally:
            conn.close()
    finally:
        await meta.close()
    return {"dropped": dropped, "kept": kept}


async def fail_pending_range_replaces(run_id: str, error: str) -> None:
    """Publishing broke before any table could be judged: fail every table the
    plan staged, so no cursor is committed over an unpublished range."""
    dsn = settings.DATABASE_URL.replace("postgresql+asyncpg://", "postgresql://", 1)
    meta = await asyncpg.connect(dsn)
    try:
        raw = await meta.fetchval(
            "SELECT metadata->'range_replace'->'staged' FROM pipeline_runs WHERE id=$1::uuid",
            run_id,
        )
        staged = json.loads(raw) if isinstance(raw, str) else (raw or {})
        if staged:
            await meta.execute(
                """
                UPDATE pipeline_table_runs SET status='failed', error_message=$3
                WHERE run_id=$1::uuid AND status='success' AND sink_table = ANY($2::text[])
                """,
                run_id,
                list(staged),
                f"Không thay được dải đã nạp lại: {error[:800]}. Dải đang phục vụ giữ nguyên.",
            )
    finally:
        await meta.close()
