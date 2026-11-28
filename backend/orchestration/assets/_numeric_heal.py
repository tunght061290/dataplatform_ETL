"""Measure what did not fit, and widen the lake column that has to hold it.

A checked read stops at the first value its CAST cannot hold (see
`numeric_profile.oracle_number_cast`), instead of Oracle rounding it away.
Before the wave is sent again two things happen.

**Measuring** — as on the SingleStore stack: every reader block of the failed
job is a piece (each UNION ALL branch of a segmented reader, each range of a
column-split one), measured side by side on as many sessions as the job held.

**Widening** follows what Iceberg allows (spec, schema evolution): a decimal
column may gain integer digits (``decimal(P,S)`` → ``decimal(P',S)``, P' > P)
and an ``int`` may become a ``long``, as a metadata commit — instant, no data
rewritten, readers see the same values. A decimal cannot gain fraction digits
in place. So:

* a table this run created (nothing served from it before) is dropped and
  created again by the resend with the measured type;
* a serving table that only needs more integer digits is widened in place;
* a serving table that needs more fraction digits stops cleanly: nothing is
  rounded and the table is untouched, and the message says so.

Every write into a serving table goes to a fresh WAP branch forked off
``main`` each time the wave is sent (`_iceberg_branch_ops.fork`), so what the
stopped read wrote is never published.
"""
from __future__ import annotations

import asyncio
import json
import re
import threading
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Optional

import structlog

logger = structlog.get_logger(__name__)


class RetypeError(RuntimeError):
    """The serving table could not be widened; it is left exactly as it was."""


# ─── Pieces of the read ──────────────────────────────────────────────────────


@dataclass(frozen=True)
class MeasureUnit:
    """One piece of a table as a reader of the job reads it."""

    table_ref: str   # e.g. BSS.TINHCUOC_DBTB src
    where: str       # '' = every row of the table


# The FROM target the codegen writes: [schema.]table, optionally aliased src.
_TABLE_REF_RE = re.compile(
    r'^(?:"[^"]+"|[A-Za-z_][\w$#]*)(?:\.(?:"[^"]+"|[A-Za-z_][\w$#]*))?(?:\s+src)?$'
)
_SPLIT_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$#]*$")


def _top_level_positions(sql: str, keyword: str) -> list[int]:
    """Offsets of ``keyword`` as a whole word outside quotes and parentheses."""
    upper = sql.upper()
    word = keyword.upper()
    positions: list[int] = []
    depth = 0
    i, n = 0, len(sql)
    while i < n:
        ch = sql[i]
        if ch == "'":
            j = i + 1
            while j < n:
                if sql[j] == "'":
                    if j + 1 < n and sql[j + 1] == "'":
                        j += 2
                        continue
                    break
                j += 1
            i = j + 1
            continue
        if ch == '"':
            j = sql.find('"', i + 1)
            i = n if j < 0 else j + 1
            continue
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        elif depth == 0 and upper.startswith(word, i):
            before = sql[i - 1] if i else " "
            end = i + len(word)
            after = sql[end] if end < n else " "
            if before.isspace() and after.isspace():
                positions.append(i)
                i = end
                continue
        i += 1
    return positions


def reader_branches(query: str) -> Optional[list[tuple[str, str]]]:
    """``(table_ref, where)`` of each branch of a reader query the codegen wrote.

    None when the query is not of that shape: the caller then measures the
    table the old way rather than guess at a predicate.
    """
    pieces: list[str] = []
    start = 0
    for cut in _top_level_positions(query, "UNION ALL"):
        pieces.append(query[start:cut])
        start = cut + len("UNION ALL")
    pieces.append(query[start:])
    branches: list[tuple[str, str]] = []
    for piece in pieces:
        text = piece.strip()
        if not text.upper().startswith("SELECT "):
            return None
        froms = _top_level_positions(text, "FROM")
        if not froms:
            return None
        rest = text[froms[0] + len("FROM"):]
        wheres = _top_level_positions(rest, "WHERE")
        if wheres:
            table_ref = rest[: wheres[0]].strip()
            where = rest[wheres[0] + len("WHERE"):].strip()
        else:
            table_ref, where = rest.strip(), ""
        if not _TABLE_REF_RE.fullmatch(table_ref):
            return None
        branches.append((table_ref, where))
    return branches


def _split_ranges(block: dict[str, Any]) -> list[str]:
    """The ranges a column-split reader is cut into, as predicates.

    SeaTunnel splits such a reader itself at run time; the same span is cut
    here into as many pieces. Without explicit bounds (discovery) the reader
    stays one piece.
    """
    key = str(block.get("partition_column") or "").strip().strip('"')
    if not key or not _SPLIT_KEY_RE.fullmatch(key):
        return []
    try:
        lo = int(str(block.get("partition_lower_bound")))
        hi = int(str(block.get("partition_upper_bound")))
        n = int(block.get("partition_num") or block.get("parallelism") or 1)
    except (TypeError, ValueError):
        return []
    if n <= 1 or hi < lo:
        return []
    width = hi - lo + 1
    n = min(n, width)
    return [
        f"{key} >= {lo + width * k // n} AND {key} <= {lo + width * (k + 1) // n - 1}"
        for k in range(n)
    ]


def measurement_units(job_text: str, markers: list[str]) -> Optional[list[MeasureUnit]]:
    """Every piece the job reads of the table whose checks carry ``markers``.

    The reader blocks of one table are the ones whose query holds one of its
    checks; each check's code names one table, so no other table's reader is
    taken by mistake.
    """
    if not markers:
        return None
    try:
        doc = json.loads(job_text)
    except (TypeError, ValueError):
        return None
    sources = doc.get("source") if isinstance(doc, dict) else None
    if isinstance(sources, dict):
        sources = [sources]
    units: list[MeasureUnit] = []
    for block in sources or []:
        if not isinstance(block, dict):
            continue
        query = str(block.get("query") or "")
        if not any(marker in query for marker in markers):
            continue
        branches = reader_branches(query)
        if branches is None:
            return None
        ranges = _split_ranges(block) or [""]
        for table_ref, where in branches:
            for extra in ranges:
                parts = [part for part in (where, extra) if part]
                # Parenthesised once joined: `a OR b AND range` binds wrong.
                clause = parts[0] if len(parts) == 1 else " AND ".join(f"({p})" for p in parts)
                units.append(MeasureUnit(table_ref, clause if parts else ""))
    return units or None


# ─── Measuring the pieces side by side ───────────────────────────────────────


class MeasurementAborted(RuntimeError):
    """Another piece failed; this one was broken off."""


async def measure_tables(
    entries: list[tuple[Any, dict[str, tuple], list[MeasureUnit]]],
    *,
    sessions: int,
    run_query: Callable[[str, asyncio.Event], Awaitable[tuple]],
) -> dict[Any, list[dict[str, Any]]]:
    """Violations per table, measured on up to ``sessions`` sessions at once.

    ``entries`` are ``(key, {column: (p, s[, rounding_accepted])}, units)``.
    ``run_query(sql, abort)`` runs one guard query and must give up when
    ``abort`` is set. The first piece to fail stops the others: a table half
    measured proves nothing.
    """
    from app.services.codegen import numeric_profile as np_svc

    gate = asyncio.Semaphore(max(1, int(sessions)))
    abort = asyncio.Event()

    async def _one(sql: str) -> tuple:
        async with gate:
            if abort.is_set():
                raise MeasurementAborted("bị ngắt vì một phần khác lỗi")
            return await run_query(sql, abort)

    tasks: dict[Any, list[asyncio.Future]] = {}
    for key, cols, units in entries:
        tasks[key] = [
            asyncio.ensure_future(
                _one(np_svc.build_guard_sql_for(unit.table_ref, cols, unit.where))
            )
            for unit in units
        ]
    every = [task for group in tasks.values() for task in group]
    try:
        await asyncio.gather(*every)
    except BaseException:
        abort.set()
        for task in every:
            task.cancel()
        await asyncio.gather(*every, return_exceptions=True)
        raise
    result: dict[Any, list[dict[str, Any]]] = {}
    for key, cols, _units in entries:
        merged = np_svc.merge_guard_rows([task.result() for task in tasks[key]], len(cols))
        result[key] = np_svc.parse_guard_row(merged, cols)
    return result



# ─── Widening an Iceberg column ─────────────────────────────────────────────

_DECIMAL_RE = re.compile(r"^DECIMAL\((\d+),(\d+)\)$", re.I)
_ICEBERG_MAX_PRECISION = 38
_LONG_DIGITS = 18          # every 18-digit integer fits a long


@dataclass(frozen=True)
class ColumnChange:
    """What one violating column needs on the lake target."""

    column: str
    action: str          # "none" | "widen" | "recreate" | "refuse"
    new_type: str = ""   # Iceberg type after the change, e.g. decimal(25,2)
    cast: tuple[int, int] = (0, 0)   # the CAST the read uses from now on
    reason: str = ""


def plan_column_change(
    column: str, field_type: Any, integer: int, frac: int, *, table_is_new: bool,
) -> ColumnChange:
    """Decide how ``column`` (current Iceberg ``field_type``) holds ``integer``
    integer digits and ``frac`` fraction digits.

    ``field_type`` None means there is no table yet: the resend creates it
    from the read's type.
    """
    from pyiceberg.types import DecimalType, DoubleType, FloatType, IntegerType, LongType

    want_p = min(_ICEBERG_MAX_PRECISION, max(1, integer) + frac)
    if field_type is None or table_is_new:
        return ColumnChange(column, "recreate" if field_type is not None else "none",
                            f"decimal({want_p},{frac})", (want_p, frac))
    if isinstance(field_type, (DoubleType, FloatType)):
        # The owner chose an approximate type; the value is within it.
        return ColumnChange(column, "none", str(field_type), (_ICEBERG_MAX_PRECISION, frac))
    if isinstance(field_type, DecimalType):
        p, s = int(field_type.precision), int(field_type.scale)
        if frac > s:
            return ColumnChange(
                column, "refuse", reason=(
                    f"cột {column} là decimal({p},{s}) nhưng dữ liệu có {frac} chữ số lẻ; "
                    "Iceberg không cho thêm chữ số lẻ vào cột đang có dữ liệu"
                ),
            )
        new_p = max(p, max(1, integer) + s)
        if new_p > _ICEBERG_MAX_PRECISION:
            return ColumnChange(column, "refuse", reason=(
                f"cột {column} cần {integer} chữ số nguyên + {s} lẻ, vượt decimal(38)"
            ))
        if new_p == p:
            return ColumnChange(column, "none", f"decimal({p},{s})", (p, s))
        return ColumnChange(column, "widen", f"decimal({new_p},{s})", (new_p, s))
    if isinstance(field_type, (IntegerType, LongType)):
        if frac:
            return ColumnChange(column, "refuse", reason=(
                f"cột {column} là số nguyên ({field_type}) nhưng dữ liệu có {frac} chữ số lẻ"
            ))
        if integer > _LONG_DIGITS:
            return ColumnChange(column, "refuse", reason=(
                f"cột {column} cần {integer} chữ số, quá giới hạn của long"
            ))
        if isinstance(field_type, IntegerType) and integer > 9:
            return ColumnChange(column, "widen", "long", (_LONG_DIGITS, 0))
        return ColumnChange(column, "none", str(field_type), (_LONG_DIGITS, 0))
    return ColumnChange(column, "refuse", reason=f"cột {column} kiểu {field_type} không nới được")


def iceberg_field_types(namespace: str, table: str) -> Optional[dict[str, Any]]:
    """``{COLUMN: Iceberg type}`` of the target, or None when it does not exist."""
    from pyiceberg.exceptions import NoSuchTableError

    from app.integrations.iceberg_client import get_iceberg_catalog

    try:
        tbl = get_iceberg_catalog().load_table((namespace, table))
    except NoSuchTableError:
        return None
    return {f.name.upper(): f.field_type for f in tbl.schema().fields}


def widen_columns(namespace: str, table: str, changes: list[ColumnChange]) -> list[str]:
    """Apply the in-place widenings in one schema commit; the columns changed."""
    from pyiceberg.types import DecimalType, LongType

    from app.integrations.iceberg_client import get_iceberg_catalog

    todo = [c for c in changes if c.action == "widen"]
    if not todo:
        return []
    tbl = get_iceberg_catalog().load_table((namespace, table))
    names = {f.name.upper(): f.name for f in tbl.schema().fields}
    with tbl.update_schema() as update:
        for change in todo:
            if change.new_type == "long":
                new_type: Any = LongType()
            else:
                p, s = change.cast
                new_type = DecimalType(p, s)
            update.update_column(names[change.column.upper()], field_type=new_type)
    logger.info("lake_columns_widened", namespace=namespace, table=table,
                columns={c.column: c.new_type for c in todo})
    return [c.column for c in todo]


def add_columns(namespace: str, table: str, columns: dict[str, Any]) -> list[str]:
    """Add the nullable ``columns`` (name → Iceberg type) the table lacks, in one schema commit."""
    from app.integrations.iceberg_client import get_iceberg_catalog

    tbl = get_iceberg_catalog().load_table((namespace, table))
    have = {f.name.upper() for f in tbl.schema().fields}
    todo = {name: kind for name, kind in columns.items() if name.upper() not in have}
    if not todo:
        return []
    with tbl.update_schema() as update:
        for name, kind in todo.items():
            update.add_column(name, kind, required=False)
    logger.info("lake_columns_added", namespace=namespace, table=table,
                columns={name: str(kind) for name, kind in todo.items()})
    return list(todo)


def drop_new_table(namespace: str, table: str) -> bool:
    """Drop a table this run created, so the resend creates it with the new type."""
    from pyiceberg.exceptions import NoSuchTableError

    from app.integrations.iceberg_client import get_iceberg_catalog

    try:
        get_iceberg_catalog().drop_table((namespace, table))
    except NoSuchTableError:
        return False
    logger.info("lake_new_table_dropped_for_retype", namespace=namespace, table=table)
    return True


def wave_iceberg_targets(job_text: str) -> list[tuple[str, str]]:
    """``(namespace, table)`` of every Iceberg sink of a rendered wave."""
    try:
        doc = json.loads(job_text)
    except (TypeError, ValueError):
        return []
    sinks = doc.get("sink") if isinstance(doc, dict) else None
    if isinstance(sinks, dict):
        sinks = [sinks]
    out: list[tuple[str, str]] = []
    for sink in sinks or []:
        if not isinstance(sink, dict) or str(sink.get("plugin_name") or "") != "Iceberg":
            continue
        target = (str(sink.get("namespace") or ""), str(sink.get("table") or ""))
        if all(target) and target not in out:
            out.append(target)
    return out


def empty_new_table(namespace: str, table: str) -> bool:
    """Delete every row of a table that held none before this run.

    Such a table is loaded straight into ``main`` (there was nothing to
    protect); a stopped read may have committed part of its rows there, and
    the resend would add them a second time.
    """
    from pyiceberg.exceptions import NoSuchTableError
    from pyiceberg.expressions import AlwaysTrue

    from app.integrations.iceberg_client import get_iceberg_catalog

    try:
        tbl = get_iceberg_catalog().load_table((namespace, table))
    except NoSuchTableError:
        return False
    if tbl.current_snapshot() is None:
        return False
    tbl.delete(AlwaysTrue(), snapshot_properties={"dp.operation": "numeric-heal-reset"})
    logger.info("lake_new_table_emptied_for_resend", namespace=namespace, table=table)
    return True



# ─── A serving table that needs more fraction digits ────────────────────────
#
# Iceberg cannot change a decimal's scale in place, so the table is copied
# into a side table with the widened columns — same partition spec, sort
# order and properties, field ids kept — by StarRocks, one watermark range at
# a time with each range counted and compared column by column, and swapped
# in by two catalog renames (17 ms each on this REST catalog, 05/10). The
# resend then loads the new table through a fresh WAP branch as usual, so
# readers see the copied rows until the publish. Inside a run only a table up
# to `max_rows` is copied; a bigger one is moved outside job hours with
# app.scripts.migrate_lake_standard_table.

_CHUNK_LIMIT = 5000
_CHUNK_ROWS = 25_000_000
_POLL_SEC = 15


class RetypeTooLarge(RetypeError):
    """The serving table is too big to copy inside a run."""

    def __init__(self, table: str, rows: int, limit: int):
        super().__init__(
            f"{table} có {rows:,} dòng, vượt ngưỡng {limit:,} dòng được chép lại trong "
            "run; cần chuyển sang bảng chuẩn ngoài giờ chạy job"
        )
        self.table, self.rows, self.limit = table, rows, limit


class RetypeAborted(RuntimeError):
    """The run was stopped while the table was being copied."""


def pack_chunks(
    counts: list[tuple[Any, int]], target_rows: int = _CHUNK_ROWS,
) -> list[list[Any]]:
    """Watermark values grouped into copies of about ``target_rows`` rows.

    A period holding more than the target is a copy of its own; small ones
    share one, so a table with a value per row is not copied a row at a time
    (221 statements for 221 rows, measured 04/10). NULL is always on its own:
    it needs ``IS NULL``, not ``IN``.
    """
    chunks: list[list[Any]] = []
    current: list[Any] = []
    size = 0
    nulls = False
    for value, count in sorted(
        ((v, int(c)) for v, c in counts if v is not None), key=lambda item: item[0],
    ):
        if current and size + count > target_rows:
            chunks.append(current)
            current, size = [], 0
        current.append(value)
        size += count
    if current:
        chunks.append(current)
    nulls = any(v is None for v, _ in counts)
    if nulls:
        chunks.append([None])
    return chunks



def side_table_type(
    field_type: Any, integer: int, frac: int, held_digits: Optional[int] = None,
) -> Optional[Any]:
    """The decimal a side table gives a column to hold ``integer`` + ``frac``
    digits while keeping every value it holds now; None past decimal(38).

    A column keeps its declared integer room when that fits; a decimal(38,0)
    has none to spare for a fraction, so its room shrinks to the digits its
    values actually have (``held_digits``, measured) and what the source
    needs — never below either.
    """
    from pyiceberg.types import DecimalType, IntegerType, LongType

    if isinstance(field_type, DecimalType):
        room, scale = int(field_type.precision) - int(field_type.scale), int(field_type.scale)
    elif isinstance(field_type, IntegerType):
        room, scale = 10, 0
    elif isinstance(field_type, LongType):
        room, scale = 19, 0
    else:
        return None
    scale = max(scale, frac)
    room = max(room, integer)
    if room + scale > _ICEBERG_MAX_PRECISION and held_digits is not None:
        room = max(integer, int(held_digits), 1)
    precision = room + scale
    return DecimalType(precision, scale) if precision <= _ICEBERG_MAX_PRECISION else None


def standard_scale_for(integer_needed: int) -> int:
    """Decimals a standard column keeps when its integer part needs ``integer_needed`` digits.

    decimal(38,18) while 20 integer digits are enough, fewer only for a
    column whose data needs more (`numeric_profile.STANDARD_SCALE`).
    """
    from app.services.codegen.numeric_profile import STANDARD_SCALE

    return max(0, min(STANDARD_SCALE, 38 - int(integer_needed)))


def table_rows(namespace: str, table: str) -> int:
    """Rows of the table's current snapshot (0 for none): a manifest read, no scan."""
    from app.integrations.iceberg_client import get_iceberg_catalog

    snapshot = get_iceberg_catalog().load_table((namespace, table)).current_snapshot()
    return int((snapshot.summary or {}).get("total-records", 0)) if snapshot is not None else 0


async def held_integer_digits(namespace: str, table: str, columns: list[str]) -> dict[str, int]:
    """Most integer digits any value of each column has in the serving table."""
    if not columns:
        return {}
    catalog = _sr_catalogs()[0]
    parts = ", ".join(f"MAX(ABS(`{c}`))" for c in columns)
    conn = await _sr_connect()
    try:
        row = (await _sr_rows(conn, f"SELECT {parts} FROM {_sr_ident(catalog, namespace, table)}"))[0]
    finally:
        conn.close()
    out: dict[str, int] = {}
    for column, value in zip(columns, row):
        digits = len(str(int(abs(value)))) if value is not None and int(abs(value)) else 1
        out[column] = digits
    return out


def _sr_ident(*parts: str) -> str:
    for part in parts:
        if not re.fullmatch(r"[A-Za-z0-9_$#]{1,128}", part or ""):
            raise RetypeError(f"Tên không hợp lệ: {part!r}")
    return ".".join(f"`{part}`" for part in parts)


def _sr_catalogs() -> list[str]:
    """The StarRocks catalogs over this lake: both are refreshed after a swap."""
    from app.core.config import settings

    first = settings.STARROCKS_ICEBERG_CATALOG or "iceberg_catalog"
    return [first] + [c for c in ("iceberg", "iceberg_catalog") if c != first]


async def _sr_connect():
    import aiomysql

    from app.core.config import settings
    from app.core.starrocks_dsn import parse_starrocks_dsn

    cfg = parse_starrocks_dsn(settings.STARROCKS_URL)
    return await aiomysql.connect(**cfg.aiomysql_kwargs(connect_timeout=10), autocommit=True)


async def _sr_rows(conn, sql: str, params: tuple = ()) -> list[tuple]:
    async with conn.cursor() as cur:
        await cur.execute(sql, params or None)
        return list(await cur.fetchall()) if cur.description else []


async def _sr_long(
    conn, sql: str, params: tuple, *,
    heartbeat: Callable[[], Awaitable[None]],
    stopped: Callable[[], Awaitable[Optional[str]]],
) -> list[tuple]:
    """One long statement, keeping the run alive and stoppable (KILL QUERY)."""
    # The connection sat idle while a part was copied: 40+ minutes for one
    # part of BSS_TINHCUOC_DBTB, and the network dropped it every time
    # (20/10/2026, "Lost connection" on the first statement after the copy).
    await conn.ping(reconnect=True)
    connection_id = int((await _sr_rows(conn, "SELECT CONNECTION_ID()"))[0][0])
    task = asyncio.ensure_future(_sr_rows(conn, sql, params))
    while True:
        done, _ = await asyncio.wait({task}, timeout=_POLL_SEC)
        if done:
            return task.result()
        reason = await stopped()
        if not reason:
            await heartbeat()
            continue
        killer = await _sr_connect()
        try:
            await _sr_rows(killer, f"KILL QUERY {connection_id}")
        except Exception:  # noqa: BLE001 — the statement ends with the run either way
            pass
        finally:
            killer.close()
        await asyncio.gather(task, return_exceptions=True)
        raise RetypeAborted(reason)


async def refresh_starrocks(namespace: str, table: str) -> None:
    conn = await _sr_connect()
    try:
        for catalog in _sr_catalogs():
            try:
                await _sr_rows(conn, f"REFRESH EXTERNAL TABLE {_sr_ident(catalog, namespace, table)}")
            except Exception as exc:  # noqa: BLE001 — a catalog this cluster lacks
                logger.info("starrocks_refresh_skipped", catalog=catalog, error=str(exc)[:200])
    finally:
        conn.close()


def _fingerprint_sql(fq: str, columns: list[tuple[str, Any]], where: str) -> str:
    """Row count and, per column, what proves a copy (sum of exact numbers,
    checksum of the text of anything else; non-NULL count for every column)."""
    from pyiceberg.types import BooleanType, DecimalType, IntegerType, LongType

    parts = ["COUNT(*)"]
    for name, field_type in columns:
        col = f"`{name}`"
        parts.append(f"COUNT({col})")
        if isinstance(field_type, BooleanType):
            # Summed as 0/1: the copy may hold it as a number, whose text differs.
            parts.append(f"SUM(CAST({col} AS BIGINT))")
        elif isinstance(field_type, DecimalType):
            # Summed as the source column's own type on both sides: a copy's
            # values came from it, so the cast back is exact, while StarRocks
            # wraps a sum past the widened type's integer digits silently
            # (ACCT_KEY decimal(38,14), 24.7M keys of 22 digits → negative, 05/10).
            parts.append(f"SUM(CAST({col} AS DECIMAL({field_type.precision},{field_type.scale})))")
        elif isinstance(field_type, (IntegerType, LongType)):
            parts.append(f"SUM({col})")
        else:
            parts.append(f"SUM(CRC32(CAST({col} AS VARCHAR)))")
    return f"SELECT {', '.join(parts)} FROM {fq} WHERE {where}"


# Columns per fingerprint statement: a 210-column table (BSS_TINHCUOC_DBTB)
# otherwise sends 630 aggregates over a 55M-row part in one statement;
# narrower ones each finish sooner and compare the same thing.
_FINGERPRINT_COLUMNS = 48


async def _fingerprint(
    conn, fq: str, columns: list[tuple[str, Any]], where: str, params: tuple, *,
    heartbeat: Callable[[], Awaitable[None]],
    stopped: Callable[[], Awaitable[Optional[str]]],
) -> tuple:
    """`_fingerprint_sql`'s row for all ``columns``, read a group of columns at a time."""
    row: Optional[tuple] = None
    for start in range(0, max(1, len(columns)), _FINGERPRINT_COLUMNS):
        part = (await _sr_long(
            conn, _fingerprint_sql(fq, columns[start:start + _FINGERPRINT_COLUMNS], where), params,
            heartbeat=heartbeat, stopped=stopped,
        ))[0]
        # Every group starts with the same COUNT(*); keep it once.
        row = tuple(part) if row is None else row + tuple(part[1:])
    return row or ()


def _retyped_schema(schema: Any, changes: dict[str, Any]) -> Any:
    """The same schema — field ids, names, order, requiredness — with
    ``changes`` (UPPER column → Iceberg type) applied."""
    from pyiceberg.schema import Schema
    from pyiceberg.types import NestedField

    fields = []
    for f in schema.fields:
        new_type = changes.get(f.name.upper(), f.field_type)
        fields.append(NestedField(f.field_id, f.name, new_type, required=f.required, doc=f.doc))
    return Schema(*fields, identifier_field_ids=list(schema.identifier_field_ids))


# Rows gathered before one append: a few hundred MB of Arrow for a wide table,
# and never more than _COPY_FLUSH_BYTES (182 columns: ~1.5 GB per million rows).
_COPY_FLUSH_ROWS = 1_000_000
_COPY_FLUSH_BYTES = 512 * 1024 * 1024
_COPY_BATCH_ROWS = 100_000


def _cast_rows(table, target):
    """``table`` in the side table's types; pyarrow has no boolean → decimal cast, so a
    boolean becoming a number goes through int8 (true = 1)."""
    import pyarrow as pa

    for index, field in enumerate(target):
        column = table.column(index)
        if pa.types.is_boolean(column.type) and not pa.types.is_boolean(field.type):
            table = table.set_column(index, table.field(index).name, column.cast(pa.int8()))
    return table.cast(target)


def _copy_chunk(source, side_ident, key: Optional[str], values: Optional[list], stop) -> int:
    """Copy the rows of ``source`` whose ``key`` is in ``values`` (None: all; [None]: NULL) into the side table.

    Read file by file and row group by row group with pyarrow — the scan
    plan prunes the files — cast to the side table's types and appended with
    pyiceberg, one snapshot per chunk. Not through StarRocks: the files
    StarRocks 4.0 writes into Iceberg carry decimal bounds that make a filter
    on that column find nothing (DAY_KEY = 20240201 → 0 of 135,210 rows,
    05/10). Columns are matched by Iceberg field id, as Iceberg reads them.
    ``stop`` is checked between row groups.
    """
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq
    from pyiceberg.expressions import AlwaysTrue, In, IsNull

    from app.integrations.iceberg_client import get_iceberg_catalog

    cat = get_iceberg_catalog()
    side = cat.load_table(side_ident)
    target = side.schema().as_arrow()
    names = [f.name for f in side.schema().fields]
    if key is None:
        row_filter, keys = AlwaysTrue(), None
    elif values == [None]:
        row_filter, keys = IsNull(key), None
    else:
        row_filter = In(key, list(values))
        keys = pa.array(list(values), type=target.field(key).type)
    tasks = list(source.scan(row_filter=row_filter).plan_files())
    if any(task.delete_files for task in tasks):
        raise RetypeError(f"{source.name()} có delete file; chưa chép được an toàn")
    copied = 0
    pending: list = []
    pending_rows = pending_bytes = 0
    tx = side.transaction()
    for task in tasks:
        with source.io.new_input(task.file.file_path).open() as handle:
            parquet = pq.ParquetFile(handle)
            by_id: dict[int, str] = {}
            for field in parquet.schema_arrow:
                field_id = (field.metadata or {}).get(b"PARQUET:field_id")
                if field_id is not None:
                    by_id[int(field_id)] = field.name
            mapped = {f.name: by_id.get(f.field_id) for f in side.schema().fields}
            columns = [c for c in mapped.values() if c]
            for batch in parquet.iter_batches(batch_size=_COPY_BATCH_ROWS, columns=columns):
                if stop.is_set():
                    raise RetypeAborted("đã yêu cầu dừng")
                table = pa.Table.from_arrays(
                    [batch.column(mapped[n]) if mapped[n] else pa.nulls(batch.num_rows) for n in names],
                    names=names,
                )
                if key is not None:
                    column = table.column(key)
                    mask = pc.is_null(column) if keys is None else pc.is_in(
                        column.cast(keys.type), value_set=keys,
                    )
                    table = table.filter(mask)
                if table.num_rows == 0:
                    continue
                pending.append(_cast_rows(table, target))
                pending_rows += table.num_rows
                pending_bytes += pending[-1].nbytes
                if pending_rows >= _COPY_FLUSH_ROWS or pending_bytes >= _COPY_FLUSH_BYTES:
                    tx.append(pa.concat_tables(pending))
                    copied += pending_rows
                    pending, pending_rows, pending_bytes = [], 0, 0
                    # Give the batches back to the OS: Arrow's pool otherwise
                    # keeps them, and a 210-column table outgrew 6 GB within
                    # the hour (BSS_TINHCUOC_DBTB, 20/10/2026).
                    pa.default_memory_pool().release_unused()
    if pending:
        tx.append(pa.concat_tables(pending))
        copied += pending_rows
    if copied:
        tx.commit_transaction()
    return copied


async def _in_thread_keeping_alive(fn, *, heartbeat, stopped, stop) -> Any:
    """Run ``fn`` in a thread; keep the run alive and pass a stop request on."""
    task = asyncio.ensure_future(asyncio.to_thread(fn))
    while True:
        done, _ = await asyncio.wait({task}, timeout=_POLL_SEC)
        if done:
            return task.result()
        reason = await stopped()
        if reason:
            stop.set()
            await asyncio.gather(task, return_exceptions=True)
            raise RetypeAborted(reason)
        await heartbeat()


async def retype_lake_table(
    *,
    namespace: str,
    table: str,
    tag: str,
    changes: dict[str, Any],
    chunk_column: Optional[str],
    max_rows: Optional[int],
    heartbeat: Callable[[], Awaitable[None]],
    stopped: Callable[[], Awaitable[Optional[str]]],
    log: Callable[[str], None],
    keep_old: bool = False,
    run_id: Optional[str] = None,
) -> dict[str, Any]:
    """Copy ``table`` into a side table with ``changes`` and swap it in.

    ``tag`` names the old table kept or dropped after the swap
    (``<table>__old_<tag>_<attempt>``). Raises `RetypeError` with the serving
    table as it was. The swap itself is recorded and settled from the catalog
    (`_retype_recovery`): a rename whose reply is lost, or a process that dies
    between the two renames, is finished or undone — never left without its
    serving name, and nothing is dropped while the outcome is unknown.
    """
    import os

    from orchestration.assets import _retype_recovery as recovery

    attempt = os.urandom(3).hex()
    side, old = f"{table}__std_{attempt}", f"{table}__old_{tag}_{attempt}"
    _sr_ident(namespace, table, side, old)
    try:
        held = await recovery.lock(namespace, table)
    except recovery.RetypeLockBusy as exc:
        raise RetypeError(str(exc)) from exc
    try:
        # A swap this table was left in by a dead process is settled first.
        if recovery.STUCK in await recovery.settle_table(namespace, table):
            raise RetypeError(
                f"{namespace}.{table} còn một lần đổi kiểu dở dang không tự xử lý được"
            )
        return await _retype_locked(
            namespace=namespace, table=table, side=side, old=old, changes=changes,
            chunk_column=chunk_column, max_rows=max_rows, heartbeat=heartbeat,
            stopped=stopped, log=log, keep_old=keep_old, run_id=run_id,
        )
    finally:
        await held.close()


async def _retype_locked(
    *,
    namespace: str,
    table: str,
    side: str,
    old: str,
    changes: dict[str, Any],
    chunk_column: Optional[str],
    max_rows: Optional[int],
    heartbeat: Callable[[], Awaitable[None]],
    stopped: Callable[[], Awaitable[Optional[str]]],
    log: Callable[[str], None],
    keep_old: bool,
    run_id: Optional[str],
) -> dict[str, Any]:
    import time

    from app.integrations.iceberg_client import get_iceberg_catalog
    from orchestration.assets import _retype_recovery as recovery

    cat = get_iceberg_catalog()
    started = time.monotonic()
    tbl = await asyncio.to_thread(cat.load_table, (namespace, table))
    snapshot = tbl.current_snapshot()
    rows = int((snapshot.summary or {}).get("total-records", 0)) if snapshot is not None else 0
    if max_rows is not None and rows > max_rows:
        raise RetypeTooLarge(table, rows, max_rows)
    upper = {k.upper(): v for k, v in changes.items()}
    missing = sorted(set(upper) - {f.name.upper() for f in tbl.schema().fields})
    if missing:
        raise RetypeError(f"{table} không có cột {', '.join(missing)}")
    retyped = [
        {"column": f.name, "from": str(f.field_type), "to": str(upper[f.name.upper()])}
        for f in tbl.schema().fields if f.name.upper() in upper
    ]
    swapped = False
    # The side table may be dropped on the way out until the swap is recorded;
    # from then on only the settle, reading the catalog, decides.
    disposable = True
    conn = await _sr_connect()
    try:
        await asyncio.to_thread(
            cat.create_table, (namespace, side),
            schema=_retyped_schema(tbl.schema(), upper),
            partition_spec=tbl.spec(),
            sort_order=tbl.sort_order(),
            properties=dict(tbl.properties),
        )
        await refresh_starrocks(namespace, side)
        catalog = _sr_catalogs()[0]
        src, dst = _sr_ident(catalog, namespace, table), _sr_ident(catalog, namespace, side)
        fields = [(f.name, f.field_type) for f in tbl.schema().fields]
        chunks: list[tuple[str, tuple, Optional[list]]] = [("1=1", (), None)]
        key_name: Optional[str] = None
        if chunk_column and chunk_column.upper() in {n.upper() for n, _ in fields}:
            key_name = next(n for n, _ in fields if n.upper() == chunk_column.upper())
            key = f"`{key_name}`"
            counts = await _sr_long(
                conn, f"SELECT {key}, COUNT(*) FROM {src} GROUP BY {key}", (),
                heartbeat=heartbeat, stopped=stopped,
            )
            if 0 < len(counts) <= _CHUNK_LIMIT:
                chunks = []
                for values in pack_chunks([(v, int(c)) for v, c in counts]):
                    if values == [None]:
                        chunks.append((f"{key} IS NULL", (), [None]))
                    else:
                        chunks.append((f"{key} IN ({', '.join(['%s'] * len(values))})", tuple(values), values))
            else:
                key_name = None
        log(
            f"Chép {namespace}.{table} ({rows:,} dòng) sang {side} theo {len(chunks)} phần "
            "để đổi kiểu " + ", ".join(f"{r['column']} {r['from']}→{r['to']}" for r in retyped)
        )
        copied = 0
        stop = threading.Event()
        for index, (where, params, values) in enumerate(chunks):
            reason = await stopped()
            if reason:
                raise RetypeAborted(reason)
            await _in_thread_keeping_alive(
                lambda: _copy_chunk(tbl, (namespace, side), key_name if values is not None else None,
                                    values, stop),
                heartbeat=heartbeat, stopped=stopped, stop=stop,
            )
            await refresh_starrocks(namespace, side)
            before = await _fingerprint(conn, src, fields, where, params,
                                        heartbeat=heartbeat, stopped=stopped)
            after = await _fingerprint(conn, dst, fields, where, params,
                                       heartbeat=heartbeat, stopped=stopped)
            if tuple(before) != tuple(after):
                differing = [
                    name for i, (name, _t) in enumerate(fields)
                    if tuple(before[1 + 2 * i: 3 + 2 * i]) != tuple(after[1 + 2 * i: 3 + 2 * i])
                ]
                raise RetypeError(
                    f"phần {index + 1}: bản chép khác bảng gốc (dòng {before[0]} ≠ {after[0]}"
                    + (f"; cột {', '.join(differing[:5])}" if differing else "") + ")"
                )
            copied += int(after[0] or 0)
            await heartbeat()
        total = int((await _sr_rows(conn, f"SELECT COUNT(*) FROM {src}"))[0][0])
        if copied != total:
            raise RetypeError(f"chép {copied} dòng nhưng {table} có {total}")
        copy_seconds = round(time.monotonic() - started, 1)

        # The swap: two catalog renames under a recorded intent.
        current = await asyncio.to_thread(cat.load_table, (namespace, table))
        now = current.current_snapshot()
        if (now.snapshot_id if now else None) != (snapshot.snapshot_id if snapshot else None):
            raise RetypeError(f"{table} có dữ liệu mới trong lúc chép; giữ nguyên bảng cũ")
        copy_table = await asyncio.to_thread(cat.load_table, (namespace, side))
        intent_id = await recovery.open_intent(
            namespace=namespace, table=table, side=side, old=old, run_id=run_id,
            detail={
                "original_uuid": str(current.metadata.table_uuid),
                "side_uuid": str(copy_table.metadata.table_uuid),
                "source_snapshot_id": now.snapshot_id if now else None,
                "keep_old": keep_old, "retyped": retyped, "rows": copied,
            },
        )
        disposable = False
        try:
            await asyncio.to_thread(cat.rename_table, (namespace, table), (namespace, old))
            await recovery.set_phase(intent_id, "retype_moved")
            await asyncio.to_thread(cat.rename_table, (namespace, side), (namespace, table))
        except asyncio.CancelledError:
            # The rename may still complete in its thread: the healer settles
            # it once this process lets go of the lock.
            raise
        except Exception as exc:
            phase = await recovery.settle({
                "id": intent_id, "database_name": namespace, "base_table": table,
                "candidate_table": side, "backup_table": old,
                "detail": {
                    "original_uuid": str(current.metadata.table_uuid),
                    "side_uuid": str(copy_table.metadata.table_uuid),
                    "source_snapshot_id": now.snapshot_id if now else None,
                    "keep_old": keep_old,
                },
            })
            if phase == recovery.UNDONE:
                raise RetypeError(f"đổi tên bảng lỗi ({exc}); bảng gốc đã được trả về") from exc
            if phase != recovery.DONE:
                raise RetypeError(
                    f"đổi tên bảng lỗi ({exc}) và không tự xử lý được; {namespace}.{table}, "
                    f"{old}, {side} được giữ nguyên để xử lý tay"
                ) from exc
            log(f"Đổi tên {table} báo lỗi ({exc}) nhưng đã hoàn tất theo trạng thái catalog")
        else:
            kept_old = keep_old
            dropped = False
            if not keep_old:
                try:
                    await asyncio.to_thread(cat.drop_table, (namespace, old))
                    dropped = True
                except Exception as exc:  # noqa: BLE001 — left for the operator
                    logger.warning("lake_old_table_kept", table=old, error=str(exc)[:200])
            await recovery.set_phase(intent_id, recovery.DONE, old_dropped=dropped, keep_old=kept_old)
        swapped = True
        await refresh_starrocks(namespace, table)
        exists = await asyncio.to_thread(iceberg_field_types, namespace, old)
        kept = old if exists is not None else None
        evidence = {
            "table": f"{namespace}.{table}", "retyped": retyped, "rows": copied,
            "chunks": len(chunks), "copy_seconds": copy_seconds,
            "seconds": round(time.monotonic() - started, 1), "old_table": kept,
        }
        logger.info("lake_table_retyped", **evidence)
        return evidence
    finally:
        conn.close()
        if not swapped and disposable:
            try:
                await asyncio.to_thread(cat.drop_table, (namespace, side))
            except Exception:  # noqa: BLE001
                pass
