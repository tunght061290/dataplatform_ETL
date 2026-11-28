"""Say what a candidate watermark column actually holds, read from the source.

A name and a declared type cannot tell a calendar day from a billing month
written as a date (`NUMBER(8,0)` is either); the values can. Oracle answers from
optimizer statistics first (`watermark_stats`) and is sampled only when the
column was never analysed; other sources are sampled. Never an aggregate:
`MIN`/`MAX` over an unindexed column is a full scan, which must not ride on a
wizard click. Neither statistics nor a sample prove global monotonicity.
"""
from __future__ import annotations

import asyncio
import re
from typing import Any, Optional

import structlog

from app.services.codegen.watermark_stats import (
    is_sentinel,
    probe_oracle_stats,
    profile_from_cached_column,
)

logger = structlog.get_logger()

SAMPLE_SIZE = 2000
_QUERY_TIMEOUT_SEC = 15

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$#]*$")


class UnsafeIdentifier(ValueError):
    """Raised rather than interpolating anything unexpected into SQL."""


def _ident(value: str, *, what: str) -> str:
    """Identifiers reach SQL by interpolation, so they are checked, not quoted.

    Schema/table/column all originate from the crawler's own catalogue rather
    than free text, but this runs against a customer's production database and
    a typo in a caller must fail here instead of downstream.
    """
    name = (value or "").strip()
    if not _IDENT_RE.match(name):
        raise UnsafeIdentifier(f"{what} không hợp lệ: {value!r}")
    return name


def sample_sql(db_type: str, schema: Optional[str], table: str, column: str) -> str:
    """Read at most N physical result rows, including NULLs, without sorting."""
    col = _ident(column, what="Tên cột")
    tbl = _ident(table, what="Tên bảng")
    qualified = f"{_ident(schema, what='Tên schema')}.{tbl}" if schema else tbl
    kind = (db_type or "").casefold()
    if kind == "oracle":
        return f"SELECT {col} FROM {qualified} WHERE ROWNUM <= {SAMPLE_SIZE}"
    if kind in ("sqlserver", "mssql"):
        return f"SELECT TOP {SAMPLE_SIZE} {col} FROM {qualified}"
    return f"SELECT {col} FROM {qualified} LIMIT {SAMPLE_SIZE}"


def null_count_sql(db_type: str, schema: Optional[str], table: str, column: str) -> str:
    """Compatibility helper: NULL filtering occurs AFTER the sample limit."""
    col = _ident(column, what="Tên cột")
    sample = sample_sql(db_type, schema, table, column)
    return f"SELECT COUNT(*) FROM ({sample}) s WHERE {col} IS NULL"


_ALL_DIGITS_RE = re.compile(r"^\d+$")


def classify_sample(values: list[Any]) -> dict[str, Any]:
    """Derive grain, encoding and anchor from observed values, independently.

    A billing period written as `20260701` has a yyyymmdd encoding but a month
    grain. Returns `grain` ('day' | 'month' | None), `encoding`, `anchor`
    ('period_start' | 'period_end' | None) and the evidence behind them.
    """
    texts = [str(v).strip() for v in values if v is not None and str(v).strip()]
    texts = [t for t in texts if not is_sentinel(t)] or texts
    out: dict[str, Any] = {
        "sampled": len(texts),
        "distinct": len({t for t in texts}),
        "examples": [],
        "grain": None,
        "encoding": None,
        "anchor": None,
        "monotonic_hint": None,
    }
    if not texts:
        return out
    seen: list[str] = []
    for t in texts:
        if t not in seen:
            seen.append(t)
        if len(seen) >= 5:
            break
    out["examples"] = seen

    digits = [t for t in texts if _ALL_DIGITS_RE.match(t)]
    if len(digits) == len(texts):
        widths = {len(t) for t in digits}
        from datetime import datetime
        if widths in ({6}, {8}):
            try:
                for value in digits:
                    datetime.strptime(value, "%Y%m" if widths == {6} else "%Y%m%d")
            except ValueError:
                out["encoding"] = "integer"
                return out
        if widths == {6}:
            out.update(grain="month", encoding="yyyymm")
            return out
        if widths == {8}:
            out["encoding"] = "yyyymmdd"
            days = {t[6:] for t in digits}
            if days == {"01"}:
                # Every value lands on the first of a month: this is a period
                # identifier, not a calendar day.
                out.update(grain="month", anchor="period_start")
            elif all(int(t[6:]) == __import__("calendar").monthrange(int(t[:4]), int(t[4:6]))[1] for t in digits):
                out.update(grain="month", anchor="period_end")
            else:
                out.update(grain="day", anchor=None)
            return out
        # Not a date shape. A wide spread of distinct values reads as a
        # sequence; a handful of repeats reads as a category, which is the
        # case AWS Glue warns about ("values reused throughout your dataset").
        out["encoding"] = "integer"
        if out["distinct"] >= max(2, int(len(texts) * 0.9)):
            out["monotonic_hint"] = "sequence_like"
        elif out["distinct"] <= max(1, len(texts) // 20):
            out["monotonic_hint"] = "low_cardinality"
        return out

    iso = [t for t in texts if re.match(r"^\d{4}-\d{2}-\d{2}", t)]
    if len(iso) == len(texts):
        has_time = any(len(t) > 10 for t in texts)
        out["encoding"] = "iso_datetime" if has_time else "iso_date"
        days = {t[8:10] for t in texts}
        out["grain"] = "month" if days == {"01"} and not has_time else "day"
        if out["grain"] == "month":
            out["anchor"] = "period_start"
        return out

    out["encoding"] = "text"
    return out


async def probe_watermark_column(
    *,
    db_type: str,
    params: dict[str, Any],
    schema: Optional[str],
    table: str,
    column: str,
    cached_column: Optional[dict[str, Any]] = None,
) -> dict[str, Any]:
    """Classify from cached statistics, live statistics, then a sample.

    Never raises: a failure returns `ok: False` with the reason and the wizard
    keeps its name-based suggestion. Every path returns the same keys.
    """
    result: dict[str, Any] = {
        "ok": False,
        "error": None,
        "null_in_sample": None,
        **dict.fromkeys(("source", "low", "high", "analyzed_at")),
        **classify_sample([]),
    }
    cached = profile_from_cached_column(cached_column)
    if cached is not None:
        return {**result, **cached}
    try:
        if db_type.casefold() == "oracle":
            sample_sql(db_type, schema, table, column)  # reject bad identifiers first
            try:
                stats = await probe_oracle_stats(
                    params, schema, table, column, (cached_column or {}).get("data_type"),
                )
            except TimeoutError:
                stats = None  # a slow dictionary must not cost small tables their sample
            if stats is not None:
                result.update(stats)
                result["ok"] = True
                return result
            # Oracle owns its deadline and must retain its cleanup task.
            values, nulls = await _run(db_type, params, schema, table, column)
        else:
            values, nulls = await asyncio.wait_for(
                _run(db_type, params, schema, table, column), timeout=_QUERY_TIMEOUT_SEC,
            )
    except UnsafeIdentifier as exc:
        result["error"] = str(exc)
        return result
    except asyncio.TimeoutError:
        result["error"] = "Nguồn chưa trả lời kịp nên chưa kiểm tra được giá trị thật."
        return result
    except Exception as exc:  # noqa: BLE001 - a probe must never block a wizard
        logger.warning(
            "watermark_probe_failed",
            table=table, column=column, error=str(exc),
        )
        result["error"] = "Không đọc được dữ liệu mẫu từ nguồn."
        return result

    result.update(classify_sample(values))
    result["sampled"] = len(values)
    result["null_in_sample"] = nulls
    result["source"] = "sample"
    result["ok"] = True
    return result


async def _run(
    db_type: str,
    params: dict[str, Any],
    schema: Optional[str],
    table: str,
    column: str,
) -> tuple[list[Any], int]:
    kind = (db_type or "").casefold()
    sql = sample_sql(kind, schema, table, column)
    nulls_sql = null_count_sql(kind, schema, table, column)
    if kind == "oracle":
        from app.services.codegen.source_probe import run_oracle_probe
        return await run_oracle_probe(params, _run_oracle_sync, sql, nulls_sql, timeout=_QUERY_TIMEOUT_SEC)
    if kind in ("postgresql", "postgres"):
        return await _run_postgres(params, sql, nulls_sql)
    if kind in ("mysql", "singlestore", "starrocks"):
        return await _run_mysql(params, sql, nulls_sql)
    raise ValueError(f"Chưa hỗ trợ dò cột mốc cho nguồn {db_type!r}")


def _run_oracle_sync(
    params: dict[str, Any], sql: str, nulls_sql: str, *, request=None,
) -> tuple[list[Any], int]:
    from app.services.codegen.source_probe import DeadlineCursor, ProbeRequest
    import time
    request = request or ProbeRequest(time.monotonic() + _QUERY_TIMEOUT_SEC)
    request.checkpoint()
    from app.services.codegen.numeric_profile import _connect_oracle_sync

    db = _connect_oracle_sync(params)
    request.db = db
    try:
        request.checkpoint()
        cur = DeadlineCursor(db.cursor(), request)
        try:
            cur.execute(sql)
            values = [r[0] for r in cur.fetchall()]
        finally:
            cur.close()
    finally:
        db.close()
    return values, sum(v is None for v in values)


async def _run_postgres(
    params: dict[str, Any], sql: str, nulls_sql: str,
) -> tuple[list[Any], int]:
    import asyncpg

    conn = await asyncpg.connect(
        host=params["host"], port=params["port"], user=params["user"],
        password=params["password"],
        database=params.get("database") or "postgres", timeout=10,
    )
    try:
        rows = await conn.fetch(sql)
        nulls = sum(r[0] is None for r in rows)
    finally:
        await conn.close()
    return [r[0] for r in rows], int(nulls or 0)


async def _run_mysql(
    params: dict[str, Any], sql: str, nulls_sql: str,
) -> tuple[list[Any], int]:
    import aiomysql

    conn = await aiomysql.connect(
        host=params["host"], port=params["port"], user=params["user"],
        password=params["password"], db=params.get("database") or None,
        connect_timeout=10, autocommit=True,
    )
    try:
        cur = await conn.cursor()
        try:
            await cur.execute(sql)
            values = [r[0] for r in await cur.fetchall()]
        finally:
            await cur.close()
    finally:
        conn.close()
    return values, sum(v is None for v in values)
