"""Classify a watermark column from Oracle optimizer statistics, without reading rows.

Sampling rows does not finish on the BI estate's partitioned fact tables
(`SELECT DAY_KEY ... WHERE ROWNUM <= 2000` on 188 M rows ran past 60 s), while
ALL_TAB_COL_STATISTICS already holds each column's low/high value and distinct
count. Those settle encoding and grain; the statement is bound so it stays
parsed in the shared pool (first parse ~9 s on BI, then ~0.1 s).
"""
from __future__ import annotations

import re
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Optional

# Single view on purpose: joined with ALL_TAB_COLUMNS, BI planned it past 60 s.
STATS_SQL = (
    "SELECT num_distinct, num_nulls, low_value, high_value, last_analyzed "
    "FROM all_tab_col_statistics "
    "WHERE owner = :owner AND table_name = :tbl AND column_name = :col"
)

_SENTINEL_RE = re.compile(r"^(-\d+|0+|9{6,})$")
_TYPE_ARGS_RE = re.compile(r"\(\s*\d+\s*(,\s*\d+\s*)?\)")
# Enough for a cached dictionary plan; the crawler's cached bounds are the main path.
_STATS_TIMEOUT_SEC = 10


def decode_oracle_number(raw: bytes) -> Optional[Decimal]:
    """Oracle NUMBER wire format: exponent byte, then base-100 digits."""
    if not raw:
        return None
    if raw == b"\x80":
        return Decimal(0)
    head = raw[0]
    if head & 0x80:
        exponent, sign = (head & 0x7F) - 65, 1
        digits = [b - 1 for b in raw[1:]]
    else:
        exponent, sign = ((~head) & 0x7F) - 65, -1
        body = raw[1:-1] if raw[-1] == 102 else raw[1:]
        digits = [101 - b for b in body]
    value = sum(
        (Decimal(d) * (Decimal(100) ** (exponent - i)) for i, d in enumerate(digits)),
        Decimal(0),
    )
    return sign * value


def _number_text(value: Decimal) -> str:
    if value == value.to_integral_value():
        return str(int(value))
    return format(value.normalize(), "f")


def _decode_oracle_date(raw: bytes) -> Optional[str]:
    if len(raw) < 7:
        return None
    year = (raw[0] - 100) * 100 + (raw[1] - 100)
    value = datetime(year, raw[2], raw[3], raw[4] - 1, raw[5] - 1, raw[6] - 1)
    return value.strftime("%Y-%m-%d %H:%M:%S")


def decode_oracle_bound(data_type: Optional[str], raw: Any) -> Optional[str]:
    """LOW_VALUE / HIGH_VALUE as text in the shape the column holds, or None."""
    if raw is None:
        return None
    raw = bytes(raw)
    kind = " ".join(_TYPE_ARGS_RE.sub("", (data_type or "").upper()).split())
    try:
        if kind in ("NUMBER", "FLOAT", "INTEGER"):
            number = decode_oracle_number(raw)
            return None if number is None else _number_text(number)
        if kind == "DATE" or (kind.startswith("TIMESTAMP") and "ZONE" not in kind):
            return _decode_oracle_date(raw)
        # chr(0) in a text bound cannot be stored (Postgres) nor mean a format.
        if kind in ("CHAR", "VARCHAR2", "VARCHAR"):
            return raw.decode("utf-8", errors="replace").replace("\x00", "").strip() or None
        if kind in ("NCHAR", "NVARCHAR2"):
            return raw.decode("utf-16-be", errors="replace").replace("\x00", "").strip() or None
    except (ValueError, IndexError, ArithmeticError):
        return None
    return None


def is_sentinel(value: str) -> bool:
    """0 / -1 / 99999999: the "unknown" and "open-ended" keys a DWH writes into date keys."""
    return bool(_SENTINEL_RE.match(value.strip()))


def _as_date(value: str) -> Optional[date]:
    digits = value.replace("-", "")[:8]
    try:
        if len(digits) == 8:
            return datetime.strptime(digits, "%Y%m%d").date()
        if len(digits) == 6:
            return datetime.strptime(digits, "%Y%m").date()
    except ValueError:
        return None
    return None


def classify_stats(
    *, low: Optional[str], high: Optional[str],
    num_distinct: Optional[int], num_nulls: Optional[int],
) -> dict[str, Any]:
    from app.services.codegen.watermark_probe import classify_sample

    present = [v for v in (low, high) if v is not None]
    bounds = [v for v in present if not is_sentinel(v)] or present
    out = classify_sample(bounds)
    ndv = int(num_distinct) if num_distinct is not None else None
    out.update(
        source="stats", low=low, high=high, sampled=0,
        distinct=ndv or 0, null_in_sample=num_nulls, monotonic_hint=None,
    )
    encoding = out["encoding"]
    first, last = (_as_date(bounds[0]), _as_date(bounds[-1])) if len(bounds) == 2 else (None, None)
    if ndv and first and last and encoding in ("yyyymmdd", "yyyymm", "iso_date"):
        months = (last.year - first.year) * 12 + last.month - first.month + 1
        capacity = months if encoding == "yyyymm" else (last - first).days + 1
        # More distinct values than the range can hold: not a date after all.
        if ndv > capacity * 1.05 + 3:
            out.update(encoding="integer", grain=None, anchor=None)
        elif encoding != "yyyymm" and ndv > months + 1:
            out.update(grain="day", anchor=None)
    elif encoding == "integer" and ndv is not None and ndv <= 12:
        out["monotonic_hint"] = "low_cardinality"
    return out


def profile_from_cached_column(col: Optional[dict[str, Any]]) -> Optional[dict[str, Any]]:
    """Low/high/NDV the crawler cached from optimizer statistics, classified."""
    if not col or (col.get("low_value") is None and col.get("high_value") is None):
        return None
    out = classify_stats(
        low=col.get("low_value"), high=col.get("high_value"),
        num_distinct=col.get("num_distinct"), num_nulls=col.get("num_nulls"),
    )
    out.update(ok=True, error=None, analyzed_at=None)
    return out


def read_oracle_stats_sync(
    params: dict[str, Any], schema: str, table: str, column: str, data_type: str,
    *, request,
) -> Optional[dict[str, Any]]:
    """One dictionary round trip; None when the column was never analysed."""
    from app.services.codegen.numeric_profile import _connect_oracle_sync
    from app.services.codegen.source_probe import DeadlineCursor

    request.checkpoint()
    db = _connect_oracle_sync(params)
    request.db = db
    try:
        request.checkpoint()
        cur = DeadlineCursor(db.cursor(), request)
        try:
            cur.execute(STATS_SQL, owner=schema, tbl=table, col=column)
            row = cur.fetchone()
        finally:
            cur.close()
    finally:
        db.close()
    if not row:
        return None
    ndv, nulls, low_raw, high_raw, analyzed = row
    low, high = decode_oracle_bound(data_type, low_raw), decode_oracle_bound(data_type, high_raw)
    if low is None and high is None:
        return None
    out = classify_stats(low=low, high=high, num_distinct=ndv, num_nulls=nulls)
    out["analyzed_at"] = analyzed.isoformat() if analyzed else None
    return out


async def probe_oracle_stats(
    params: dict[str, Any], schema: Optional[str], table: str, column: str,
    data_type: Optional[str],
) -> Optional[dict[str, Any]]:
    """Live statistics for a column the crawler has not profiled yet."""
    if not schema or not data_type:
        return None
    from app.services.codegen.source_probe import run_oracle_probe
    return await run_oracle_probe(
        params, read_oracle_stats_sync, schema, table, column, data_type,
        timeout=_STATS_TIMEOUT_SEC,
    )
