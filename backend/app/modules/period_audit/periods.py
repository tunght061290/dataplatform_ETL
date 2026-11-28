"""Pure helpers of the period audit: periods, check steps, samples. No I/O."""
from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Optional

FULL_TABLE = "*"
_MAX_PERIODS_PER_WINDOW = 400


def expand_window(lo: str, hi: str, kind: Optional[str]) -> list[str]:
    """The periods a loaded window `lo..hi` covers, oldest first.

    Day keys (yyyymmdd) step by day, month keys (yyyymm) by month. A window of
    another kind, or one that does not parse, covers nothing the audit can
    name and is skipped.
    """
    lo, hi = str(lo or "").strip(), str(hi or "").strip()
    try:
        if kind == "yyyymmdd" and len(lo) == len(hi) == 8:
            d, end = date(int(lo[:4]), int(lo[4:6]), int(lo[6:])), date(int(hi[:4]), int(hi[4:6]), int(hi[6:]))
            out = []
            while d <= end and len(out) < _MAX_PERIODS_PER_WINDOW:
                out.append(d.strftime("%Y%m%d"))
                d += timedelta(days=1)
            return out
        if kind == "yyyymm" and len(lo) == len(hi) == 6:
            y, m, ey, em = int(lo[:4]), int(lo[4:]), int(hi[:4]), int(hi[4:])
            out = []
            while (y, m) <= (ey, em) and len(out) < _MAX_PERIODS_PER_WINDOW:
                out.append(f"{y:04d}{m:02d}")
                y, m = (y + 1, 1) if m == 12 else (y, m + 1)
            return out
    except ValueError:
        return []
    return []


@dataclass(frozen=True)
class CheckSteps:
    """What a readiness check waits for, read off its SQL."""

    log_table: str
    # Column of the log the check binds to the slice: DATA_PROCESS_DAY or DAY_KEY.
    log_period_column: str
    # True when the check names the last day of a month and the table loads months.
    monthly: bool
    # (processor, task or None), one per sub-select of the check.
    steps: tuple[tuple[str, Optional[str]], ...]


_LOG_TABLE_RE = re.compile(r"\bFROM\s+([A-Za-z0-9_$#]+\.)?(STG_ETL_LOG)\b", re.I)
_PROC_RE = re.compile(r"ETL_PROCESSOR_NAME\s*=\s*'([^']+)'", re.I)
_TASK_RE = re.compile(r"ETL_TASK_NAME\s*=\s*'([^']+)'", re.I)
_SLICE_COL_RE = re.compile(
    r"\b(DATA_PROCESS_DAY|DAY_KEY)\s*(?:=\s*|BETWEEN\s+\{\{\s*slice_from\s*\}\}\s+AND\s+)\{\{\s*slice_to\s*\}\}",
    re.I,
)
# `last_day(M-1)` / `last_day(slice_to)` or the older `last_day_of_month(...)`.
_MONTH_END_RE = re.compile(r"\b(DATA_PROCESS_DAY|DAY_KEY)\s*=\s*\{\{[^}]*\blast_day(?:_of_month)?\s*\(", re.I)


def check_steps(check_sql: str) -> Optional[CheckSteps]:
    """The ETL-log steps a readiness check waits for, or None when it reads no ETL log.

    Each sub-select of the check names one processor and maybe one task; a
    processor without a task stands for all its tasks.
    """
    sql = check_sql or ""
    table = _LOG_TABLE_RE.search(sql)
    if not table:
        return None
    slice_col = _SLICE_COL_RE.search(sql)
    month_col = _MONTH_END_RE.search(sql)
    if slice_col:
        period_column, monthly = slice_col.group(1).upper(), False
    elif month_col:
        period_column, monthly = month_col.group(1).upper(), True
    else:
        return None
    steps: list[tuple[str, Optional[str]]] = []
    for chunk in re.split(r"\bSELECT\b", sql, flags=re.I):
        for proc in _PROC_RE.findall(chunk):
            task = _TASK_RE.search(chunk)
            step = (proc, task.group(1) if task else None)
            if step not in steps:
                steps.append(step)
    if not steps:
        return None
    owner = (table.group(1) or "").rstrip(".").upper()
    return CheckSteps(
        log_table=f"{owner}.{table.group(2).upper()}" if owner else table.group(2).upper(),
        log_period_column=period_column,
        monthly=monthly,
        steps=tuple(steps),
    )


def log_period_to_table_period(value: object, steps: CheckSteps) -> str:
    """The table's period for one value of the log's period column."""
    text = str(value)
    return text[:6] if steps.monthly else text


def sample_value(values: list, period: str, attempt: int) -> Optional[object]:
    """One sub-partition value for this period and check, different on the next check."""
    if not values:
        return None
    ordered = sorted(values, key=lambda v: (str(type(v)), v))
    digits = int(re.sub(r"\D", "", period) or 0)
    return ordered[(digits + attempt) % len(ordered)]
