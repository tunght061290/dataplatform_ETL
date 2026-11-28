"""Keep only each past month's last day in a lake table loaded day by day.

BI_OCDM_SYS_DWD_GEO_RVN_MTD_D is month-to-date per day: every daily slice
holds the whole month so far, about 19 M rows on the 1st and 110-125 M by the
month's end. Kept whole, the lake had 56 days and 4.47 billion rows (19/10/2026)
where a past month needs only its last day. The SingleStore copy is trimmed
the same way by a job of its own: past months keep their last day, the
current month keeps every day.

The latest day present in a past month is kept, not the calendar's last day:
a month whose final slice has not landed still keeps its newest day, and the
next pass drops that one once the real last day is in.

Only whole data files are dropped. Every daily load writes files holding one
day, so the delete is a metadata change: PyIceberg drops a file whose bounds
prove every row matches without reading it. A file spanning several days
would have to be read and rewritten (the 14 GB copy that killed the host on
19/10), so its days are left alone and reported.
The files are reclaimed later by the daily expiry (`_iceberg_gc`).
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from typing import Any, Callable, Iterable, Optional

from app.core.config import settings


@dataclass
class MonthEndPlan:
    keep: list[int] = field(default_factory=list)
    drop: list[int] = field(default_factory=list)
    # Days that should go but sit in a file spanning several days.
    blocked: list[int] = field(default_factory=list)


def _as_day(value: Any) -> Optional[date]:
    text = str(value).split(".")[0]
    if len(text) != 8 or not text.isdigit():
        return None
    try:
        return date(int(text[:4]), int(text[4:6]), int(text[6:]))
    except ValueError:
        return None


def plan_month_end(file_ranges: Iterable[tuple[int, int]], today: date) -> MonthEndPlan:
    """Which YYYYMMDD days to keep and drop, from each data file's (lower, upper)."""
    ranges = [(int(lo), int(hi)) for lo, hi in file_ranges]
    days = sorted({d for r in ranges for d in r})
    current = (today.year, today.month)
    newest: dict[tuple[int, int], int] = {}
    for value in days:
        day = _as_day(value)
        if day is None:
            continue
        month = (day.year, day.month)
        if month < current:
            newest[month] = max(newest.get(month, value), value)
    keep = {
        v for v in days
        if (d := _as_day(v)) is None or (d.year, d.month) >= current or newest.get((d.year, d.month)) == v
    }
    wanted = set(days) - keep
    # PyIceberg drops a file unread only when its bounds prove every row
    # matches, which for IN means a file of one day.
    blocked: set[int] = set()
    for lo, hi in ranges:
        if lo != hi:
            blocked |= {v for v in wanted if lo <= v <= hi}
    drop = wanted - blocked
    return MonthEndPlan(keep=sorted(keep), drop=sorted(drop), blocked=sorted(blocked))


def configured_tables() -> list[tuple[str, str]]:
    """``[(sink table, day column)]`` from ``LAKE_MONTH_END_RETENTION``."""
    out = []
    for item in (settings.LAKE_MONTH_END_RETENTION or "").split(","):
        table, _, column = item.strip().partition(":")
        if table and column:
            out.append((table.strip(), column.strip()))
    return out


def prune_table(
    ident: str, column: str, today: date, *, apply: bool,
    info: Callable[[str], None] = print,
) -> dict[str, Any]:
    """Plan (and with ``apply``, commit) the month-end trim of one table."""
    from pyiceberg.conversions import from_bytes
    from pyiceberg.expressions import In

    from app.integrations.iceberg_client import get_iceberg_catalog

    table = get_iceberg_catalog().load_table(ident)
    field_ = table.schema().find_field(column)
    ranges, unbounded = [], 0
    for task in table.scan().plan_files():
        lower = (task.file.lower_bounds or {}).get(field_.field_id)
        upper = (task.file.upper_bounds or {}).get(field_.field_id)
        if lower is None or upper is None:
            unbounded += 1
            continue
        ranges.append((
            int(from_bytes(field_.field_type, lower)), int(from_bytes(field_.field_type, upper)),
        ))
    result: dict[str, Any] = {"table": ident, "files": len(ranges) + unbounded}
    if unbounded:
        # Without bounds PyIceberg must read a file to know what it holds.
        result["skipped"] = f"{unbounded} file không có cận {column}; không xoá để tránh đọc lại cả bảng"
        info(f"{ident}: {result['skipped']}")
        return result
    plan = plan_month_end(ranges, today)
    result.update(keep=plan.keep, drop=plan.drop, blocked=plan.blocked)
    info(f"{ident}: giữ {len(plan.keep)} ngày, xoá {len(plan.drop)} ngày {plan.drop[:40]}"
         + (f", để lại (nằm trong file nhiều ngày) {plan.blocked}" if plan.blocked else ""))
    if not apply or not plan.drop:
        return result
    before = table.current_snapshot()
    table.delete(delete_filter=In(column, list(plan.drop)))
    after = table.refresh().current_snapshot()
    if after is None or (before is not None and after.snapshot_id == before.snapshot_id):
        result["committed"] = False
        return result
    summary = after.summary
    result.update(
        committed=True,
        snapshot_id=after.snapshot_id,
        deleted_files=int(summary.get("deleted-data-files", 0) or 0),
        deleted_rows=int(summary.get("deleted-records", 0) or 0),
        added_files=int(summary.get("added-data-files", 0) or 0),
        total_rows=int(summary.get("total-records", 0) or 0),
    )
    info(f"{ident}: đã xoá {result['deleted_files']} file / {result['deleted_rows']:,} dòng; "
         f"còn {result['total_rows']:,} dòng")
    return result
