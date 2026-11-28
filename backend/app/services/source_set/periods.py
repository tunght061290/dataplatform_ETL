"""Which months a run loads, and what a publish teaches about each month.

State (``pipeline_tables.source_set_state``)::

    {"periods": {"202610": {"status": "provisional", "loads": 1,
                            "last_load_month": "202611", "rows": 14604468,
                            "last_loaded_at": "...", "run_id": "..."}},
     "snapshot": {"last_load_month": "202611", "rows": ..., ...}}

A month is loaded the first time as ``provisional``. Every later calendar
month it is loaded again and compared, row for row, with what is served: a
different result is published (``refreshed``), an identical one is not
written and makes the month ``final`` — loads in two consecutive calendar
months came out the same, so it is not read again (a rerun within the same
month never finalises). A month that was never loaded (a missed run, a
month before the first one) is owed until it is.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any, Optional

from app.services.source_set.config import SourceSetConfig, current_month

# A month still changing after this many loads is reported every run.
CHANGING_ALERT_LOADS = 6


def month_add(yyyymm: str, months: int) -> str:
    year, month = int(yyyymm[:4]), int(yyyymm[4:])
    index = year * 12 + (month - 1) + months
    return f"{index // 12:04d}{index % 12 + 1:02d}"


def months_between(first: str, last: str) -> list[str]:
    out: list[str] = []
    cur = first
    while cur <= last and len(out) < 600:
        out.append(cur)
        cur = month_add(cur, 1)
    return out


def current_period(cfg: SourceSetConfig, today: date) -> str:
    return month_add(current_month(today), cfg.period_offset_months)


@dataclass(frozen=True)
class DuePeriod:
    period: str
    reason: str  # new | missing | refresh | forced
    loads: int = 0
    compare: bool = False  # published before: compare before writing


def _periods(state: Optional[dict]) -> dict[str, dict[str, Any]]:
    periods = (state or {}).get("periods")
    return periods if isinstance(periods, dict) else {}


def due_periods(
    cfg: SourceSetConfig, state: Optional[dict], today: date, *, forced: bool = False,
) -> list[DuePeriod]:
    """The months this run loads, current month first, oldest owed next.

    ``forced`` (a person pressed Run) always includes the current month.
    """
    if cfg.kind != "periodic":
        return []
    this_month = current_month(today)
    cur = current_period(cfg, today)
    if cfg.first_period and cfg.first_period > cur and not forced:
        return []  # the set starts with a later month
    known = _periods(state)
    # Every month since the first the set manages (or first loaded) is owed:
    # a gap left by a missed run is loaded, not skipped.
    start = min([cfg.first_period or cur, cur] + [p for p in known if p <= cur])
    fresh: list[DuePeriod] = []
    missing: list[DuePeriod] = []
    refresh: list[DuePeriod] = []
    # Months from the first one the set manages, plus every month it has
    # loaded before (those keep being compared until they are final).
    candidates = set(months_between(start, cur)) | {p for p in known if p <= cur}
    for period in sorted(candidates):
        entry = known.get(period)
        if entry is None:
            (fresh if period == cur else missing).append(DuePeriod(period, "new" if period == cur else "missing"))
            continue
        if entry.get("status") == "final":
            continue
        if str(entry.get("last_load_month") or "") < this_month:
            refresh.append(DuePeriod(period, "refresh", int(entry.get("loads") or 0), compare=True))
    due = fresh + missing + refresh
    if forced and not any(d.period == cur for d in due):
        entry = known.get(cur)
        due.insert(0, DuePeriod(cur, "forced", int((entry or {}).get("loads") or 0), compare=entry is not None))
    return due[: cfg.max_periods_per_run]


def snapshot_due(state: Optional[dict], today: date, *, forced: bool = False) -> bool:
    """A snapshot is taken once a calendar month (and whenever a person asks)."""
    if forced:
        return True
    last = str(((state or {}).get("snapshot") or {}).get("last_load_month") or "")
    return last < current_month(today)


def record_publish(
    state: Optional[dict],
    outcomes: dict[str, dict[str, Any]],
    *,
    today: date,
    run_id: str,
    snapshot_rows: Optional[int] = None,
) -> dict[str, Any]:
    """The state after a publish. ``outcomes``: ``{period: {"changed": bool,
    "rows": n}}``; a snapshot passes ``snapshot_rows`` instead."""
    out: dict[str, Any] = dict(state or {})
    now = datetime.now(timezone.utc).isoformat()
    month = current_month(today)
    if snapshot_rows is not None:
        out["snapshot"] = {
            "last_load_month": month, "rows": int(snapshot_rows),
            "last_loaded_at": now, "run_id": run_id,
        }
        return out
    periods = dict(_periods(out))
    for period, outcome in outcomes.items():
        entry = dict(periods.get(period) or {})
        loads = int(entry.get("loads") or 0) + 1
        unchanged = not outcome.get("changed", True)
        # Only a load in a later calendar month can confirm a month: a second
        # manual run the same day finds the same rows, and finalising on it
        # would skip the corrections the source makes during the next month.
        same_month = str(entry.get("last_load_month") or "") == month
        if unchanged and loads > 1 and not same_month:
            status = "final"
        elif loads == 1:
            status = "provisional"
        elif unchanged and same_month:
            status = str(entry.get("status") or "provisional")
        else:
            status = "refreshed"
        entry.update({
            "status": status, "loads": loads, "last_load_month": month,
            "rows": int(outcome.get("rows") or 0), "last_loaded_at": now, "run_id": run_id,
        })
        if outcome.get("changed", True):
            entry["last_changed_at"] = now
        periods[period] = entry
    out["periods"] = periods
    return out


def still_changing(state: Optional[dict]) -> list[str]:
    return sorted(
        p for p, e in _periods(state).items()
        if e.get("status") != "final" and int(e.get("loads") or 0) >= CHANGING_ALERT_LOADS
    )
