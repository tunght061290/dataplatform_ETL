"""Which periods a run loads, and what a publish teaches about each period.

A period is a year, a month or a day, named by its canonical key (``2026``,
``202610``, ``20261003``). State (``pipeline_tables.source_set_state``)::

    {"periods": {"202610": {"status": "provisional", "loads": 1,
                            "last_loaded_on": "20261102", "rows": 14604468,
                            "last_loaded_at": "...", "run_id": "..."}},
     "snapshot": {"last_loaded_on": "20261102", "rows": ..., ...}}

A period is loaded the first time as ``provisional``. In every later *cycle*
— calendar month for yearly and monthly sets, calendar day for daily ones —
it is loaded again and compared, row for row, with what is served: a
different result is published (``refreshed``), an identical one is not
written and makes the period ``final`` — loads in two cycles came out the
same, so it is not read again (a rerun within the same cycle never
finalises). A period that was never loaded (a missed run, one before the
first) is owed until it is.

(States written before 2026-12-03 hold ``last_load_month``; it is read as
the cycle of a monthly set.)
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any, Optional

from app.services.source_set.config import SourceSetConfig

# A period still changing after this many loads is reported every run.
CHANGING_ALERT_LOADS = 6
# A gap longer than this is not walked period by period.
_MAX_SPAN = 4000


def _as_date(key: str) -> date:
    padded = {4: key + "0101", 6: key + "01", 8: key}[len(key)]
    return datetime.strptime(padded, "%Y%m%d").date()


def _key(day: date, unit: str) -> str:
    return {"year": f"{day.year:04d}", "month": f"{day.year:04d}{day.month:02d}",
            "day": day.strftime("%Y%m%d")}[unit]


def period_add(key: str, n: int, unit: str) -> str:
    if unit == "day":
        return _key(_as_date(key) + timedelta(days=n), "day")
    if unit == "year":
        return f"{int(key[:4]) + n:04d}"
    year, month = int(key[:4]), int(key[4:6])
    index = year * 12 + (month - 1) + n
    return f"{index // 12:04d}{index % 12 + 1:02d}"


def month_add(yyyymm: str, months: int) -> str:
    return period_add(yyyymm, months, "month")


def periods_between(first: str, last: str, unit: str) -> list[str]:
    out: list[str] = []
    cur = first
    while cur <= last and len(out) < _MAX_SPAN:
        out.append(cur)
        cur = period_add(cur, 1, unit)
    return out


def current_period(cfg: SourceSetConfig, today: date) -> str:
    unit = cfg.unit or "month"
    return period_add(_key(today, unit), cfg.period_offset, unit)


def cycle_unit(cfg: SourceSetConfig) -> str:
    """The calendar unit in which a period is reloaded once: a day for a
    daily set, a month otherwise."""
    return "day" if cfg.unit == "day" else "month"


def _cycle(day_key: str, unit: str) -> str:
    return day_key[:8] if unit == "day" else day_key[:6]


def _entry_cycle(entry: dict[str, Any], unit: str) -> str:
    """The cycle an entry was last loaded in ("" when never)."""
    on = str(entry.get("last_loaded_on") or "")
    if on:
        return _cycle(on, unit)
    legacy = str(entry.get("last_load_month") or "")
    # A month-only stamp cannot place a daily load: treat it as long ago.
    return legacy if unit == "month" else ""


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
    """The periods this run loads: the current period first, then the
    oldest owed ones, then those due for a compare.

    ``forced`` (a person pressed Run) always includes the current period.
    """
    if cfg.kind != "periodic" or not cfg.unit:
        return []
    unit, cycle = cfg.unit, cycle_unit(cfg)
    this_cycle = _cycle(today.strftime("%Y%m%d"), cycle)
    cur = current_period(cfg, today)
    if cfg.first_period and cfg.first_period > cur and not forced:
        return []  # the set starts with a later period
    known = {p: e for p, e in _periods(state).items() if len(p) == len(cur)}
    # Every period since the first the set manages (or first loaded) is
    # owed: a gap left by a missed run is loaded, not skipped.
    start = min([cfg.first_period or cur, cur] + [p for p in known if p <= cur])
    fresh: list[DuePeriod] = []
    missing: list[DuePeriod] = []
    refresh: list[DuePeriod] = []
    # Periods from the first one the set manages, plus every period it has
    # loaded before (those keep being compared until they are final).
    candidates = set(periods_between(start, cur, unit)) | {p for p in known if p <= cur}
    for period in sorted(candidates):
        entry = known.get(period)
        if entry is None:
            (fresh if period == cur else missing).append(DuePeriod(period, "new" if period == cur else "missing"))
            continue
        if entry.get("status") == "final":
            continue
        if _entry_cycle(entry, cycle) < this_cycle:
            refresh.append(DuePeriod(period, "refresh", int(entry.get("loads") or 0), compare=True))
    due = fresh + missing + refresh
    if forced and not any(d.period == cur for d in due):
        entry = known.get(cur)
        due.insert(0, DuePeriod(cur, "forced", int((entry or {}).get("loads") or 0), compare=entry is not None))
    return due[: cfg.max_periods_per_run]


def snapshot_due(
    state: Optional[dict], today: date, *, forced: bool = False, every: str = "month",
) -> bool:
    """Whether a snapshot is taken now: on every run, or once a calendar
    day / month (and whenever a person asks)."""
    if forced or every == "run":
        return True
    snap = (state or {}).get("snapshot") or {}
    unit = "day" if every == "day" else "month"
    return _entry_cycle(snap, unit) < _cycle(today.strftime("%Y%m%d"), unit)


def record_publish(
    state: Optional[dict],
    outcomes: dict[str, dict[str, Any]],
    *,
    today: date,
    run_id: str,
    snapshot_rows: Optional[int] = None,
    cycle: str = "month",
) -> dict[str, Any]:
    """The state after a publish. ``outcomes``: ``{period: {"changed": bool,
    "rows": n}}``; a snapshot passes ``snapshot_rows`` instead. ``cycle`` is
    the set's `cycle_unit`."""
    out: dict[str, Any] = dict(state or {})
    now = datetime.now(timezone.utc).isoformat()
    on = today.strftime("%Y%m%d")
    if snapshot_rows is not None:
        out["snapshot"] = {
            "last_loaded_on": on, "rows": int(snapshot_rows),
            "last_loaded_at": now, "run_id": run_id,
        }
        return out
    periods = dict(_periods(out))
    for period, outcome in outcomes.items():
        entry = dict(periods.get(period) or {})
        loads = int(entry.get("loads") or 0) + 1
        unchanged = not outcome.get("changed", True)
        # Only a load in a later cycle can confirm a period: a second manual
        # run the same day finds the same rows, and finalising on it would
        # skip the corrections the source makes during the next cycle.
        same_cycle = _entry_cycle(entry, cycle) == _cycle(on, cycle)
        if unchanged and loads > 1 and not same_cycle:
            status = "final"
        elif loads == 1:
            status = "provisional"
        elif unchanged and same_cycle:
            status = str(entry.get("status") or "provisional")
        else:
            status = "refreshed"
        entry.pop("last_load_month", None)
        entry.update({
            "status": status, "loads": loads, "last_loaded_on": on,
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
