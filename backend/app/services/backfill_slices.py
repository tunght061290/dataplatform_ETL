"""Which watermark slices a sliced incremental table should hold.

A table whose `watermark_initial` is a Jinja expression loads one slice per run
(T-2 day, last month, a two-day window), resolved from the date the run is
prepared on. A slice a run did not load — the source flag never came, the run
failed, the scheduler was down — is never picked up by a later run, which loads
its own date's slice. These helpers list the values a schedule should have
produced, and the values a reload of a range consists of, so a gap can be named
and reloaded slice by slice. Pure functions: no database, no target.
"""
from __future__ import annotations

from datetime import date, datetime, time, timedelta
from functools import lru_cache
from typing import Optional
from zoneinfo import ZoneInfo

from croniter import croniter

from app.core.config import settings
from app.services.watermark_template import (
    is_dynamic_watermark,
    parse_watermark_window,
    render_watermark,
)

# A DATE or TIMESTAMP column is cut into whole days, named YYYY-MM-DD; the
# run reads each from 00:00 to before 00:00 of the next (`day_after`).
GRAIN = {"yyyymmdd": "day", "iso_date": "day", "iso_datetime": "day", "yyyymm": "month"}
_FORMAT = {"yyyymmdd": "%Y%m%d", "iso_date": "%Y-%m-%d", "iso_datetime": "%Y-%m-%d", "yyyymm": "%Y%m"}
_DATE_KINDS = ("iso_date", "iso_datetime")
# One campaign never exceeds this many parts (one run each).
MAX_PARTS = 200
# A slice wider than this many values is not a slice but a misconfiguration.
_MAX_SLICE_VALUES = 400
# A cron fires at most this often over the longest window a report covers.
_MAX_FIRES = 20000


def as_date(value: str, kind: str) -> date:
    text = str(value).strip()
    return datetime.strptime(text[:10] if kind in _DATE_KINDS else text, _FORMAT[kind]).date()


def as_value(day: date, kind: str) -> str:
    return day.strftime(_FORMAT[kind])


def _next(day: date, grain: str) -> date:
    if grain == "day":
        return day + timedelta(days=1)
    return (day.replace(day=1) + timedelta(days=32)).replace(day=1)


def enumerate_values(lo: str, hi: str, kind: str, limit: int = _MAX_SLICE_VALUES) -> list[str]:
    """Every value of the column's grain in [lo, hi], in order."""
    grain = GRAIN[kind]
    current, end = as_date(lo, kind), as_date(hi, kind)
    out: list[str] = []
    while current <= end:
        if len(out) >= limit:
            raise ValueError(f"Dải {lo}..{hi} vượt {limit} giá trị.")
        out.append(as_value(current, kind))
        current = _next(current, grain)
    return out


@lru_cache(maxsize=16384)
def slice_window(expression: str, run_date: date) -> tuple[str, str]:
    """The [lo, hi] a run prepared on `run_date` loads."""
    window = parse_watermark_window(expression, run_date=run_date)
    if window is not None:
        return window
    value = render_watermark(expression, run_date=run_date)
    return value, value


def slice_values(expression: str, kind: str, run_date: date) -> list[str]:
    lo, hi = slice_window(expression, run_date)
    return enumerate_values(lo, hi, kind)


def unsupported_reason(pipe, table) -> Optional[str]:
    """None when the slices of this table can be told; else why not."""
    mode = getattr(table, "sync_mode", None) or pipe.sync_mode
    if mode != "incremental" or not table.watermark_column:
        return "not_incremental"
    if not is_dynamic_watermark(getattr(table, "watermark_initial", None) or ""):
        return "cursor"
    if getattr(table, "watermark_value_kind", None) not in GRAIN:
        return "value_kind"
    return None


def _tz() -> ZoneInfo:
    return ZoneInfo(settings.APP_TIMEZONE)


def schedule_cron(pipe) -> Optional[str]:
    expression = pipe.cron_expression if pipe.schedule_type == "cron" else None
    return expression if expression and croniter.is_valid(expression) else None


def fires(pipe, start: datetime, end: datetime) -> list[datetime]:
    """Scheduled fire times in (start, end]; one a day at 00:00 without a cron.

    A pipeline without a cron is run by hand or after another one, so "every
    day" is the only expectation that can be stated for it.
    """
    tz = _tz()
    start, end = start.astimezone(tz), end.astimezone(tz)
    cron = schedule_cron(pipe)
    out: list[datetime] = []
    if cron:
        iterator = croniter(cron, start)
        while len(out) < _MAX_FIRES:
            fire = iterator.get_next(datetime)
            if fire > end:
                break
            out.append(fire)
        return out
    day = start.date() + timedelta(days=1)
    while len(out) < _MAX_FIRES:
        fire = datetime.combine(day, time.min, tz)
        if fire > end:
            break
        if fire > start:
            out.append(fire)
        day += timedelta(days=1)
    return out


def expected_values(pipe, table, since: date, until: date, now: datetime) -> dict[str, datetime]:
    """Value → the last past fire whose slice holds it, for fires on [since, until]."""
    tz = _tz()
    start = datetime.combine(since, time.min, tz) - timedelta(microseconds=1)
    end = min(datetime.combine(until, time.max, tz), now.astimezone(tz))
    out: dict[str, datetime] = {}
    for fire in fires(pipe, start, end):
        for value in slice_values(table.watermark_initial, table.watermark_value_kind, fire.date()):
            out[value] = fire
    return out


def upcoming_values(pipe, table, now: datetime, days: int = 40) -> dict[str, datetime]:
    """Value → the next fire that will load it, within `days`."""
    out: dict[str, datetime] = {}
    for fire in fires(pipe, now, now + timedelta(days=days)):
        for value in slice_values(table.watermark_initial, table.watermark_value_kind, fire.date()):
            out.setdefault(value, fire)
    return out


def values_in_range(table, lo: str, hi: str) -> list[str]:
    """The slices a reload of [lo, hi] consists of, one part each.

    A point slice (T-2 day, first day of last month) yields only the values the
    expression can produce: a monthly period stored as YYYYMMDD gives one part
    per month, not thirty. A window slice yields every value of the grain.
    """
    kind = table.watermark_value_kind
    try:
        first, last = as_date(lo, kind), as_date(hi, kind)
    except ValueError:
        raise ValueError(f"mốc từ/đến phải đúng định dạng {kind}.") from None
    if first > last:
        raise ValueError("mốc từ phải nhỏ hơn hoặc bằng mốc đến.")
    if (last - first).days > 3 * 366:
        raise ValueError("dải nạp lại tối đa 3 năm.")
    found: set[str] = set()
    # Offsets in use reach back months (`months=-2`); scan run dates around
    # the range so every slice that falls inside it is produced.
    run_date, stop = first - timedelta(days=120), last + timedelta(days=120)
    while run_date <= stop:
        for value in slice_values(table.watermark_initial, kind, run_date):
            if first <= as_date(value, kind) <= last:
                found.add(value)
        run_date += timedelta(days=1)
    return sorted(found, key=lambda v: as_date(v, kind))


def listed_parts(values, kind: Optional[str]) -> list[tuple[str, str]]:
    """Slices named one by one (the gaps report): one part each, in order."""
    if kind not in GRAIN:
        raise ValueError("hãy xác nhận định dạng watermark trước khi nạp lại theo lát.")
    picked: set[str] = set()
    for raw in values:
        value = str(raw).strip()
        try:
            valid = as_value(as_date(value, kind), kind) == value
        except ValueError:
            valid = False
        if not valid:
            raise ValueError(f"lát '{value}' không đúng định dạng {kind}.")
        picked.add(value)
    return [(v, v) for v in sorted(picked, key=lambda v: as_date(v, kind))]


def slice_parts(table, lo: str, hi: str) -> list[tuple[str, str]]:
    """A range split the way the schedule cuts it: one part per slice."""
    if not is_dynamic_watermark(table.watermark_initial or "") or (
        table.watermark_value_kind not in GRAIN
    ):
        raise ValueError("bảng không nạp theo lát; hãy chọn cách chia khác.")
    values = values_in_range(table, lo, hi)
    if not values:
        raise ValueError(f"không có lát nào trong dải {lo}..{hi}.")
    return [(v, v) for v in values]
