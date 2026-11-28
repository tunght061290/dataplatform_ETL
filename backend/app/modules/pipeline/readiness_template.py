"""Variables in readiness check SQL.

A check asking "has the source finished day X?" must ask about the day the run
loads, not about the clock: written as `TRUNC(SYSDATE) - 2` it made a history
backfill of 29/07 wait for today's flag, and it kept asking for T-2 even if the
table's slice moved to T-1 (BI flags, 29/09/2026). So check SQL may name days
relative to the run, in the words operators use (31/10/2026):

    {{ T-1 }}             20261030   run date minus n days, YYYYMMDD
    {{ M-1 }}             202609     run month minus n months, YYYYMM
    {{ last_day(M-1) }}   20260930   last day of that month (Oracle LAST_DAY)
    {{ slice_from }} / {{ slice_to }}   bounds of the slice this run loads

`run_date` is the date the run resolved its watermarks with (Vietnam time).
The Jinja helpers of a dynamic `watermark_initial` (`run_date_offset(..)`,
`to_yyyymmdd(..)`, ...) still work. Numbers render unquoted (DAY_KEY
20260927), other values quoted. SQL without `{{` or `{%` is used exactly as
written.
"""
from __future__ import annotations

import re
from datetime import date, datetime, timedelta
from typing import Any, Optional

from croniter import croniter
from dateutil.relativedelta import relativedelta

from app.services.watermark_template import (
    app_today,
    is_dynamic_watermark,
    parse_watermark_window,
    render_watermark,
)
from app.templating.sql_render import RenderContext, SqlRenderError, _to_date, render_sql

SLICE_VARS = ("slice_from", "slice_to")
_SLICE_USE_RE = re.compile(r"\bslice_(from|to)\b")
_PLAIN_NUMBER_RE = re.compile(r"^(0|[1-9]\d{0,17})$")
_UNDEFINED_RE = re.compile(r"'(\w+)' is undefined")
_DAY_NAMES_HINT = (
    "Ngày viết được: {{ T-1 }} (hôm qua, YYYYMMDD), {{ M-1 }} (tháng trước, "
    "YYYYMM), {{ last_day(M-1) }} (cuối tháng trước), {{ slice_to }}."
)


class _PeriodKey(int):
    """A day or month as the number BI logs store; `- n` / `+ n` step periods."""

    def __new__(cls, start: date):
        key = super().__new__(cls, int(start.strftime(cls._format)))
        key.start = start
        return key

    def __add__(self, other):
        if type(other) is not int:
            return NotImplemented
        return type(self)(self._shift(other))

    __radd__ = __add__

    def __sub__(self, other):
        if type(other) is not int:
            return NotImplemented
        return type(self)(self._shift(-other))


class DayKey(_PeriodKey):
    """`{{ T-1 }}` → 20261030."""

    _format = "%Y%m%d"

    def _shift(self, n: int) -> date:
        return self.start + timedelta(days=n)


class MonthKey(_PeriodKey):
    """`{{ M-1 }}` → 202609."""

    _format = "%Y%m"

    def __new__(cls, start: date):
        return super().__new__(cls, start.replace(day=1))

    def _shift(self, n: int) -> date:
        return self.start + relativedelta(months=n)


def last_day(value: Any) -> DayKey:
    """Last day of the month of a day or month: `last_day(M-1)`, `last_day(slice_to)`."""
    start = value.start if isinstance(value, _PeriodKey) else _to_date(
        value if isinstance(value, date) else str(value)
    )
    return DayKey(start.replace(day=1) + relativedelta(months=1, days=-1))


def day_names(run_date: Optional[date] = None) -> dict[str, Any]:
    """`T`, `M` and `last_day` for one run date."""
    day = run_date or app_today()
    return {"T": DayKey(day), "M": MonthKey(day), "last_day": last_day}


def is_templated(sql: str) -> bool:
    """Whether the SQL uses Jinja variables at all."""
    return "{{" in (sql or "") or "{%" in (sql or "")


def _typed(value: str) -> Any:
    return int(value) if _PLAIN_NUMBER_RE.match(value) else value


def render_check_sql(
    sql: str,
    *,
    run_date: Optional[date] = None,
    window: Optional[tuple[str, str]] = None,
) -> str:
    """Resolve the variables of one check for one run.

    Raises ValueError (Vietnamese message) when the template is invalid or
    uses `slice_*` while the bound table has no bounded slice in this run.
    """
    if not is_templated(sql):
        return sql
    if window is None and _SLICE_USE_RE.search(sql):
        raise ValueError(
            "SQL dùng slice_from/slice_to nhưng bảng gắn với check không có dải "
            "cố định trong lần chạy này (chưa gắn bảng, full load hoặc watermark "
            "cộng dồn). Dùng {{ T-1 }} thay thế."
        )
    params = dict(zip(SLICE_VARS, (_typed(v) for v in window))) if window else {}
    prefix = "".join(f"{{% set {k} = params.{k} %}}" for k in params)
    try:
        rendered = render_sql(
            prefix + sql,
            RenderContext(db_vars={}, params=params, run_date=run_date, names=day_names(run_date)),
        )
    except (SqlRenderError, TypeError, ArithmeticError) as exc:
        raise ValueError(f"Biến trong SQL không hợp lệ: {_reason(exc)}. {_DAY_NAMES_HINT}") from exc
    return rendered.strip()


def _reason(exc: Exception) -> str:
    # The renderer may wrap the arithmetic error of `T - x` in its own message.
    if isinstance(exc.__cause__, (TypeError, ArithmeticError)):
        exc = exc.__cause__
    if isinstance(exc, TypeError):
        return "chỉ cộng/trừ được một số nguyên (vd T-1, M-2)"
    if isinstance(exc, ArithmeticError):
        return "ngày vượt quá giới hạn"
    unknown = _UNDEFINED_RE.search(str(exc))
    return f"không có tên '{unknown.group(1)}'" if unknown else str(exc).rstrip(".")


def window_of_run(ingest_window: Optional[dict]) -> Optional[tuple[str, str]]:
    """The bounded slice a run recorded for a table (`ingest_windows` entry)."""
    if not ingest_window or ingest_window.get("mode") != "incremental":
        return None
    lo, hi = ingest_window.get("lo"), ingest_window.get("hi")
    if lo is None or hi is None:
        return None
    return str(lo), str(hi)


def window_of_table(
    table: Any, *, run_date: Optional[date] = None
) -> Optional[tuple[str, str]]:
    """The slice a scheduled run of `table` would load on `run_date`.

    Only tables with a dynamic `watermark_initial` have one before the run;
    a cumulative watermark depends on what the last run committed.
    """
    expression = getattr(table, "watermark_initial", None)
    if getattr(table, "sync_mode", None) != "incremental" or not is_dynamic_watermark(expression):
        return None
    window = parse_watermark_window(expression, run_date=run_date)
    if window is not None:
        return window
    point = render_watermark(expression, run_date=run_date)
    return point, point


def shared_period(table: Any, cron_expr: str, occurrence: datetime) -> tuple[bool, bool]:
    """Whether the schedule loads this table's slice before and after `occurrence` too.

    BI_MONTHLY_INCREMENTAL runs every evening from the 9th to the 15th and
    each evening loads last month (06/11/2026). A source not ready on the 10th
    has not missed anything: the 11th loads the same month. Only the last
    evening of the month's run is its last chance. A daily table loads a new
    day at every occurrence and so shares nothing; neither does a table
    without a slice known before its run. Anything that cannot be worked out
    counts as not shared, which keeps the behaviour from before.
    """
    try:
        own = window_of_table(table, run_date=occurrence.date())
        if own is None:
            return False, False
        earlier = croniter(cron_expr, occurrence).get_prev(datetime)
        later = croniter(cron_expr, occurrence).get_next(datetime)
        return (
            window_of_table(table, run_date=earlier.date()) == own,
            window_of_table(table, run_date=later.date()) == own,
        )
    except Exception:  # noqa: BLE001 — an unreadable schedule or slice shares nothing
        return False, False


def _slice_of(table: Any) -> Optional[tuple[str, str]]:
    try:
        return window_of_table(table) if table is not None else None
    except (ValueError, SqlRenderError):
        return None


def ensure_slice_available(sql: str, table: Any) -> None:
    """Refuse `slice_*` in a check whose table has no slice before its run."""
    if is_templated(sql) and _SLICE_USE_RE.search(sql) and _slice_of(table) is None:
        raise ValueError(
            "slice_from/slice_to cần check gắn với một bảng nạp bù có 'Mốc bắt "
            "đầu' theo ngày của lần chạy (T − n). Bảng khác dùng {{ T-1 }}."
        )


def preview_check_sql(sql: str, table: Any) -> str:
    """The SQL a run started now would send: today's run_date, today's slice."""
    ensure_slice_available(sql, table)
    return render_check_sql(sql, window=_slice_of(table))


def sample_window(run_date: Optional[date] = None) -> tuple[str, str]:
    """A stand-in slice (yesterday, YYYYMMDD) for validating a template."""
    day = (run_date or app_today()) - timedelta(days=1)
    return day.strftime("%Y%m%d"), day.strftime("%Y%m%d")


async def render_for_run(session, run_id, checks) -> tuple[list, dict]:
    """The checks that apply to one run, and the SQL of the templated ones.

    A check bound to a table applies only when the run loads that table (a
    per-table backfill of CUST_DNA_MTD does not wait for SUB_LAC's flag).
    Templated SQL uses the date and per-table slices the run recorded when it
    was prepared (`run_date`, `ingest_windows`), so a backfill of 29/07 asks
    for 29/07's flag and a run started after midnight still asks for its own
    day. The SQL maps to its ValueError when it cannot be resolved.
    """
    from sqlalchemy import select

    from app.models.pipeline_run import PipelineRun
    from app.models.pipeline_table import PipelineTable

    run = await session.get(PipelineRun, run_id)
    meta = (run.run_metadata or {}) if run is not None else {}
    run_date = date.fromisoformat(meta["run_date"]) if meta.get("run_date") else None
    windows = meta.get("ingest_windows")
    table_ids = {c.pipeline_table_id for c in checks if c.pipeline_table_id}
    sinks = dict(
        (await session.execute(
            select(PipelineTable.id, PipelineTable.sink_table).where(PipelineTable.id.in_(table_ids))
        )).all()
    ) if table_ids else {}
    applicable = [
        c for c in checks
        if windows is None or c.pipeline_table_id is None
        or sinks.get(c.pipeline_table_id) in windows
    ]
    rendered: dict = {}
    for check in applicable:
        if not is_templated(check.check_sql):
            continue
        window = window_of_run((windows or {}).get(sinks.get(check.pipeline_table_id)))
        try:
            rendered[check.id] = render_check_sql(check.check_sql, run_date=run_date, window=window)
        except ValueError as exc:
            rendered[check.id] = exc
    return applicable, rendered
