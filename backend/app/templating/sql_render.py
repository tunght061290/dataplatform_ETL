"""SQL render: Jinja2 sandbox + built-in macros + `@@VAR@@` legacy compat.

[Mig 094 / 2026-06-22]

Mục đích: user gõ SQL với placeholder để chạy động daily (P_DAY_KEY, REGION,
KY_CUOC…) — render thành SQL thật trước khi đẩy vào executor. Thay
DYNAMIC_SYSTEMVAR cũ (formula SQL TO_CHAR(ADD_MONTHS(...))) bằng Jinja2 — cú
pháp industry-standard (dbt / Airflow / Dataform).

Context lúc render:
  - `var('NAME')`          → lookup `transform_variables` table (value_type='expression'
                              được render đệ quy với cùng context — depth cap=10)
  - `params.NAME`          → per-run override (FE truyền vào body Run /
                              schedule default_params); ưu tiên hơn var()
  - `run_date`             → ngày chạy (date). Mặc định hôm nay (APP_TIMEZONE),
                              user override khi Run thử backfill.
  - `run_yyyymm`           → '202506'
  - `run_yyyymmdd`         → '20250622'
  - `run_date_offset(d?, months=, days=, years=)` → relativedelta calendar offset.
                              d=None ⇒ run_date; SQL ADD_MONTHS has its own adapter.
  - `to_yyyymm(d)`         → '202506'
  - `to_yyyymmdd(d)`       → '20250622'
  - `first_day_of_month(d?)`, `last_day_of_month(d?)`
  - `env(name, default?)`  → os.environ (chỉ vars whitelisted prefix DP_)

Backwards-compat: `@@FOO@@` được dịch thành `{{ var('FOO') }}` ở pre-process.

An toàn (sandbox):
  - `SandboxedEnvironment` chặn `__class__`, `__import__`, `__mro__`.
  - Value của var được SQL-quote tự động ở finalize: string→'..', list→
    `'a','b','c'` (IN), số/date → unquoted. Tránh SQL injection qua var value.
"""
from __future__ import annotations

import os
import re
import math
from decimal import Decimal, InvalidOperation
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any, Optional
from zoneinfo import ZoneInfo

import structlog
from dateutil.relativedelta import relativedelta
from jinja2 import StrictUndefined, Undefined, nodes
from jinja2.exceptions import (
    SecurityError,
    TemplateError,
    TemplateSyntaxError,
    UndefinedError,
)
from jinja2.sandbox import SandboxedEnvironment, ImmutableSandboxedEnvironment

from app.core.config import settings

logger = structlog.get_logger(__name__)


# Regex để bắt placeholder `@@NAME@@` legacy.
_LEGACY_VAR_RE = re.compile(r"@@([A-Z][A-Z0-9_]*)@@")

# Cap đệ quy var(expr) → var(expr) → ... để chống cycle.
_VAR_MAX_DEPTH = 10

# Env vars whitelist (env() chỉ trả var prefix DP_, không cho lộ secret khác).
_ENV_PREFIX = "DP_"


class SqlRenderError(ValueError):
    """User-facing error — chứa message tiếng Việt + chỗ sai cụ thể."""


_RELATION_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*$")


class TargetRelation:
    """`{{ this }}`: the model's own published table, rendered as an identifier."""

    def __init__(self, name: str):
        if not _RELATION_RE.fullmatch(name or ""):
            raise SqlRenderError(f"Tên bảng đích không hợp lệ cho {{{{ this }}}}: {name!r}.")
        self.name = name

    def __str__(self) -> str:
        return self.name


class _UnsavedTarget:
    """`{{ this }}` of a model that has no saved name yet."""

    def __str__(self) -> str:
        raise SqlRenderError("{{ this }} là bảng đích của model; lưu model (đặt tên) trước khi dùng.")


def uses_is_incremental(sql: str | None) -> bool:
    """Cheap test: only templates calling is_incremental() need the target state."""
    return bool(sql) and "is_incremental" in sql


@dataclass
class RenderContext:
    """Tham số đầu vào cho `render_sql()`.

    `db_vars` map name→(value_type, value). Caller load 1 lần từ transform_
    variables (TransformVariablesService) rồi truyền vào — render KHÔNG tự
    query DB (giữ pure function, dễ test).
    """
    db_vars: dict[str, tuple[str, str]]
    params: dict[str, Any] = None
    run_date: Optional[date] = None
    timezone: Optional[str] = None
    run_datetime: Optional[datetime] = None
    source_dialect: Optional[str] = None
    # `{{ this }}` — "<layer>.<model_name>" of the model being rendered.
    this_relation: Optional[str] = None
    # `is_incremental()` — incremental model whose target already exists.
    # Frozen in the plan; the worker re-checks it before writing.
    incremental: bool = False
    # Extra names of the outer template, e.g. T / M / last_day of readiness checks.
    names: Optional[dict[str, Any]] = None


# ─── Built-ins ────────────────────────────────────────────────────────────────


def _resolve_run_date(ctx: RenderContext) -> date:
    if ctx.run_date is not None:
        return ctx.run_date
    tz_name = ctx.timezone or settings.APP_TIMEZONE
    try:
        return datetime.now(ZoneInfo(tz_name)).date()
    except Exception as exc:
        raise SqlRenderError(f"Múi giờ chạy không hợp lệ: {tz_name}.") from exc


def _to_date(v: Any) -> date:
    """Coerce input → date. Accept date/datetime/'YYYY-MM-DD'/'YYYYMMDD'/'YYYYMM'."""
    if isinstance(v, datetime):
        return v.date()
    if isinstance(v, date):
        return v
    if isinstance(v, str):
        s = v.strip()
        # YYYY-MM-DD
        try:
            return datetime.strptime(s, "%Y-%m-%d").date()
        except ValueError:
            pass
        # YYYYMMDD
        if len(s) == 8 and s.isdigit():
            try:
                return datetime.strptime(s, "%Y%m%d").date()
            except ValueError:
                pass
        # YYYYMM
        if len(s) == 6 and s.isdigit():
            try:
                return datetime.strptime(s + "01", "%Y%m%d").date()
            except ValueError:
                pass
        # YYYY-MM
        try:
            return datetime.strptime(s + "-01", "%Y-%m-%d").date()
        except ValueError:
            pass
    raise SqlRenderError(
        f"Không chuyển được giá trị '{v!r}' sang ngày — chấp nhận "
        "YYYY-MM-DD / YYYYMMDD / YYYYMM hoặc date/datetime."
    )


_FORMAT_DATE_RE = re.compile(r"^[%YmdHMSwUjAaBbeICTRrFqQ_\-\:\.\/ ]+$")


def _resolve_datetime(ctx: RenderContext) -> datetime:
    """Logical scheduled instant, or midnight for explicit date-only backfills."""
    d = _resolve_run_date(ctx)
    tz_name = ctx.timezone or settings.APP_TIMEZONE
    try:
        tz = ZoneInfo(tz_name)
    except Exception as exc:
        raise SqlRenderError(f"Múi giờ chạy không hợp lệ: {tz_name}.") from exc
    if ctx.run_datetime is not None:
        if ctx.run_datetime.tzinfo is None or ctx.run_datetime.utcoffset() is None:
            raise SqlRenderError("run_datetime phải có múi giờ.")
        return ctx.run_datetime.astimezone(tz)
    return datetime(d.year, d.month, d.day, tzinfo=tz)


def _make_builtins(ctx: RenderContext, var_lookup) -> dict[str, Any]:
    run_date = _resolve_run_date(ctx)
    run_datetime = _resolve_datetime(ctx)

    # ── Format helpers ───────────────────────────────────────────────
    def to_yyyy(d: Any = None) -> str:
        return _to_date(d if d is not None else run_date).strftime("%Y")

    def to_yyyymm(d: Any = None) -> str:
        return _to_date(d if d is not None else run_date).strftime("%Y%m")

    def to_yyyymmdd(d: Any = None) -> str:
        return _to_date(d if d is not None else run_date).strftime("%Y%m%d")

    def to_yyyymmddhh(d: Any = None) -> str:
        # Hour-level partition: cần datetime; nếu input là date → 00.
        if d is None:
            return run_datetime.strftime("%Y%m%d%H")
        if isinstance(d, datetime):
            return d.strftime("%Y%m%d%H")
        return _to_date(d).strftime("%Y%m%d") + "00"

    def to_yyyyqq(d: Any = None) -> str:
        """'2026Q2' style — quý + năm. Q1=01..03, Q2=04..06, Q3=07..09, Q4=10..12."""
        dd = _to_date(d if d is not None else run_date)
        q = (dd.month - 1) // 3 + 1
        return f"{dd.year}Q{q}"

    def to_yyyyww(d: Any = None) -> str:
        """'202625' = ISO year 2026 + ISO week 25. Dùng cho weekly partition."""
        dd = _to_date(d if d is not None else run_date)
        iso_year, iso_week, _ = dd.isocalendar()
        return f"{iso_year}{iso_week:02d}"

    def format_date(d: Any, fmt: str) -> str:
        """Format date/datetime tự do — chỉ accept strftime codes whitelist
        (Y/m/d/H/M/S/w/U/j/A/a/B/b/e/I/C/T/R/r/F/q/Q + space, dấu phân cách).
        Block leak path/secret qua format string (vd `%c` có thể lộ locale)."""
        if not isinstance(fmt, str) or not _FORMAT_DATE_RE.match(fmt):
            raise SqlRenderError(
                f"format_date(fmt='{fmt}') chứa ký tự không cho phép. "
                "Dùng strftime code (%Y %m %d %H %M %S) + dấu phân cách - / : . _ space."
            )
        if isinstance(d, datetime):
            return d.strftime(fmt)
        return _to_date(d).strftime(fmt)

    # ── Date offset ──────────────────────────────────────────────────
    def run_date_offset(
        d: Any = None, *, days: int = 0, months: int = 0, years: int = 0,
    ) -> date:
        offsets = {"days": days, "months": months, "years": years}
        for name, value in offsets.items():
            if (isinstance(value, bool) or not isinstance(value, (int, float, Decimal))
                    or not math.isfinite(value) or value != int(value)):
                raise SqlRenderError(f"run_date_offset({name}) phải là số nguyên; dùng run_datetime_offset cho phần lẻ.")
        base = _to_date(d if d is not None else run_date)
        return base + relativedelta(**{name: int(value) for name, value in offsets.items()})

    def run_datetime_offset(
        d: Any = None, *,
        days: int = 0, months: int = 0, years: int = 0,
        hours: int = 0, minutes: int = 0, seconds: int = 0,
    ) -> datetime:
        """Datetime offset — hỗ trợ batch hourly/CDC."""
        if d is None:
            base = run_datetime
        elif isinstance(d, datetime):
            base = d
        else:
            base_d = _to_date(d)
            base = datetime(
                base_d.year, base_d.month, base_d.day,
                tzinfo=run_datetime.tzinfo,
            )
        return base + relativedelta(
            days=days, months=months, years=years,
            hours=hours, minutes=minutes, seconds=seconds,
        )

    # ── Period boundaries ────────────────────────────────────────────
    def first_day_of_month(d: Any = None) -> date:
        return _to_date(d if d is not None else run_date).replace(day=1)

    def last_day_of_month(d: Any = None) -> date:
        b = _to_date(d if d is not None else run_date).replace(day=1)
        return b + relativedelta(months=1, days=-1)

    def first_day_of_quarter(d: Any = None) -> date:
        dd = _to_date(d if d is not None else run_date)
        q_first_month = ((dd.month - 1) // 3) * 3 + 1
        return date(dd.year, q_first_month, 1)

    def last_day_of_quarter(d: Any = None) -> date:
        first = first_day_of_quarter(d)
        return first + relativedelta(months=3, days=-1)

    def first_day_of_year(d: Any = None) -> date:
        return _to_date(d if d is not None else run_date).replace(month=1, day=1)

    def last_day_of_year(d: Any = None) -> date:
        return _to_date(d if d is not None else run_date).replace(month=12, day=31)

    def first_day_of_week(d: Any = None) -> date:
        """ISO: thứ Hai là ngày đầu tuần."""
        dd = _to_date(d if d is not None else run_date)
        return dd - relativedelta(days=dd.weekday())

    def last_day_of_week(d: Any = None) -> date:
        """ISO: Chủ nhật."""
        return first_day_of_week(d) + relativedelta(days=6)

    # ── Weekday / business day ───────────────────────────────────────
    def weekday(d: Any = None) -> int:
        """0=Mon … 6=Sun (ISO)."""
        return _to_date(d if d is not None else run_date).weekday()

    def is_business_day(d: Any = None) -> bool:
        """T2-T6 = business day. KHÔNG xét lễ — caller tự override qua params
        nếu cần lịch nghỉ lễ Việt Nam."""
        return weekday(d) < 5

    # ── Range helpers (cho IN clause) ────────────────────────────────
    def _validate_range_n(n: Any) -> int:
        if not isinstance(n, int) or n < 1 or n > 366:
            raise SqlRenderError(
                f"Range size phải là số nguyên 1..366, nhận '{n}'."
            )
        return n

    def months_range(n: Any, d: Any = None) -> list[str]:
        """N tháng gần nhất tính từ d (mặc định run_date), inclusive d.
        Output: list yyyymm string, từ cũ → mới. VD n=3, d=2026-06 → ['202604','202605','202606']."""
        n_int = _validate_range_n(n)
        base = _to_date(d if d is not None else run_date).replace(day=1)
        out: list[str] = []
        for i in range(n_int - 1, -1, -1):
            m = base + relativedelta(months=-i)
            out.append(m.strftime("%Y%m"))
        return out

    def days_range(n: Any, d: Any = None) -> list[str]:
        """N ngày gần nhất tính từ d (mặc định run_date), inclusive d.
        Output: list yyyymmdd string, từ cũ → mới."""
        n_int = _validate_range_n(n)
        base = _to_date(d if d is not None else run_date)
        out: list[str] = []
        for i in range(n_int - 1, -1, -1):
            dd = base + relativedelta(days=-i)
            out.append(dd.strftime("%Y%m%d"))
        return out

    def date_diff(a: Any, b: Any, unit: str = "days") -> int:
        """b − a tính theo unit (days/months/years). Âm = b trước a."""
        da, db = _to_date(a), _to_date(b)
        if unit == "days":
            return (db - da).days
        if unit == "months":
            return (db.year - da.year) * 12 + (db.month - da.month)
        if unit == "years":
            return db.year - da.year
        raise SqlRenderError(
            f"date_diff unit='{unit}' không hợp lệ — chấp nhận 'days'/'months'/'years'."
        )

    # ── env ──────────────────────────────────────────────────────────
    def env(name: str, default: Any = None) -> Any:
        if not isinstance(name, str) or not name.startswith(_ENV_PREFIX):
            raise SqlRenderError(
                f"env('{name}') chỉ truy cập biến môi trường tiền tố "
                f"'{_ENV_PREFIX}' — kiểm tra tên."
            )
        return os.environ.get(name, default)

    return {
        "var": var_lookup,
        # Run-time constants
        "run_date": run_date,
        "run_datetime": run_datetime,
        "run_yyyy": run_date.strftime("%Y"),
        "run_yyyymm": run_date.strftime("%Y%m"),
        "run_yyyymmdd": run_date.strftime("%Y%m%d"),
        "run_yyyyqq": to_yyyyqq(run_date),
        "run_yyyyww": to_yyyyww(run_date),
        # Format
        "to_yyyy": to_yyyy,
        "to_yyyymm": to_yyyymm,
        "to_yyyymmdd": to_yyyymmdd,
        "to_yyyymmddhh": to_yyyymmddhh,
        "to_yyyyqq": to_yyyyqq,
        "to_yyyyww": to_yyyyww,
        "format_date": format_date,
        # Offset
        "run_date_offset": run_date_offset,
        "run_datetime_offset": run_datetime_offset,
        # Period boundaries
        "first_day_of_month": first_day_of_month,
        "last_day_of_month": last_day_of_month,
        "first_day_of_quarter": first_day_of_quarter,
        "last_day_of_quarter": last_day_of_quarter,
        "first_day_of_year": first_day_of_year,
        "last_day_of_year": last_day_of_year,
        "first_day_of_week": first_day_of_week,
        "last_day_of_week": last_day_of_week,
        # Weekday
        "weekday": weekday,
        "is_business_day": is_business_day,
        # Range
        "months_range": months_range,
        "days_range": days_range,
        "date_diff": date_diff,
        # Env / params
        "env": env,
        "params": dict(ctx.params or {}),
        # dbt-style model context
        "this": TargetRelation(ctx.this_relation) if ctx.this_relation else _UnsavedTarget(),
        "is_incremental": lambda: bool(ctx.incremental),
    }


# ─── Finalize (SQL-safe) ──────────────────────────────────────────────────────


def _sql_literal_finalize(value: Any, *, source_dialect: str | None = None) -> str:
    """Convert rendered value → SQL-literal string.

    Mục đích: chặn injection qua var value. User định nghĩa
    `var('NAME')='x'; DROP TABLE y --'` thì render output phải là chuỗi quoted
    `'x''; DROP TABLE y --'` chứ không inject thành command thật.

    Rules (an toàn cho cả StarRocks lẫn DuckDB):
      - None  → NULL
      - bool  → TRUE/FALSE
      - int/float → unquoted numeric
      - date/datetime → 'YYYY-MM-DD HH:MM:SS' (ISO, quoted)
      - str → source-dialect literal escaping before source parsing
      - list/tuple → 'a','b','c' (cho IN())
    """
    if isinstance(value, Undefined):
        return str(value)  # StrictUndefined raises with the original missing name.
    if isinstance(value, (TargetRelation, _UnsavedTarget)):
        return str(value)  # an identifier, never a quoted literal
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise SqlRenderError("SQL không chấp nhận số NaN/Infinity.")
        return str(value)
    if isinstance(value, (int, float)):
        if isinstance(value, float) and not math.isfinite(value):
            raise SqlRenderError("SQL không chấp nhận số NaN/Infinity.")
        return str(value)
    if isinstance(value, datetime):
        return "'" + value.isoformat(sep=" ") + "'"
    if isinstance(value, date):
        return "'" + value.isoformat() + "'"
    if isinstance(value, (list, tuple)):
        if any(isinstance(v, (list, tuple, set, dict)) for v in value):
            raise SqlRenderError("Tham số danh sách chỉ nhận các giá trị đơn.")
        items = [_sql_literal_finalize(v, source_dialect=source_dialect) for v in value]
        return ",".join(items) if items else "NULL"
    if isinstance(value, str):
        if source_dialect is None or source_dialect == "auto":
            if "\\" in value:
                raise SqlRenderError(
                    "Chuỗi tham số có dấu backslash; chọn rõ Oracle, SQL Server, MySQL "
                    "hoặc PostgreSQL để giữ đúng giá trị và quy tắc escape."
                )
            return "'" + value.replace("'", "''") + "'"
        from sqlglot import exp
        from app.templating.dialects import normalize_dialect
        # Generate in the parser's source dialect. MySQL/StarRocks treat
        # backslashes as escapes, whereas ordinary Oracle/PG/T-SQL strings do not.
        return exp.Literal.string(value).sql(dialect=normalize_dialect(source_dialect))
    raise SqlRenderError(f"Kiểu giá trị không được hỗ trợ trong SQL: {type(value).__name__}.")


# ─── Renderer ────────────────────────────────────────────────────────────────


def _legacy_to_jinja(sql: str) -> str:
    """`@@VAR@@` → `{{ var('VAR') }}`. Idempotent, không đụng tới Jinja sẵn có."""
    return _LEGACY_VAR_RE.sub(lambda m: "{{ var('" + m.group(1) + "') }}", sql)


def _make_env(*, sql_finalize: bool, source_dialect: str | None = None) -> SandboxedEnvironment:
    """2 môi trường:
      - sql_finalize=True  → cho SQL CUỐI: mỗi `{{ … }}` đi qua _sql_literal_
        finalize → SQL-safe quoting.
      - sql_finalize=False → cho EVAL expression value của 1 var khác (inner):
        kết quả là str raw (kiểu '202505') để khi var() trả về cho outer
        template thì outer quote 1 lần duy nhất.
    """
    env = ImmutableSandboxedEnvironment(
        undefined=StrictUndefined,
        autoescape=False,
        keep_trailing_newline=True,
    )
    if sql_finalize:
        env.finalize = lambda value: _sql_literal_finalize(value, source_dialect=source_dialect)
    return env


def _var_lookup_factory(
    ctx: RenderContext, inner_env: SandboxedEnvironment,
):
    """Tạo closure var() có quyền render đệ quy (depth-capped).

    `inner_env` KHÔNG có sql_finalize — value của expression trả về raw (vd
    '202505') để outer template (có finalize) quote 1 lần duy nhất.
    """
    depth_counter = {"d": 0}

    def lookup(name: str) -> Any:
        # Priority: per-run params > db_vars > error.
        if ctx.params and name in ctx.params:
            return _coerce_param(ctx.params[name])
        rec = ctx.db_vars.get(name)
        if rec is None:
            raise SqlRenderError(
                f"Biến '{name}' chưa được khai báo trong Settings → "
                "Variables. Tạo biến này hoặc truyền params khi Run."
            )
        value_type, value = rec
        if value_type == "expression":
            if depth_counter["d"] >= _VAR_MAX_DEPTH:
                raise SqlRenderError(
                    f"Biến '{name}' tham chiếu vòng quá {_VAR_MAX_DEPTH} cấp "
                    "— kiểm tra có cycle giữa các biến không."
                )
            depth_counter["d"] += 1
            try:
                source = _legacy_to_jinja(value).strip()
                ast = inner_env.parse(source)
                builtins = _make_builtins(ctx, lookup)
                # A single expression retains its return type. Do not use
                # NativeEnvironment: numeric-looking partition strings must stay strings.
                if (source.startswith("{{") and source.endswith("}}")
                        and len(ast.body) == 1 and isinstance(ast.body[0], nodes.Output)
                        and len(ast.body[0].nodes) == 1
                        and not isinstance(ast.body[0].nodes[0], nodes.TemplateData)):
                    rendered = inner_env.compile_expression(
                        source[2:-2].strip(), undefined_to_none=False,
                    )(**builtins)
                else:
                    rendered = inner_env.from_string(source).render(builtins)
            finally:
                depth_counter["d"] -= 1
            # Inner render KHÔNG finalize → kết quả là str thô (vd '202505').
            # Khi outer template render `{{ var('VTHANGTRUOC') }}` → str này
            # đi qua finalize của outer → quote 1 lần thành "'202505'".
            return rendered
        if value_type == "number":
            return _to_number(value)
        if value_type == "date":
            return _to_date(value)
        # string
        return value

    return lookup


def _coerce_param(v: Any) -> Any:
    """Param từ FE (JSON) sang Python — JSON đã có int/float/str/bool/list.
    Đặc biệt: nếu string match YYYY-MM-DD hoặc YYYYMMDD → vẫn giữ string
    (user có thể muốn ghép xâu); var lookup tự coerce nếu dùng with date helper.
    """
    return v


def _to_number(value: str):
    s = (value or "").strip()
    if not s:
        raise SqlRenderError(f"Biến số rỗng: '{value!r}'.")
    try:
        if not re.fullmatch(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?", s):
            raise ValueError("Invalid numeric syntax")
        number = Decimal(s)
        if not number.is_finite():
            raise ValueError("Non-finite numeric")
        return int(s) if re.fullmatch(r"[+-]?[0-9]+", s) else number
    except (ValueError, InvalidOperation) as exc:
        raise SqlRenderError(
            f"Biến số không hợp lệ: '{value}' — phải là số nguyên hoặc thập phân."
        ) from exc


def render_sql(sql: str, ctx: RenderContext) -> str:
    """Render SQL với Jinja sandbox + var/params/built-ins.

    Hành vi:
      - Trống / không có placeholder → trả nguyên SQL (cheap path).
      - Parse lỗi → SqlRenderError với line+message Jinja gốc (sau khi cắt
        traceback).
      - var không tồn tại / cycle / type sai → SqlRenderError tiếng Việt.

    Output cuối là SQL string thuần — chưa transpile, executor sẽ lo phần đó.
    """
    from app.templating.parameter_contract import validate_params
    try:
        validate_params(ctx.params)
    except ValueError as exc:
        raise SqlRenderError(str(exc)) from exc
    if not sql or ("{{" not in sql and "{%" not in sql and "@@" not in sql):
        return sql

    sql_jinja = _legacy_to_jinja(sql)

    # Outer = SQL output → finalize. Inner = eval expression value → raw.
    inner_env = _make_env(sql_finalize=False)
    source_dialect = ctx.source_dialect
    if source_dialect is None or source_dialect == "auto":
        from app.templating.dialect_detector import DialectDetector
        detected, confidence = DialectDetector().detect(sql)
        source_dialect = detected if confidence > 0 else None
    outer_env = _make_env(sql_finalize=True, source_dialect=source_dialect)
    lookup = _var_lookup_factory(ctx, inner_env)
    builtins = _make_builtins(ctx, lookup)
    builtins.update(ctx.names or {})

    try:
        template = outer_env.from_string(sql_jinja)
        rendered = template.render(builtins)
    except SqlRenderError:
        raise
    except TemplateSyntaxError as exc:
        line = getattr(exc, "lineno", None)
        msg = (exc.message or str(exc)).strip()
        where = f" (dòng {line})" if line else ""
        raise SqlRenderError(
            f"Cú pháp template sai{where}: {msg}. "
            "Kiểm tra `{{ … }}` và `{% … %}`."
        ) from exc
    except UndefinedError as exc:
        raise SqlRenderError(
            f"Tên biến/hàm không tồn tại: {exc}. Dùng `var('NAME')` cho biến "
            "DB hoặc hàm built-in (run_date / to_yyyymm / run_date_offset…)."
        ) from exc
    except SecurityError as exc:
        # Cố tình truy cập __class__, __import__... — sandbox chặn.
        raise SqlRenderError(
            f"Template chứa truy cập không an toàn ({exc})."
        ) from exc
    except TemplateError as exc:
        raise SqlRenderError(f"Lỗi render template: {exc}") from exc
    except ZeroDivisionError as exc:
        raise SqlRenderError("Biểu thức template không được chia cho 0.") from exc
    except (TypeError, ValueError, ArithmeticError) as exc:
        detail = str(exc).replace("\n", " ")[:200]
        raise SqlRenderError(f"Ngày, tham số hoặc phép tính template không hợp lệ: {detail}.") from exc

    return rendered


def has_template_placeholders(sql: str) -> bool:
    """Cheap check — caller skip render khi SQL không có placeholder nào."""
    return bool(sql) and (
        "{{" in sql or "{%" in sql or _LEGACY_VAR_RE.search(sql) is not None
    )
