"""Render dynamic watermark_initial expressions.

[2026-06-23] User gõ biểu thức Jinja `{{ run_date_offset(-1, fmt='yyyymmdd') }}`
ở Step3Sync để mỗi run scheduler tự resolve ra giá trị watermark thực tế (vd
20260622, 2026-06-22). Convention:
  - chuỗi chứa `{{` hoặc `{%` → biểu thức động → resolve mỗi run + SLICE mode
    (WHERE wm = resolved + pre-delete sink dải đó → idempotent).
  - chuỗi literal → behavior cũ (cumulative + floor lần đầu).

Tái dùng `RenderContext` của transform module để không phải build 2 engine.
Subset đủ cho watermark: chỉ cần run_date / run_date_offset / to_yyyymm /
to_yyyymmdd / first_/last_day_of_month. Không cần `var()` (DB vars) hay
`env()` cho mục đích này — đơn giản hoá + giảm bề mặt tấn công.
"""
from __future__ import annotations

import re
from datetime import date, timedelta
from typing import Optional

from app.templating.sql_render import (
    RenderContext,
    SqlRenderError,
    _resolve_run_date,
    render_sql,
)

# Trim quotes wrapping value sau finalize (`render_sql` quote str literal).
_LEADING_QUOTE_RE = re.compile(r"^\s*'(.*)'\s*$", re.DOTALL)

# Range form separator — định nghĩa sớm vì render_watermark cần dùng cho
# defensive check (raise rõ ràng khi caller nhầm range thành point).
_RANGE_SEPARATOR = ".."


def app_today() -> date:
    """Today in APP_TIMEZONE — the `run_date` a watermark resolves with."""
    return _resolve_run_date(RenderContext(db_vars={}))


def is_dynamic_watermark(expression: Optional[str]) -> bool:
    """True khi expression chứa Jinja placeholder (động). False khi literal/None."""
    if not expression:
        return False
    return "{{" in expression or "{%" in expression


DATE_VALUE_KINDS = frozenset({"iso_date", "iso_datetime"})
_BARE_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def day_after(kind: Optional[str], value: Optional[str]) -> Optional[str]:
    """00:00 of the next day, when `value` ends a range of whole days.

    A range on a DATE/TIMESTAMP column is days with both ends included, as on
    a YYYYMMDD key: `2026-10-28..2026-10-28` is all of 28/10. Compared as
    `col <= '2026-10-28'` it was only the rows stamped at midnight, and the
    `T-1..T` a run-date window used for "yesterday" also took a date-only
    column's T. The read, the target delete and the count stop before the day
    after instead. A bound with a time of day is an instant and stays as it is.
    """
    text = str(value).strip() if value is not None else ""
    if kind not in DATE_VALUE_KINDS or not _BARE_DATE_RE.match(text):
        return None
    try:
        return (date.fromisoformat(text) + timedelta(days=1)).isoformat()
    except ValueError:
        return None


def render_watermark(
    expression: str, *, run_date: Optional[date] = None
) -> str:
    """Resolve biểu thức watermark → chuỗi sạch (không quote).

    Wrap `expression` thành 1 SELECT giả `'<expr>' AS x` để render_sql trả
    đúng 1 literal đã quote, rồi strip quote. KHÔNG dùng cách này nếu
    expression đã là literal — gọi trực tiếp `expression`.

    Range form (`lo..hi`) là LỖI ở hàm này — caller phải gọi
    `parse_watermark_window` trước. Defense-in-depth: detect `..` outside
    Jinja braces và raise message rõ ràng để dev fix call site, không để
    user nhận lỗi regex "chứa ký tự không hợp lệ" khó hiểu.

    Raises:
        SqlRenderError: cú pháp Jinja sai / hàm/biến không tồn tại.
        ValueError: kết quả rỗng/không hợp lệ làm watermark (gồm ký tự cấm),
            hoặc expression là range form gọi nhầm vào hàm point.
    """
    if not is_dynamic_watermark(expression):
        return expression or ""
    # [2026-06-24] Defensive: range form phải đi qua parse_watermark_window
    # trước. Nếu lọt vào đây, output `'<lo>'..'<hi>'` (do SQL finalize quote
    # mỗi nửa) sẽ fail charset regex với message khó hiểu cho end-user.
    if _RANGE_SEPARATOR in expression:
        raise ValueError(
            f"Biểu thức watermark là range ('lo..hi'): {expression!r}. "
            "Caller phải dùng parse_watermark_window() trước render_watermark() — "
            "đây là bug code, không phải lỗi cấu hình của user."
        )

    ctx = RenderContext(db_vars={}, params={}, run_date=run_date)
    # Wrap để dùng finalize của render_sql; sau đó strip quote ngoài cùng.
    wrapped = expression.strip()
    rendered = render_sql(wrapped, ctx).strip()

    # Output có thể là 'value' (string-finalize → quoted) HOẶC unquoted number /
    # date (date finalize trả 'YYYY-MM-DD' quoted). Strip outer single-quote nếu có.
    m = _LEADING_QUOTE_RE.match(rendered)
    if m:
        rendered = m.group(1).replace("''", "'")

    rendered = rendered.strip()
    if not rendered:
        raise ValueError("Biểu thức watermark resolve về chuỗi rỗng.")
    # Charset chặt — watermark đi vào WHERE/SQL + pyiceberg row-filter. Cho phép
    # alnum/_/-/:/./space (date "2026-06-22 12:00:00"). Cấm quote/semicolon →
    # chặn injection ngược dù render_sql đã finalize.
    if not re.match(r"^[\w\-:. ]{1,64}$", rendered):
        raise ValueError(
            f"Watermark resolve = '{rendered}' chứa ký tự không hợp lệ "
            "(chỉ chấp nhận chữ/số/_-:. và space, tối đa 64 ký tự)."
        )
    return rendered


def parse_watermark_window(
    expression: str, *, run_date: Optional[date] = None
) -> Optional[tuple[str, str]]:
    """Detect + render a rolling-window range expression.

    Range form ``"<lo_expr>..<hi_expr>"``: hai nửa độc lập, mỗi nửa là literal
    hoặc Jinja. Ít nhất một nửa phải dynamic (literal..literal vô nghĩa vì
    không advance theo run_date → caller chỉ cần literal `watermark_initial`).

    Examples:
      - ``{{ to_yyyymm(run_date_offset(months=-2)) }}..{{ to_yyyymm(run_date()) }}``
        → cửa sổ 3 tháng cho MO_KEY (current + 2 prior).
      - ``202509..{{ to_yyyymm(run_date()) }}`` → fixed-start window mở dần.

    Returns:
      - ``(lo, hi)`` cả 2 đã render xong + pass charset.
      - ``None`` nếu expression không phải range form (literal hoặc dynamic
        point) — caller giữ behavior cũ (point/floor mode).

    Raises ValueError nếu một nửa rỗng / cả 2 đều literal / fail render.
    """
    if not expression or _RANGE_SEPARATOR not in expression:
        return None
    # Tách EXACT 1 lần. `..` không xuất hiện ở output của các Jinja helper hiện
    # có (to_yyyymm, run_date_offset, ...) nên split trên chuỗi gốc an toàn.
    lo_expr, hi_expr = expression.split(_RANGE_SEPARATOR, 1)
    lo_expr = lo_expr.strip()
    hi_expr = hi_expr.strip()
    if not lo_expr or not hi_expr:
        raise ValueError(
            f"Watermark range '{expression}' thiếu một nửa (lo hoặc hi)."
        )
    lo_dyn = is_dynamic_watermark(lo_expr)
    hi_dyn = is_dynamic_watermark(hi_expr)
    if not (lo_dyn or hi_dyn):
        raise ValueError(
            f"Watermark range '{expression}' phải có ít nhất một nửa Jinja "
            "dynamic; literal..literal không có ý nghĩa rolling-window."
        )
    lo = render_watermark(lo_expr, run_date=run_date) if lo_dyn else lo_expr
    hi = render_watermark(hi_expr, run_date=run_date) if hi_dyn else hi_expr
    # Literal half còn lại phải pass cùng charset như rendered output.
    _charset_re = re.compile(r"^[\w\-:. ]{1,64}$")
    if not _charset_re.match(lo):
        raise ValueError(f"Watermark range lo='{lo}' chứa ký tự không hợp lệ.")
    if not _charset_re.match(hi):
        raise ValueError(f"Watermark range hi='{hi}' chứa ký tự không hợp lệ.")
    return (lo, hi)


def preview_watermark(
    expression: str, *, run_date: Optional[date] = None
) -> dict:
    """Helper cho endpoint preview FE — trả {resolved, is_dynamic, is_range, error?}.

    Range form (`lo..hi`) → ``resolved`` là chuỗi ``"lo..hi"`` đã render hai
    đầu, ``is_dynamic=True``, ``is_range=True``. FE hiển thị "Refresh cửa sổ
    <lo> → <hi>" trong wizard Step3.
    """
    if not expression:
        return {
            "is_dynamic": False,
            "is_range": False,
            "resolved": "",
            "error": None,
        }
    try:
        window = parse_watermark_window(expression, run_date=run_date)
    except (SqlRenderError, ValueError) as e:
        return {
            "is_dynamic": True,
            "is_range": True,
            "resolved": None,
            "error": str(e),
        }
    if window is not None:
        lo, hi = window
        return {
            "is_dynamic": True,
            "is_range": True,
            "resolved": f"{lo}..{hi}",
            "error": None,
        }
    if not is_dynamic_watermark(expression):
        return {
            "is_dynamic": False,
            "is_range": False,
            "resolved": expression or "",
            "error": None,
        }
    try:
        resolved = render_watermark(expression, run_date=run_date)
        return {
            "is_dynamic": True,
            "is_range": False,
            "resolved": resolved,
            "error": None,
        }
    except (SqlRenderError, ValueError) as e:
        return {
            "is_dynamic": True,
            "is_range": False,
            "resolved": None,
            "error": str(e),
        }
