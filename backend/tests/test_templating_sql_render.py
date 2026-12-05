"""sql_render: Jinja sandbox + built-ins + @@VAR@@ compat + injection guard.

[Mig 094 / 2026-06-22]
"""
from __future__ import annotations

from datetime import date, datetime

import pytest

from app.templating.sql_render import (
    RenderContext,
    SqlRenderError,
    has_template_placeholders,
    render_sql,
)


def _ctx(db_vars=None, params=None, run_date=None):
    return RenderContext(
        db_vars=db_vars or {}, params=params or {},
        run_date=run_date or date(2025, 6, 22),
    )


# ── No-op path ────────────────────────────────────────────────────────────
def test_no_placeholder_returns_as_is():
    assert render_sql("SELECT 1", _ctx()) == "SELECT 1"


def test_has_template_placeholders_detection():
    assert has_template_placeholders("SELECT {{ var('X') }}") is True
    assert has_template_placeholders("SELECT @@X@@") is True
    assert has_template_placeholders("SELECT 1") is False


# ── Built-ins ─────────────────────────────────────────────────────────────
def test_run_yyyymm_and_yyyymmdd():
    out = render_sql(
        "SELECT {{ run_yyyymm }}, {{ run_yyyymmdd }}", _ctx()
    )
    assert "'202506'" in out and "'20250622'" in out


def test_run_date_offset_months():
    out = render_sql(
        "WHERE m = {{ to_yyyymm(run_date_offset(months=-3)) }}", _ctx()
    )
    assert "'202503'" in out


def test_first_and_last_day_of_month():
    out = render_sql(
        "WHERE d BETWEEN {{ first_day_of_month() }} AND {{ last_day_of_month() }}",
        _ctx(),
    )
    assert "'2025-06-01'" in out and "'2025-06-30'" in out


# ── var() — typed lookups ─────────────────────────────────────────────────
def test_number_var_unquoted():
    out = render_sql(
        "WHERE r = {{ var('REGION_ID') }}",
        _ctx(db_vars={"REGION_ID": ("number", "26")}),
    )
    assert out.strip().endswith("= 26")


def test_string_var_quoted_with_escaping():
    out = render_sql(
        "WHERE u = {{ var('USERNAME') }}",
        _ctx(db_vars={"USERNAME": ("string", "o'reilly")}),
    )
    # Single quote phải được nhân đôi
    assert "'o''reilly'" in out


def test_date_var_iso_quoted():
    out = render_sql(
        "WHERE d = {{ var('P_DAY') }}",
        _ctx(db_vars={"P_DAY": ("date", "2025-06-22")}),
    )
    assert "'2025-06-22'" in out


def test_expression_var_renders_inner_no_double_quote():
    """Expression var output must NOT be double-quoted at outer level."""
    db_vars = {
        "P_DAY_KEY": ("date", "2025-06-22"),
        "VTHANGTRUOC": (
            "expression",
            "{{ to_yyyymm(run_date_offset(var('P_DAY_KEY'), months=-1)) }}",
        ),
    }
    out = render_sql(
        "WHERE m = {{ var('VTHANGTRUOC') }}", _ctx(db_vars=db_vars)
    )
    assert "'202505'" in out
    assert "'''" not in out  # KHÔNG có triple quote


# ── Per-run params ────────────────────────────────────────────────────────
def test_params_override_db_var():
    out = render_sql(
        "WHERE r = {{ var('REGION_ID') }}",
        _ctx(
            db_vars={"REGION_ID": ("number", "1")},
            params={"REGION_ID": "AGG"},
        ),
    )
    assert "'AGG'" in out


def test_params_list_for_in_clause():
    out = render_sql(
        "WHERE r IN ({{ var('REGIONS') }})",
        _ctx(params={"REGIONS": ["AGG", "HNI", "HCM"]}),
    )
    assert out.strip().endswith("IN ('AGG','HNI','HCM')")


def test_params_int_list_for_in_clause():
    out = render_sql(
        "WHERE id IN ({{ var('IDS') }})",
        _ctx(params={"IDS": [1, 2, 3]}),
    )
    assert out.strip().endswith("IN (1,2,3)")


# ── Legacy @@VAR@@ compat ─────────────────────────────────────────────────
def test_legacy_double_at_translates_to_var():
    out = render_sql(
        "WHERE r = @@REGION_ID@@ AND mo = @@MO_KEY@@",
        _ctx(db_vars={
            "REGION_ID": ("number", "26"),
            "MO_KEY": ("string", "202506"),
        }),
    )
    assert "r = 26" in out and "mo = '202506'" in out


def test_legacy_and_modern_can_mix():
    out = render_sql(
        "WHERE r = @@REGION_ID@@ AND d = {{ run_yyyymmdd }}",
        _ctx(db_vars={"REGION_ID": ("number", "26")}),
    )
    assert "r = 26" in out and "'20250622'" in out


# ── Errors ────────────────────────────────────────────────────────────────
def test_missing_var_raises_with_vietnamese_message():
    with pytest.raises(SqlRenderError) as ei:
        render_sql("WHERE r = {{ var('KHONG_CO') }}", _ctx())
    # No Variables page exists any more: the message points at params.
    assert "KHONG_CO" in str(ei.value) and "params" in str(ei.value)
    assert "Variables" not in str(ei.value)


def test_cycle_detected():
    db_vars = {
        "A": ("expression", "{{ var('B') }}"),
        "B": ("expression", "{{ var('A') }}"),
    }
    with pytest.raises(SqlRenderError) as ei:
        render_sql("WHERE x = {{ var('A') }}", _ctx(db_vars=db_vars))
    assert "vòng" in str(ei.value).lower() or "cycle" in str(ei.value).lower()


def test_template_syntax_error_reports_line():
    with pytest.raises(SqlRenderError) as ei:
        render_sql("WHERE r = {{ var('", _ctx())
    assert "dòng" in str(ei.value)


def test_sandbox_blocks_dunder_access():
    # Try to escape sandbox by accessing __class__
    with pytest.raises(SqlRenderError):
        render_sql(
            "{{ ''.__class__.__mro__[1].__subclasses__() }}", _ctx()
        )


def test_env_only_allows_dp_prefix(monkeypatch):
    monkeypatch.setenv("DP_TEST_VAR", "hello")
    monkeypatch.setenv("PATH_LEAK", "secret")
    out = render_sql("SELECT {{ env('DP_TEST_VAR') }}", _ctx())
    assert "'hello'" in out
    with pytest.raises(SqlRenderError):
        render_sql("SELECT {{ env('PATH_LEAK') }}", _ctx())


# ── SQL injection guard ───────────────────────────────────────────────────
def test_injection_attempt_via_string_param_is_quoted():
    out = render_sql(
        "WHERE u = {{ var('USER') }}",
        _ctx(params={"USER": "x'; DROP TABLE t; --"}),
    )
    # ' bị nhân đôi → KHÔNG break out of SQL string literal
    assert "'x''; DROP TABLE t; --'" in out
    # Verify rendered query không có terminator hợp lệ
    assert ";" not in out.split("'x''; DROP TABLE t; --'")[0]


def test_injection_attempt_via_db_var_value():
    out = render_sql(
        "WHERE u = {{ var('USER') }}",
        _ctx(db_vars={"USER": ("string", "admin'--")}),
    )
    assert "'admin''--'" in out


# ── Mig 094b — Extended built-ins (2026-06-25) ────────────────────────────
# run_date fixture = 2025-06-22 (Chủ nhật, ISO week 25)


def test_run_yyyy_constant():
    out = render_sql("SELECT {{ run_yyyy }}", _ctx())
    assert "'2025'" in out


def test_to_yyyy_function():
    out = render_sql("WHERE y = {{ to_yyyy(run_date_offset(years=-1)) }}", _ctx())
    assert "'2024'" in out


def test_to_yyyyqq_quarters():
    # 2025-06-22 → Q2/2025
    out = render_sql("WHERE q = {{ to_yyyyqq() }}", _ctx())
    assert "'2025Q2'" in out
    # First month of Q1
    out = render_sql(
        "WHERE q = {{ to_yyyyqq() }}", _ctx(run_date=date(2025, 1, 15))
    )
    assert "'2025Q1'" in out


def test_first_last_day_of_quarter():
    out = render_sql(
        "WHERE d BETWEEN {{ first_day_of_quarter() }} AND {{ last_day_of_quarter() }}",
        _ctx(),
    )
    # Q2 2025 = Apr 1 – Jun 30
    assert "'2025-04-01'" in out and "'2025-06-30'" in out


def test_first_last_day_of_year():
    out = render_sql(
        "WHERE d BETWEEN {{ first_day_of_year() }} AND {{ last_day_of_year() }}",
        _ctx(),
    )
    assert "'2025-01-01'" in out and "'2025-12-31'" in out


def test_first_last_day_of_week_iso_monday():
    # 2025-06-22 = Sunday → Mon = 2025-06-16, Sun = 2025-06-22
    out = render_sql(
        "WHERE d BETWEEN {{ first_day_of_week() }} AND {{ last_day_of_week() }}",
        _ctx(),
    )
    assert "'2025-06-16'" in out and "'2025-06-22'" in out


def test_to_yyyyww_iso_week():
    out = render_sql("WHERE w = {{ to_yyyyww() }}", _ctx())
    assert "'202525'" in out  # ISO week 25 of 2025


def test_to_yyyymmddhh_default_uses_run_datetime():
    out = render_sql("WHERE h = {{ to_yyyymmddhh() }}", _ctx())
    assert "'2025062200'" in out


def test_format_date_with_whitelisted_pattern():
    out = render_sql(
        "WHERE d = {{ format_date(run_date, '%d/%m/%Y') }}", _ctx()
    )
    assert "'22/06/2025'" in out


def test_format_date_rejects_bad_chars():
    with pytest.raises(SqlRenderError) as ei:
        render_sql(
            "SELECT {{ format_date(run_date, '%Y-%m-%d; DROP TABLE t') }}", _ctx()
        )
    assert "format_date" in str(ei.value)


def test_run_datetime_offset_hours():
    out = render_sql(
        "WHERE t >= {{ run_datetime_offset(hours=-3) }}", _ctx()
    )
    # 2025-06-22 00:00 - 3h → 2025-06-21 21:00:00
    assert "'2025-06-21 21:00:00" in out


def test_weekday_and_is_business_day():
    # 2025-06-22 = Sunday → weekday=6, not business
    out = render_sql("SELECT {{ weekday() }}, {{ is_business_day() }}", _ctx())
    assert "6" in out and "FALSE" in out


def test_months_range_produces_in_list():
    out = render_sql(
        "WHERE mo IN ({{ months_range(3) }})", _ctx()
    )
    assert "'202504','202505','202506'" in out


def test_days_range_produces_in_list():
    out = render_sql(
        "WHERE d IN ({{ days_range(3) }})", _ctx()
    )
    assert "'20250620','20250621','20250622'" in out


def test_months_range_rejects_invalid_n():
    with pytest.raises(SqlRenderError):
        render_sql("SELECT {{ months_range(0) }}", _ctx())
    with pytest.raises(SqlRenderError):
        render_sql("SELECT {{ months_range(500) }}", _ctx())


def test_date_diff_days_and_months():
    out = render_sql(
        "SELECT {{ date_diff('2025-01-01', '2025-06-22', 'days') }}",
        _ctx(),
    )
    assert "172" in out
    out = render_sql(
        "SELECT {{ date_diff('2025-01-01', '2025-06-22', 'months') }}",
        _ctx(),
    )
    assert "5" in out


def test_date_diff_rejects_bad_unit():
    with pytest.raises(SqlRenderError):
        render_sql(
            "SELECT {{ date_diff('2025-01-01', '2025-06-22', 'hours') }}", _ctx()
        )


def test_params_exposed_in_template():
    """`params.X` accessible like dbt — chỉ đọc, không sửa được DB vars."""
    out = render_sql(
        "WHERE r = {{ params.REGION }}",
        _ctx(params={"REGION": "AGG"}),
    )
    assert "'AGG'" in out


def test_combined_pattern_kycuoc_thang_truoc():
    """Kịch bản kỳ cước tháng trước — pattern phổ biến ngành viễn thông."""
    out = render_sql(
        "WHERE ky_cuoc = {{ to_yyyymm(run_date_offset(months=-1)) }}",
        _ctx(),
    )
    assert "'202505'" in out


def test_combined_pattern_in_3_thang_gan_nhat():
    out = render_sql(
        "WHERE ky_cuoc IN ({{ months_range(3) }})", _ctx()
    )
    assert "IN ('202504','202505','202506')" in out
