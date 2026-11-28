"""Invalid dynamic arithmetic/dates are render errors before any engine call."""
from datetime import date

import pytest

from app.templating.sql_render import RenderContext, SqlRenderError, _to_date, render_sql


@pytest.mark.parametrize("field", ["days", "months", "years"])
@pytest.mark.parametrize("value", [0.5, -0.5, True])
def test_date_only_offsets_reject_fractional_or_boolean_units(field, value):
    with pytest.raises(SqlRenderError, match="số nguyên"):
        render_sql("SELECT {{ run_date_offset(" + field + "=params.N) }}",
                   RenderContext(db_vars={}, params={"N": value}, run_date=date(2026, 10, 11)))


def test_integral_json_float_days_is_explicitly_supported():
    assert render_sql("SELECT {{ run_date_offset(days=params.N) }}",
                      RenderContext(db_vars={}, params={"N": 1.0}, run_date=date(2026, 10, 11))) == "SELECT '2026-10-12'"


CASES = [
    ("SELECT {{ to_yyyymm(var('P')) }} AS v", {"P": "20260230"}),
    ("SELECT {{ run_date_offset(months=var('P')) }} AS v", {"P": 1.5}),
    ("SELECT {{ 1 / var('P') }} AS v", {"P": 0}),
    ("SELECT {{ run_date_offset(days=var('P')) }} AS v", {"P": "bad"}),
]


@pytest.mark.parametrize("value", ["20260230", "202613", "202600"])
def test_invalid_compact_dates_raise_the_render_error_contract(value):
    with pytest.raises(SqlRenderError, match="sang ngày"):
        _to_date(value)


@pytest.mark.parametrize("sql,params", CASES)
def test_date_and_arithmetic_failures_are_user_render_errors(sql, params):
    with pytest.raises(SqlRenderError):
        render_sql(sql, RenderContext(db_vars={}, params=params, run_date=date(2026, 10, 11)))
