"""Days in readiness check SQL written the way operators say them: T-1, M-1."""
from datetime import date

import pytest

from app.modules.period_audit.periods import check_steps
from app.modules.pipeline.readiness_sql_validator import validate_readiness_sql
from app.modules.pipeline.readiness_template import render_check_sql

RUN = date(2026, 3, 1)


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("d = {{ T-1 }}", "d = 20260228"),
        ("d = {{T-2}}", "d = 20260227"),
        ("d = {{ T }}", "d = 20260301"),
        ("d = {{ M-1 }}", "d = 202602"),
        ("d = {{ M-12 }}", "d = 202503"),
        ("d = {{ last_day(M-1) }}", "d = 20260228"),
        ("d = {{ last_day(T-1) }}", "d = 20260228"),
        # Inside quotes or TO_DATE it is still the bare number.
        ("d = TO_DATE('{{ T-1 }}','YYYYMMDD')", "d = TO_DATE('20260228','YYYYMMDD')"),
        # The long form keeps working for checks saved before.
        ("d = {{ to_yyyymmdd(run_date_offset(days=-1)) | int }}", "d = 20260228"),
    ],
)
def test_day_names_follow_the_run_date(sql, expected):
    assert render_check_sql(sql, run_date=RUN) == expected


def test_last_day_of_a_month_slice():
    sql = "d = {{ last_day(slice_to) }}"
    assert render_check_sql(sql, run_date=RUN, window=("202601", "202601")) == "d = 20260131"


@pytest.mark.parametrize(
    ("sql", "reason"),
    [
        ("d = {{ t-1 }}", "không có tên 't'"),
        ("d = {{ T-T }}", "chỉ cộng/trừ được một số nguyên"),
        ("d = {{ T-9999999 }}", "ngày vượt quá giới hạn"),
    ],
)
def test_mistakes_explain_what_can_be_written(sql, reason):
    with pytest.raises(ValueError) as err:
        render_check_sql(sql, run_date=RUN)
    assert reason in str(err.value)
    assert "{{ T-1 }}" in str(err.value)


def test_saving_accepts_the_short_names():
    validate_readiness_sql(
        "SELECT 1 FROM ocdm_stage.stg_etl_log WHERE etl_processor_name = 'X' "
        "AND data_process_day = {{ last_day(M-1) }} AND etl_endtime IS NOT NULL"
    )


def test_period_audit_reads_last_day_as_a_month_end_check():
    steps = check_steps(
        "SELECT 1 FROM ocdm_stage.stg_etl_log WHERE etl_processor_name = 'X' "
        "AND data_process_day = {{ last_day(M-1) }}"
    )
    assert steps is not None and steps.monthly
