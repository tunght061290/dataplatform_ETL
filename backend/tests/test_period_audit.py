"""Period audit (OpenSpec 012): the pure parts — no database, no source."""
from datetime import datetime, timezone
from uuid import uuid4
from zoneinfo import ZoneInfo

from app.modules.period_audit import compare as cmp
from app.modules.period_audit.periods import (
    FULL_TABLE,
    check_steps,
    expand_window,
    log_period_to_table_period,
    sample_value,
)
from app.modules.period_audit.service import AuditedTable, loaded_periods, repair_hours_open, source_versions

ACCS_CHECK = """SELECT 1 FROM DUAL WHERE
EXISTS (SELECT 1 FROM OCDM_STAGE.STG_ETL_LOG WHERE DATA_PROCESS_DAY={{ slice_to }}
 AND ETL_PROCESSOR_NAME='DWB_ACCS_MTHD_HIST_SP'
 AND ETL_TASK_NAME='DWB_ACCS_MTHD_HIST#FINISH' AND ETL_ENDTIME IS NOT NULL)
AND EXISTS (SELECT 1 FROM OCDM_STAGE.STG_ETL_LOG WHERE DATA_PROCESS_DAY={{ slice_to }}
 AND ETL_PROCESSOR_NAME='M_MERGE_RVN_CELL_ACCS_HIST' AND ETL_ENDTIME IS NOT NULL)
AND EXISTS (SELECT 1 FROM OCDM_STAGE.STG_ETL_LOG WHERE DATA_PROCESS_DAY={{ slice_to }}
 AND ETL_PROCESSOR_NAME='M_MERGE_POST_RESELLER_STAFF' AND ETL_ENDTIME IS NOT NULL)"""
SBRP_CHECK = """SELECT 1 FROM DUAL WHERE {{ slice_to }} < 20251225
OR (EXISTS (SELECT 1 FROM OCDM_STAGE.STG_ETL_LOG WHERE DATA_PROCESS_DAY={{ slice_to }}
 AND ETL_PROCESSOR_NAME='M_EXECUTE_PARLELL_BY_TEMPLATE'
 AND ETL_TASK_NAME='M_EXECUTE_PARLELL_BY_TEMPLATE#INSERT_DWB_PROD_SBRP' AND ETL_ENDTIME IS NOT NULL)
AND EXISTS (SELECT 1 FROM OCDM_STAGE.STG_ETL_LOG WHERE DATA_PROCESS_DAY={{ slice_to }}
 AND ETL_PROCESSOR_NAME='M_MERGE_PROD_SBRP_ACCS_HIST'
 AND ETL_TASK_NAME='ETL_LOADING_DWB_PROD_SBRP#DB_ACCS_MTHD_HIST' AND ETL_ENDTIME IS NOT NULL))"""
PIMA_CHECK = ("select etl_processor_name, data_process_day,etl_endtime From ocdm_stage.stg_etl_log "
              "where day_key = {{ slice_to }} AND ETL_PROCESSOR_NAME = 'M_EXPORT_CCOS_DAILY_SP'")
MONTH_CHECK = ("select etl_processor_name, data_process_day,etl_endtime from ocdm_stage.stg_etl_log a "
               "where etl_processor_name ='M_BAOCAO_VNP_HVC_SP' and a.data_process_day= "
               "{{ to_yyyymmdd(last_day_of_month(run_date_offset(months=-1))) | int }}")
FULL_CHECK = ("SELECT a.etl_processor_name FROM ocdm_stage.stg_etl_log a WHERE "
              "a.etl_processor_name='DWB_ACCT_ACTVTN_BH_DAY_SP' AND a.data_process_day="
              "{{ to_yyyymmdd(run_date_offset(days=-1)) | int }} AND a.etl_endtime IS NOT NULL")


def test_expand_window_days_months_and_bad_input():
    assert expand_window("20261030", "20261102", "yyyymmdd") == ["20261030", "20261031", "20261101", "20261102"]
    assert expand_window("202611", "202602", "yyyymm") == []
    assert expand_window("202611", "202702", "yyyymm") == ["202611", "202612", "202701", "202702"]
    assert expand_window("20261024", "20261024", "yyyymmdd") == ["20261024"]
    assert expand_window("2026-10-24", "2026-10-24", "iso_date") == []
    assert expand_window("2026x024", "20261024", "yyyymmdd") == []


def test_check_steps_pairs_each_processor_with_its_own_task():
    steps = check_steps(ACCS_CHECK)
    assert steps.log_table == "OCDM_STAGE.STG_ETL_LOG" and steps.log_period_column == "DATA_PROCESS_DAY"
    assert not steps.monthly
    assert steps.steps == (
        ("DWB_ACCS_MTHD_HIST_SP", "DWB_ACCS_MTHD_HIST#FINISH"),
        ("M_MERGE_RVN_CELL_ACCS_HIST", None),
        ("M_MERGE_POST_RESELLER_STAFF", None),
    )
    sbrp = check_steps(SBRP_CHECK)
    # The generic processor counts only through the task the check names.
    assert ("M_EXECUTE_PARLELL_BY_TEMPLATE", "M_EXECUTE_PARLELL_BY_TEMPLATE#INSERT_DWB_PROD_SBRP") in sbrp.steps


def test_check_steps_day_key_month_end_and_unbound_checks():
    assert check_steps(PIMA_CHECK).log_period_column == "DAY_KEY"
    month = check_steps(MONTH_CHECK)
    assert month.monthly and month.log_period_column == "DATA_PROCESS_DAY"
    assert log_period_to_table_period(20260930, month) == "202609"
    # Bound to the run date, not to the slice: nothing to map a period to.
    assert check_steps(FULL_CHECK) is None
    assert check_steps("SELECT 1 FROM DUAL") is None


ACCS_WINDOW_CHECK = """SELECT 1 FROM DUAL WHERE
(SELECT COUNT(DISTINCT l.DATA_PROCESS_DAY) FROM OCDM_STAGE.STG_ETL_LOG l
 WHERE l.DATA_PROCESS_DAY BETWEEN {{ slice_from }} AND {{ slice_to }}
 AND l.ETL_PROCESSOR_NAME='DWB_ACCS_MTHD_HIST_SP' AND l.ETL_TASK_NAME='DWB_ACCS_MTHD_HIST#FINISH' AND l.ETL_ENDTIME IS NOT NULL
) = TO_DATE(TO_CHAR({{ slice_to }}),'YYYYMMDD') - TO_DATE(TO_CHAR({{ slice_from }}),'YYYYMMDD') + 1
AND (SELECT COUNT(DISTINCT l.DATA_PROCESS_DAY) FROM OCDM_STAGE.STG_ETL_LOG l
 WHERE l.DATA_PROCESS_DAY BETWEEN {{ slice_from }} AND {{ slice_to }}
 AND l.ETL_PROCESSOR_NAME='EXP_DATA_AND_SBCRP_SP' AND l.ETL_ENDTIME IS NOT NULL
) = TO_DATE(TO_CHAR({{ slice_to }}),'YYYYMMDD') - TO_DATE(TO_CHAR({{ slice_from }}),'YYYYMMDD') + 1"""


def test_check_steps_reads_a_check_over_the_whole_slice():
    # 27/10/2026: ACCS waits for every day of T-3..T-2, not only for slice_to.
    steps = check_steps(ACCS_WINDOW_CHECK)
    assert steps.log_period_column == "DATA_PROCESS_DAY" and not steps.monthly
    assert steps.steps == (
        ("DWB_ACCS_MTHD_HIST_SP", "DWB_ACCS_MTHD_HIST#FINISH"),
        ("EXP_DATA_AND_SBCRP_SP", None),
    )


def test_sample_value_rotates_and_is_stable():
    values = list(range(1, 51))
    first = sample_value(values, "20261023", 0)
    assert first == sample_value(list(reversed(values)), "20261023", 0)
    assert sample_value(values, "20261023", 1) != first
    assert sample_value([], "20261023", 0) is None


def _src(name, dtype, p=None, s=None):
    return cmp.SourceColumn(name, dtype, p, s)


def _tgt(name, dtype, s=None):
    return cmp.TargetColumn(name, dtype, s)


def test_build_plan_measures_each_type_like_on_both_sides():
    plan = cmp.build_plan(
        [_src("NAME", "VARCHAR2"), _src("ACTVTN_DT", "DATE"), _src("AMT", "NUMBER", 20, 2),
         _src("RAW_COL", "BLOB"), _src("GONE", "NUMBER")],
        [_tgt("NAME", "varchar"), _tgt("ACTVTN_DT", "datetime"), _tgt("AMT", "decimal", 20)],
        source_table='"S"."T"', target_table="`db`.`T`", where_source='"DAY_KEY" = :p',
        where_target="`DAY_KEY` = %s",
    )
    assert plan.columns == ["NAME", "ACTVTN_DT", "AMT"] and plan.sums == ["AMT"]
    assert plan.missing_in_target == ["GONE"] and plan.skipped_types == ["RAW_COL"]
    assert "TRIM(\"NAME\") IS NOT NULL" in plan.source_sql and "TRIM(`NAME`) <> ''" in plan.target_sql
    assert "\"ACTVTN_DT\" >= DATE '1000-01-01'" in plan.source_sql
    # Iceberg keeps a year-0007 date that SingleStore turns into NULL: same bound on both sides.
    assert "`ACTVTN_DT` >= '1000-01-01'" in plan.target_sql
    assert plan.source_sql.endswith('WHERE "DAY_KEY" = :p')


def test_sums_skip_rounded_or_narrowed_columns():
    plan = cmp.build_plan(
        [_src("ROUNDED", "NUMBER", 22, 6), _src("BARE_NARROW", "NUMBER"), _src("BARE_STD", "NUMBER"),
         _src("FLOATY", "BINARY_DOUBLE"), _src("NARROWER", "NUMBER", 20, 6)],
        [_tgt("ROUNDED", "decimal", 0), _tgt("BARE_NARROW", "decimal", 0), _tgt("BARE_STD", "decimal", 18),
         _tgt("FLOATY", "double"), _tgt("NARROWER", "decimal", 2)],
        source_table="s", target_table="t", where_source="1 = 1", where_target="1 = 1",
        numeric_profile={"columns": {"ROUNDED": {"rounding_accepted": True}}},
    )
    assert plan.sums == ["BARE_STD"]
    no_sums = cmp.build_plan([_src("BARE_STD", "NUMBER")], [_tgt("BARE_STD", "decimal", 18)],
                             source_table="s", target_table="t", where_source="1 = 1", where_target="1 = 1",
                             with_sums=False)
    assert no_sums.sums == []


def test_compare_counts_exact_sums_within_tolerance():
    plan = cmp.build_plan([_src("A", "NUMBER")], [_tgt("A", "decimal", 18)],
                          source_table="s", target_table="t", where_source="1 = 1", where_target="1 = 1")
    assert plan.labels == [("A", "count"), ("A", "sum")]
    ok = cmp.compare(plan, [10, 10, "12.000049"], [10, 10, "12.00000000000000000"])
    assert ok["match"] and ok["diff"] == []
    bad = cmp.compare(plan, [10, 9, "12"], [10, 0, None])
    assert not bad["match"] and [d["column"] for d in bad["diff"]] == ["A", "A"]
    rows = cmp.compare(plan, [10, 9, None], [11, 9, None])
    assert not rows["match"] and rows["diff"] == []


def _table(**kw):
    base = dict(id=uuid4(), pipeline_id=uuid4(), pipeline_name="P", ordinal=0, source_schema="S", source_table="T",
                sink_table="BI_T", sync_mode="incremental", period_column="DAY_KEY", period_kind="yyyymmdd",
                numeric_profile=None, next_run_at=None, source_connection_id=uuid4(), steps=None,
                check_connection_id=None)
    base.update(kw)
    return AuditedTable(**base)


def test_loaded_periods_from_windows_and_full_loads():
    finished = datetime(2026, 10, 25, 10, 0, tzinfo=timezone.utc)
    t = _table()
    win = {"mode": "incremental", "lo": "20261023", "hi": "20261024",
           "completed_at": "2026-10-25T09:45:10.235996+00:00"}
    got = loaded_periods(t, win, finished)
    assert [p for p, _ in got] == ["20261023", "20261024"]
    assert got[0][1] == datetime(2026, 10, 25, 9, 45, 10, 235996, tzinfo=timezone.utc)
    assert loaded_periods(t, {"mode": "full"}, finished) == []
    assert loaded_periods(_table(sync_mode="full_load"), None, finished) == [(FULL_TABLE, finished)]


def test_source_versions_follow_the_check_steps():
    steps = check_steps(SBRP_CHECK)
    rows = [
        ("M_EXECUTE_PARLELL_BY_TEMPLATE", "M_EXECUTE_PARLELL_BY_TEMPLATE#INSERT_DWB_PROD_SBRP", 20261023,
         datetime(2026, 10, 24, 19, 22), 0),
        # Another task of the same generic processor must not move the version.
        ("M_EXECUTE_PARLELL_BY_TEMPLATE", "M_EXECUTE_PARLELL_BY_TEMPLATE#INSERT DWB_ACCT_PROD_SBRP_MO", 20261023,
         datetime(2026, 10, 24, 23, 59), 0),
        ("M_MERGE_PROD_SBRP_ACCS_HIST", "ETL_LOADING_DWB_PROD_SBRP#DB_ACCS_MTHD_HIST", 20261023,
         datetime(2026, 10, 24, 19, 31), 0),
        ("M_MERGE_PROD_SBRP_ACCS_HIST", "ETL_LOADING_DWB_PROD_SBRP#DB_ACCS_MTHD_HIST", 20261024, None, 1),
    ]
    got = source_versions(steps, rows, ZoneInfo("Asia/Ho_Chi_Minh"))
    assert got["20261023"] == (datetime(2026, 10, 24, 12, 31, tzinfo=timezone.utc), False)
    assert got["20261024"] == (None, True)


def test_repair_hours_wrap_midnight_and_empty_means_any():
    assert [h for h in range(24) if repair_hours_open(h, "22-6")] == [0, 1, 2, 3, 4, 5, 22, 23]
    assert [h for h in range(24) if repair_hours_open(h, "1-4")] == [1, 2, 3]
    assert all(repair_hours_open(h, "") for h in range(24))


class _LogOracle:
    def __init__(self, calls: list, fail: bool = False):
        self.calls, self.fail = calls, fail

    async def query(self, sql, binds):
        self.calls.append(sql)
        if self.fail:
            raise RuntimeError("ORA-00028: your session has been killed")
        return []

    def close(self):
        pass


def _log_tables(monkeypatch, *, fail: bool = False):
    from app.modules.period_audit import service

    calls: list = []

    async def oracle_for(_session, _conn_id):
        return _LogOracle(calls, fail)

    monkeypatch.setattr(service, "_oracle_for", oracle_for)
    conn = uuid4()
    tables = [_table(steps=check_steps(ACCS_CHECK), check_connection_id=conn),
              _table(steps=check_steps(ACCS_CHECK), check_connection_id=conn)]
    return service, tables, calls


def _hours_without_now() -> str:
    hour = datetime.now(ZoneInfo("Asia/Ho_Chi_Minh")).hour
    return f"{(hour + 1) % 24}-{(hour + 2) % 24}"


async def test_the_source_log_is_not_read_outside_the_repair_hours(monkeypatch):
    """05/11/2026: read every 10 minutes all day, ~290 queries a day on BI."""
    from app.core.config import settings

    service, tables, calls = _log_tables(monkeypatch)
    monkeypatch.setattr(settings, "APP_TIMEZONE", "Asia/Ho_Chi_Minh")
    monkeypatch.setattr(settings, "PERIOD_AUDIT_REPAIR_HOURS", _hours_without_now())
    assert await service.record_source_versions(None, tables) == 0
    assert calls == []


async def test_the_source_log_is_read_once_per_interval_for_all_its_tables(monkeypatch, _no_live_redis):
    from app.core.config import settings

    service, tables, calls = _log_tables(monkeypatch)
    monkeypatch.setattr(settings, "PERIOD_AUDIT_REPAIR_HOURS", "")
    await service.record_source_versions(None, tables)
    await service.record_source_versions(None, tables)
    # One query for both tables of the log, and none on the next tick.
    assert len(calls) == 1
    _no_live_redis.clear()  # the interval has passed
    await service.record_source_versions(None, tables)
    assert len(calls) == 2


async def test_a_source_log_read_that_fails_is_not_retried_every_tick(monkeypatch, _no_live_redis):
    from app.core.config import settings

    service, tables, calls = _log_tables(monkeypatch, fail=True)
    monkeypatch.setattr(settings, "PERIOD_AUDIT_REPAIR_HOURS", "")
    assert await service.record_source_versions(None, tables) == 0
    assert await service.record_source_versions(None, tables) == 0
    assert len(calls) == 1
    assert any(key.startswith("period_audit:source_log_read:") for key in _no_live_redis)
