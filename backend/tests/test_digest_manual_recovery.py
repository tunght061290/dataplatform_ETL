"""The daily report after a sink incident.

1. A failed automatic run that an operator re-ran by hand counts as recovered,
   and the report says who ran it again. Jobs caught up by hand otherwise
   stayed "failed" all day and the day never closed.
2. A table the scheduler leaves to a later occurrence of the same slice (a
   monthly slice loaded on any of several evenings) is not owed on the
   earlier evenings; the cycle's last evening still owes it.
"""
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest

from app.services.etl_daily_jobs import build_daily_jobs
from app.services.etl_digest_collector import normalize_digest_snapshot

VN = ZoneInfo("Asia/Ho_Chi_Minh")


# ─── The jobs view ──────────────────────────────────────────────────────
NOW = datetime(2026, 10, 28, 7, 30, tzinfo=VN)


def pipe(**changes):
    return {"id": "p1", "name": "DAILY_JOB", "schedule_type": "cron", "cron_expression": "0 1 * * *",
            "status": "active", "pipeline_type": "batch", "table_ids": ["a", "b"],
            "required_checks": ["reconciliation"], **changes}


def table(key="a", **changes):
    return {"table_id": key, "status": "success", "published": True,
            "checks": {"reconciliation": "MATCH"}, **changes}


def run(**changes):
    return {"id": "r1", "pipeline_id": "p1", "status": "success", "triggered_by": "schedule",
            "scheduled_occurrence": "2026-10-28T01:00:00+07:00", "run_date": "2026-10-28",
            "created_at": "2026-10-28T01:01:00+07:00", "table_results": [table("a"), table("b")], **changes}


def build(pipelines=None, runs=None, **changes):
    return build_daily_jobs(pipelines=[pipe()] if pipelines is None else pipelines,
                            runs=[] if runs is None else runs, now=changes.pop("now", NOW),
                            observed_at=changes.pop("observed_at", NOW), **changes)


def test_a_failed_run_re_run_by_hand_is_recovered_and_says_who_ran_it():
    parent = run(status="failed", table_results=[table("a"), table("b", status="failed", published=False)])
    again = run(id="r2", triggered_by="manual", parent_run_id="r1", scheduled_occurrence=None,
                created_at="2026-10-28T03:00:00+07:00", table_results=[table("b")])
    result = build(runs=[parent, again])
    job = result["jobs"][0]
    assert job["state"] == "ready" and job["recovered"] and job["recovered_by"] == "manual"
    assert result["summary"]["all_complete"]


def test_an_automatic_recovery_is_marked_as_such():
    parent = run(status="partial_success", table_results=[table("a"), table("b", status="failed")])
    retry = run(id="r2", triggered_by="auto_retry", parent_run_id="r1", scheduled_occurrence=None,
                created_at="2026-10-28T02:00:00+07:00", table_results=[table("b")])
    job = build(runs=[parent, retry])["jobs"][0]
    assert job["recovered"] and job["recovered_by"] == "auto"
    assert build(runs=[run()])["jobs"][0]["recovered_by"] is None


@pytest.mark.parametrize("parent_changes", [
    {"triggered_by": "manual", "scheduled_occurrence": None},  # a manual run's own re-run
    {"run_date": "2026-10-27", "scheduled_occurrence": "2026-10-27T01:00:00+07:00"},  # yesterday's
])
def test_a_manual_re_run_counts_only_for_its_scheduled_parent_of_the_day(parent_changes):
    parent = run(status="failed", table_results=[table("b", status="failed")], **parent_changes)
    again = run(id="r2", triggered_by="manual", parent_run_id="r1", scheduled_occurrence=None,
                created_at="2026-10-28T03:00:00+07:00")
    assert build(runs=[parent, again])["summary"]["ready"] == 0


def test_a_manual_re_run_with_a_history_range_does_not_count():
    parent = run(status="failed", table_results=[table("b", status="failed")])
    again = run(id="r2", triggered_by="manual", parent_run_id="r1", scheduled_occurrence=None, is_backfill=True,
                created_at="2026-10-28T03:00:00+07:00")
    assert build(runs=[parent, again])["summary"]["ready"] == 0


def test_a_manual_re_run_of_the_failed_runs_own_slice_recovers_an_incremental_job():
    parent = run(status="failed", table_results=[table("a"), table("b", status="failed", published=False)])
    again = run(id="r2", triggered_by="manual", parent_run_id="r1", scheduled_occurrence=None, is_backfill=True,
                backfill_is_retry_slice=True, created_at="2026-10-28T03:00:00+07:00", table_results=[table("b")],
                metadata={"trigger_request": {"backfill_tables": [{"table_id": "b"}]}})
    job = build(runs=[parent, again])["jobs"][0]
    assert job["state"] == "ready" and job["recovered_by"] == "manual"


# A table that loads last month's slice, every evening of the month, once its
# source says the month is closed.
MONTHLY = {"sync_mode": "incremental", "watermark_initial": "{{ to_yyyymm(run_date_offset(months=-1)) }}",
           "watermark_value_kind": "yyyymm"}


def evening(day, **info):
    at = f"2026-10-{day:02d}T22:55:00+07:00"
    configured = pipe(cron_expression="55 22 * * *", table_ids=["a", "m"],
                      cycle_tables={"m": {**MONTHLY, **info}})
    # The scheduler runs only the tables it found ready (`scheduled_readiness.table_ids`).
    done = run(scheduled_occurrence=at, run_date=f"2026-10-{day:02d}", created_at=at, table_ids=["a"],
               table_results=[table("a")])
    now = datetime(2026, 10, day, 23, 30, tzinfo=VN)
    return build(pipelines=[configured], runs=[done], now=now, observed_at=now)


def test_a_slice_a_later_evening_still_loads_is_left_to_it():
    result = evening(28)
    job = result["jobs"][0]
    assert job["state"] == "ready" and result["summary"]["all_complete"]
    monthly = next(t for t in job["tables"] if t["table_id"] == "m")
    assert monthly["settled_in_cycle"] and monthly["reason"].startswith("lát cắt này còn được nạp")


def test_the_last_evening_of_the_cycle_still_owes_the_slice():
    assert evening(31)["jobs"][0]["state"] != "ready"


def test_a_daily_slice_is_owed_every_evening():
    daily = {"watermark_initial": "{{ to_yyyymmdd(run_date_offset(days=-1)) }}", "watermark_value_kind": "yyyymmdd"}
    assert evening(28, **daily)["jobs"][0]["state"] != "ready"
    assert evening(28, sync_mode="full_load")["jobs"][0]["state"] != "ready"


def test_a_table_the_run_took_on_is_judged_by_its_result_not_the_cycle():
    at = "2026-10-28T22:55:00+07:00"
    configured = pipe(cron_expression="55 22 * * *", table_ids=["a", "m"], cycle_tables={"m": MONTHLY})
    failed = run(scheduled_occurrence=at, created_at=at, status="partial_success",
                 table_results=[table("a"), table("m", status="failed", published=False)])
    now = datetime(2026, 10, 28, 23, 30, tzinfo=VN)
    assert build(pipelines=[configured], runs=[failed], now=now, observed_at=now)["jobs"][0]["state"] != "ready"


def test_a_table_without_a_cycle_entry_is_still_owed():
    configured = pipe(cron_expression="55 22 * * *", table_ids=["a", "m"])
    at = "2026-10-28T22:55:00+07:00"
    done = run(scheduled_occurrence=at, created_at=at, table_ids=["a"], table_results=[table("a")])
    now = datetime(2026, 10, 28, 23, 30, tzinfo=VN)
    assert build(pipelines=[configured], runs=[done], now=now, observed_at=now)["jobs"][0]["state"] != "ready"


# ─── The collector ──────────────────────────────────────────────────────
C_NOW = datetime(2026, 10, 27, 7, 30, tzinfo=VN)
START = C_NOW - timedelta(days=1)
CHECKS = [{"id": "018dd17e-5b34-433a-a9c5-877750b916d6", "pipeline_id": "p", "pipeline_table_id": None,
           "enabled": True, "name": "Cờ nguồn T-1", "connection_name": "SRC"},
          {"id": "off", "pipeline_id": "p", "pipeline_table_id": None, "enabled": False,
           "name": "Cờ cũ", "connection_name": "SRC"}]
MONTHLY_INITIAL = "{{ to_yyyymm(run_date_offset(months=-1)) }}"
DAY_BEFORE = "{{ to_yyyymmdd(run_date_offset(days=-1)) }}"


def _pipeline(**values):
    return {"id": "p", "name": "Daily", "status": "active", "schedule_type": "cron",
            "cron_expression": "0 1 * * *", "pipeline_type": "batch", "reconciliation_enabled": True,
            "created_at": START - timedelta(days=30), **values}


def _table(tid="t", **values):
    return {"id": tid, "pipeline_id": "p", "source_schema": "SRC", "source_table": tid.upper(),
            "sink_table": tid.upper(), "ordinal": 0, "sync_mode": "full_load", "sink_version": 1,
            "created_at": START - timedelta(days=30), **values}


def _run(**values):
    return {"id": "r", "pipeline_id": "p", "status": "success", "triggered_by": "schedule",
            "created_at": C_NOW - timedelta(hours=6), "finished_at": C_NOW - timedelta(hours=5),
            "run_metadata": {"scheduled_occurrence": "2026-10-27T01:00:00+07:00"}, **values}


def _tr(tid="t", **values):
    return {"id": "tr", "pipeline_table_id": tid, "run_id": "r", "status": "success",
            "source_schema": "SRC", "source_table": tid.upper(), "sink_table": tid.upper(), **values}


def _collect(*, pipelines=None, tables=None, runs=None, table_runs=None, **values):
    return normalize_digest_snapshot(pipelines or [_pipeline()], tables if tables is not None else [_table()],
        runs if runs is not None else [_run()], table_runs if table_runs is not None else [_tr()],
        window_start=START, window_end=C_NOW, now=C_NOW, **values)


def test_a_table_with_a_start_condition_carries_what_the_cycle_rule_reads():
    tables = [_table("t"), _table("m", sync_mode="incremental", watermark_initial=MONTHLY_INITIAL,
                                  watermark_value_kind="yyyymm")]
    own = {"id": "c-m", "pipeline_id": "p", "pipeline_table_id": "m", "enabled": True,
           "name": "Cờ tháng", "connection_name": "SRC"}
    snapshot = _collect(pipelines=[_pipeline(sync_mode="full_load")], tables=tables, readiness_checks=[own])
    cycle = snapshot["pipelines"][0]["cycle_tables"]
    assert list(cycle) == ["m"]  # a table without a start condition of its own or the pipeline's is not gated
    assert cycle["m"] == {"sync_mode": "incremental", "watermark_initial": MONTHLY_INITIAL,
                          "watermark_value_kind": "yyyymm"}


def test_a_pipeline_wide_start_condition_gates_every_table_and_a_disabled_one_none():
    gated = _collect(tables=[_table("t"), _table("u")], readiness_checks=CHECKS)["pipelines"][0]["cycle_tables"]
    assert set(gated) == {"t", "u"} and gated["t"]["sync_mode"] == "full_load"
    assert "cycle_tables" not in _collect(readiness_checks=[CHECKS[1]])["pipelines"][0]
    assert "cycle_tables" not in _collect()["pipelines"][0]


def _catch_up(entries, **request):
    return _run(id="again", triggered_by="manual", parent_run_id="r", run_metadata={"trigger_request": {
        "reason": "Chạy bù sau sự cố; bảng lỗi của run #151", "backfill_tables": entries, **request}})


def test_a_manual_re_run_of_exactly_the_failed_runs_slice_is_not_a_history_reload():
    tables = [_table(sync_mode="incremental", watermark_initial=DAY_BEFORE, watermark_value_kind="yyyymmdd")]
    same = [{"table_id": "t", "backfill_from": "20261026", "backfill_to": "20261026"}]
    normalized = _collect(tables=tables, runs=[_run(status="failed"), _catch_up(same)])["runs"][1]
    assert normalized["is_backfill"] is True and normalized["backfill_is_retry_slice"] is True
    assert "scope" not in normalized


@pytest.mark.parametrize("entries,request_extra,table_extra", [
    ([{"table_id": "t", "backfill_from": "20261020", "backfill_to": "20261026"}], {}, {}),  # a wider range
    ([{"table_id": "t", "backfill_from": "20261026", "backfill_to": "20261026"}], {"backfill_from": "2026-10-20"}, {}),
    ([{"table_id": "x", "backfill_from": "20261026", "backfill_to": "20261026"}], {}, {}),  # not this pipeline's table
    ([{"table_id": "t", "backfill_from": "20261026", "backfill_to": "20261026"}], {}, {"watermark_initial": "20261026"}),
])
def test_any_other_manual_range_stays_a_history_reload(entries, request_extra, table_extra):
    tables = [_table(**{"sync_mode": "incremental", "watermark_initial": DAY_BEFORE,
                        "watermark_value_kind": "yyyymmdd", **table_extra})]
    normalized = _collect(tables=tables, runs=[_run(status="failed"), _catch_up(entries, **request_extra)])["runs"][1]
    assert normalized["backfill_is_retry_slice"] is False and normalized["scope"] == "backfill"


def test_a_manual_re_run_of_a_manual_run_is_not_the_schedules_slice():
    tables = [_table(sync_mode="incremental", watermark_initial=DAY_BEFORE, watermark_value_kind="yyyymmdd")]
    same = [{"table_id": "t", "backfill_from": "20261026", "backfill_to": "20261026"}]
    normalized = _collect(tables=tables, runs=[_run(triggered_by="manual"), _catch_up(same)])["runs"][1]
    assert normalized["backfill_is_retry_slice"] is False


def _report_module():
    import importlib.util
    import pathlib

    path = pathlib.Path(__file__).resolve().parents[2] / "deploy" / "digest" / "etl_telegram_digest.py"
    if not path.exists():
        pytest.skip("the digest script is not in this checkout")
    spec = importlib.util.spec_from_file_location("etl_telegram_digest", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("recovered_by, heading, line", [
    ("manual", "ĐÃ PHỤC HỒI", "lần đầu lỗi, đã chạy lại tay thành công"),
    ("auto", "ĐÃ TỰ PHỤC HỒI", "lần đầu lỗi, đã tự chạy lại thành công"),
])
def test_the_report_says_who_ran_a_failed_job_again(recovered_by, heading, line):
    report = _report_module()
    job = {"pipeline_id": "p1", "pipeline_name": "DAILY_JOB", "state": "ready", "recovered": True,
           "recovered_by": recovered_by}
    snapshot = {"coverage": {"fresh": True}, "summary": {"total_jobs": 1, "ready": 1}, "jobs": [job]}
    now = datetime(2026, 10, 28, 9, 0, tzinfo=VN)
    text = report.format_report({"ETL": snapshot}, now.date(), now)
    text = text if isinstance(text, str) else "\n".join(text)
    assert heading in text.splitlines()
    assert f"• DAILY_JOB: {line}" in text
