"""The hourly flag audit finds what was wrong on 01-03/11/2026, and says it once."""
from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone

import pytest

from app.queue.tasks import sync_flag as task
from orchestration.assets import _sync_flag_audit as audit

UTC = timezone.utc
PIPE = {"id": "p-1", "name": "BSS_MONTHLY_FULLLOAD", "cron_expression": "0 18 1,2,10 * *",
        "created_at": datetime(2026, 9, 1, tzinfo=UTC), "updated_at": datetime(2026, 10, 28, 2, 19, tzinfo=UTC),
        "has_checks": False}
SINCE = datetime(2026, 10, 26, tzinfo=UTC)
NOW = datetime(2026, 11, 3, 3, 30, tzinfo=UTC)


def _run(number, trigger, status="failed", occurrence=None, **kw):
    meta = kw.pop("metadata", {})
    if occurrence:
        meta["scheduled_occurrence"] = occurrence
    row = {"id": f"r-{number}", "pipeline_id": "p-1", "run_number": number, "triggered_by": trigger,
           "status": status, "metadata": json.dumps(meta), "created_at": datetime(2026, 11, 1, 11, tzinfo=UTC),
           "finished_at": datetime(2026, 11, 1, 13, tzinfo=UTC), "pipeline_name": "BSS_MONTHLY_FULLLOAD",
           "has_tables": False}
    row.update(kw)
    return row


def test_an_occurrence_the_scheduler_never_created_is_found():
    runs = [
        _run(34, "reconcile", occurrence="2026-11-01T11:00:00+00:00"),
        _run(38, "schedule", "success", occurrence="2026-11-02T11:00:00+00:00"),
    ]
    found = audit.lost_occurrences([PIPE], runs, SINCE, NOW)
    assert [f.key for f in found] == ["lost:p-1:2026-11-01T11:00:00+00:00"]
    assert "01/11 18:00" in found[0].text and "#34 failed" in found[0].text


def test_a_run_from_before_occurrences_were_recorded_still_counts():
    """Before 27/10 a scheduled run kept only its key, naming the next time;
    BI_DAILY_FULLLOAD_FLAG 26/10 09:30 was held by its start condition to 14:56."""
    pipe = {**PIPE, "cron_expression": "30 9 * * *", "updated_at": datetime(2026, 10, 22, tzinfo=UTC)}
    held = _run(11, "schedule", "success", created_at=datetime(2026, 10, 26, 7, 56, tzinfo=UTC),
                metadata={"scheduler_run_key": "pipeline-cron-p-1-2026-10-27T02:30:00+00:00"})
    on_time = _run(12, "schedule", "success", created_at=datetime(2026, 10, 27, 2, 31, tzinfo=UTC))
    found = audit.lost_occurrences([pipe], [held, on_time], SINCE, datetime(2026, 10, 27, 12, tzinfo=UTC))
    assert found == []


def test_an_occurrence_still_held_by_its_start_condition_is_not_lost():
    found = audit.lost_occurrences([{**PIPE, "has_checks": True}], [], SINCE,
                                   datetime(2026, 11, 1, 15, tzinfo=UTC))
    assert found == []


def test_an_occurrence_before_the_pipeline_last_changed_is_not_judged():
    found = audit.lost_occurrences([{**PIPE, "updated_at": datetime(2026, 11, 2, 12, tzinfo=UTC)}], [], SINCE, NOW)
    assert found == []


def _flag(**kw):
    row = {"TARGET_TABLE": "T", "DATA_DATE": date(2026, 11, 1), "PIPELINE_NAME": "BSS_MONTHLY_FULLLOAD",
           "FLAG_DONE": 0, "STATUS": "PENDING", "ATTEMPTS": 0, "EXPECTED_START": datetime(2026, 11, 1, 18),
           "LAST_RUN_ID": None, "DONE_RUN_ID": None, "SOURCE_COUNT": None, "TARGET_COUNT": None,
           "COUNT_MATCH": None, "LAST_END_TIME": None, "UPDATED_AT": datetime(2026, 11, 3, 9)}
    row.update(kw)
    return row


LOCAL_NOW = datetime(2026, 11, 3, 10, 30)


def test_a_past_day_nothing_attempted_is_found():
    found = audit.flag_findings([_flag()], {}, LOCAL_NOW, {"BSS_MONTHLY_FULLLOAD": False})
    assert [f.kind for f in found] == ["Quá giờ mà chưa có lượt nạp"]
    # Within the hold of its start condition it is only waiting.
    early = datetime(2026, 11, 1, 23)
    assert audit.flag_findings([_flag()], {}, early, {"BSS_MONTHLY_FULLLOAD": True}) == []


def test_a_scheduled_run_still_waiting_for_the_source_is_an_attempt():
    """04/11/2026 19:47: the 19:00 run waited for the 18:00 load's BSS readers, no table run yet."""
    flag = _flag(DATA_DATE=date(2026, 11, 4), EXPECTED_START=datetime(2026, 11, 4, 19))
    now = datetime(2026, 11, 4, 19, 47)
    queued = {"r-9": {"status": "queued", "pipeline_name": "BSS_MONTHLY_FULLLOAD",
                      "created_at": datetime(2026, 11, 4, 12, 0, 3, tzinfo=UTC)}}
    assert audit.flag_findings([flag], queued, now, {"BSS_MONTHLY_FULLLOAD": False}) == []
    # Once it has ended without loading anything, the flag is judged again.
    ended = {"r-9": {**queued["r-9"], "status": "failed"}}
    found = audit.flag_findings([flag], ended, now, {"BSS_MONTHLY_FULLLOAD": False})
    assert [f.kind for f in found] == ["Quá giờ mà chưa có lượt nạp"]


def test_a_flag_still_running_after_its_run_ended_is_found():
    runs = {"r-1": {"run_number": 5, "status": "failed", "finished_at": datetime(2026, 11, 3, 1, tzinfo=UTC)}}
    found = audit.flag_findings([_flag(STATUS="RUNNING", ATTEMPTS=1, LAST_RUN_ID="r-1")], runs, LOCAL_NOW, {})
    assert [f.kind for f in found] == ["Cờ vẫn báo đang chạy"]


@pytest.mark.parametrize("bad, said", [
    ({"SOURCE_COUNT": 0, "TARGET_COUNT": 0}, "0 dòng"),
    ({"SOURCE_COUNT": 10, "TARGET_COUNT": 9}, "nguồn 10 ≠ đích 9"),
    ({"COUNT_MATCH": 0}, "chưa khớp"),
    ({"DONE_RUN_ID": None}, "không có run đạt"),
])
def test_a_done_flag_that_cannot_be_right_is_found(bad, said):
    row = _flag(FLAG_DONE=1, STATUS="SUCCESS", ATTEMPTS=1, DONE_RUN_ID="r-1", COUNT_MATCH=1,
                SOURCE_COUNT=10, TARGET_COUNT=10)
    row.update(bad)
    found = audit.flag_findings([row], {}, LOCAL_NOW, {})
    assert len(found) == 1 and said in found[0].text


def test_a_good_done_flag_says_nothing():
    row = _flag(FLAG_DONE=1, STATUS="SUCCESS", ATTEMPTS=1, DONE_RUN_ID="r-1", COUNT_MATCH=1,
                SOURCE_COUNT=10, TARGET_COUNT=10)
    assert audit.flag_findings([row], {}, LOCAL_NOW, {}) == []


def test_two_stores_that_disagree_are_found_but_not_mid_write():
    cutoff = LOCAL_NOW - audit.SETTLE
    a = [_flag(TARGET_TABLE="A"), _flag(TARGET_TABLE="B", STATUS="FAILED", ATTEMPTS=1),
         _flag(TARGET_TABLE="C", STATUS="RUNNING", ATTEMPTS=1), _flag(TARGET_TABLE="D")]
    b = [_flag(TARGET_TABLE="A"), _flag(TARGET_TABLE="B", STATUS="FAILED", ATTEMPTS=2),
         _flag(TARGET_TABLE="C", STATUS="SUCCESS", ATTEMPTS=1)]
    found = audit.store_findings("DB61", a, b, cutoff)
    assert sorted(f.text for f in found) == ["B ngày 01/11 lệch cột ATTEMPTS", "D ngày 01/11 chỉ có ở bản chính"]
    # Oracle hands back DATE as datetime and NUMBER as float.
    same = audit.store_findings("DB61", [_flag(ATTEMPTS=3)],
                                [_flag(DATA_DATE=datetime(2026, 11, 1), ATTEMPTS=3.0)], cutoff)
    assert same == []


def test_an_ended_automatic_run_missing_from_the_history_is_found():
    owed = {"BSS_MONTHLY_FULLLOAD": {date(2026, 11, 1)}}
    days = {"r-34": date(2026, 11, 1), "r-35": date(2026, 11, 1), "r-37": date(2026, 11, 2)}
    runs = [_run(34, "reconcile"), _run(35, "reconcile"), _run(37, "manual", "success"),
            _run(40, "schedule", "success", id="r-40")]
    found = audit.unrecorded_runs(runs, {"r-35"}, owed, days, NOW)
    assert [f.key for f in found] == ["unrecorded:r-34"]


@pytest.mark.asyncio
async def test_a_finding_is_reported_once():
    class _Redis:
        def __init__(self):
            self.keys = set()

        async def set(self, key, value, ex=None, nx=False):
            if nx and key in self.keys:
                return None
            self.keys.add(key)
            return True

    redis = _Redis()
    first = [audit.Finding("lost:a", "Lượt lịch không được tạo", "x")]
    assert await task._new_findings(redis, first) == first
    again = first + [audit.Finding("done:b", "Cờ đạt sai", "y")]
    assert [f.key for f in await task._new_findings(redis, again)] == ["done:b"]


@pytest.mark.asyncio
async def test_the_audit_alerts_only_on_what_is_new(monkeypatch):
    found = [audit.Finding("lost:a", "Lượt lịch không được tạo", "BSS 01/11 18:00")]
    sent = []

    async def run_audit(**kw):
        return {"findings": list(found), "flags": 1}

    async def alert(items):
        sent.append([f.key for f in items])

    import orchestration.assets._sync_flag_audit as module
    monkeypatch.setattr(module, "run_audit", run_audit)
    monkeypatch.setattr(task, "_audit_alert", alert)

    class _Redis:
        keys: set = set()

        async def set(self, key, value, ex=None, nx=False):
            if key in self.keys:
                return None
            self.keys.add(key)
            return True

    ctx = {"redis": _Redis()}
    assert (await task.sync_flag_audit(ctx))["new"] == 1
    assert (await task.sync_flag_audit(ctx))["new"] == 0
    assert sent == [["lost:a"]]


def test_the_message_groups_findings_by_kind():
    body = task._audit_body([
        audit.Finding("a", "Cờ đạt sai", "T1"), audit.Finding("b", "Lượt lịch không được tạo", "P1"),
        audit.Finding("c", "Cờ đạt sai", "T2"),
    ])
    assert body.splitlines() == ["• Cờ đạt sai (2):", "   – T1", "   – T2",
                                 "• Lượt lịch không được tạo (1):", "   – P1"]


# ─── 12/11/2026: the alerts of every morning were the audit's own ────────────
# BI pipelines at 00:00 wait up to 1430' for their source (06/11); judged by the
# default 540', their held runs were reported as never created at 09:47 daily.
BI_FLAG = {"id": "p-bi", "name": "BI_DAILY_FULLLOAD_FLAG", "cron_expression": "0 0 * * *",
           "created_at": datetime(2026, 9, 1, tzinfo=UTC), "updated_at": datetime(2026, 11, 6, 13, 6, tzinfo=UTC),
           "has_checks": True, "wait_minutes": 1430}
# 12/11 00:00 VN = 11/11 17:00 UTC; 09:47 VN = 02:47 UTC.
MORNING = datetime(2026, 11, 12, 2, 47, tzinfo=UTC)


def test_an_occurrence_held_within_the_pipelines_own_wait_is_not_lost():
    since = datetime(2026, 11, 11, 17, tzinfo=UTC) - timedelta(minutes=1)
    assert audit.lost_occurrences([BI_FLAG], [], since, MORNING) == []
    # The default wait would have said it was lost: the alert of every morning.
    default = {**BI_FLAG, "wait_minutes": None}
    assert [f.key for f in audit.lost_occurrences([default], [], since, MORNING)] == [
        "lost:p-bi:2026-11-11T17:00:00+00:00"]
    # Past its own wait and still no run: lost.
    late = datetime(2026, 11, 12, 17, 31, tzinfo=UTC)
    assert len(audit.lost_occurrences([BI_FLAG], [], since, late)) == 1


def test_a_table_held_within_its_pipelines_own_wait_is_not_overdue():
    flag = _flag(TARGET_TABLE="BI_OCDM_SYS_DWB_ACCT_ACTVTN_BH", DATA_DATE=date(2026, 11, 12),
                 PIPELINE_NAME="BI_DAILY_FULLLOAD_FLAG", EXPECTED_START=datetime(2026, 11, 12, 0, 0))
    morning = datetime(2026, 11, 12, 9, 47)
    checks = {"BI_DAILY_FULLLOAD_FLAG": True}
    assert audit.flag_findings([flag], {}, morning, checks, waits={"BI_DAILY_FULLLOAD_FLAG": 1430}) == []
    assert [f.kind for f in audit.flag_findings([flag], {}, morning, checks)] == ["Quá giờ mà chưa có lượt nạp"]
    next_day = datetime(2026, 11, 13, 0, 21)
    assert len(audit.flag_findings([flag], {}, next_day, checks, waits={"BI_DAILY_FULLLOAD_FLAG": 1430})) == 1


MONTHLY = "{{ to_yyyymm(run_date_offset(months=-1)) }}"


def _table(name, *, sync_mode="incremental", initial=MONTHLY, check=True, pipeline="p-m",
           pipeline_name="BI_MONTHLY_INCREMENTAL", cron="0 19 9-15 * *"):
    return {"pipeline_id": pipeline, "pipeline_name": pipeline_name, "cron_expression": cron,
            "sink_table": name, "sync_mode": sync_mode, "watermark_initial": initial, "has_check": check}


def test_a_monthly_slice_left_to_a_later_evening_is_not_overdue():
    """BI_MONTHLY_INCREMENTAL 9-15 loads last month each evening; a source not
    ready on the 9th is left to the 10th (06/11/2026), not a load that failed to start."""
    tables = [_table("HVC_MO_V3"), _table("NO_CHECK", check=False),
              _table("DAILY", initial="{{ T-1 }}", cron="0 0 * * *")]
    flags = [_flag(TARGET_TABLE=t, DATA_DATE=date(2026, 11, 9), PIPELINE_NAME="BI_MONTHLY_INCREMENTAL",
                   EXPECTED_START=datetime(2026, 11, 9, 19)) for t in ("HVC_MO_V3", "NO_CHECK", "DAILY")]
    flags.append(_flag(TARGET_TABLE="HVC_MO_V3", DATA_DATE=date(2026, 11, 15), PIPELINE_NAME="BI_MONTHLY_INCREMENTAL",
                       EXPECTED_START=datetime(2026, 11, 15, 19)))
    flags.append(_flag(TARGET_TABLE="HVC_MO_V3", DATA_DATE=date(2026, 11, 10), PIPELINE_NAME="BI_MONTHLY_INCREMENTAL",
                       EXPECTED_START=datetime(2026, 11, 10, 19), ATTEMPTS=1, STATUS="FAILED"))
    shared = audit.shared_days(flags, tables)
    # The 15th is the last evening: the gate says the slice was missed itself.
    assert shared == {("HVC_MO_V3", date(2026, 11, 9)), ("HVC_MO_V3", date(2026, 11, 15))}
    found = audit.flag_findings(flags, {}, datetime(2026, 11, 16, 9), {"BI_MONTHLY_INCREMENTAL": True}, shared=shared)
    assert sorted(f.text.split()[0] for f in found) == ["DAILY", "NO_CHECK"]


def test_an_occurrence_whose_every_table_may_wait_is_not_lost():
    pipe = {**PIPE, "id": "p-m", "name": "BI_MONTHLY_INCREMENTAL", "cron_expression": "0 19 9-15 * *",
            "has_checks": True, "updated_at": datetime(2026, 11, 6, tzinfo=UTC)}
    since = datetime(2026, 11, 8, tzinfo=UTC)
    now = datetime(2026, 11, 10, 12, tzinfo=UTC)
    deferrable = audit.deferrable_occurrences([_table("A"), _table("B")])
    assert audit.lost_occurrences([pipe], [], since, now, deferrable=deferrable) == []
    # A full load among them always runs: no run at all is lost.
    with_full = audit.deferrable_occurrences([_table("A"), _table("FULL", sync_mode="full_load", initial=None)])
    assert len(audit.lost_occurrences([pipe], [], since, now, deferrable=with_full)) == 1


def test_a_run_of_tables_no_schedule_owes_that_day_is_not_unrecorded():
    """BSS_DAILY_FULLLOAD_QLSC_VIEWS #161 (09/11/2026): an automatic retry of a run by
    hand of a table added after the day's 04:00 — its pipeline's other tables were owed."""
    owed = {"BSS_MONTHLY_FULLLOAD": {date(2026, 11, 1)}}
    owed_tables = {("OLD_T", date(2026, 11, 1))}
    days = {"r-1": date(2026, 11, 1), "r-2": date(2026, 11, 1), "r-3": date(2026, 11, 1)}
    runs = [_run(1, "auto_retry", "success", has_tables=True, sink_tables=["NEW_T"]),
            _run(2, "auto_retry", "success", has_tables=True, sink_tables=["OLD_T"]),
            _run(3, "schedule", "failed")]
    found = audit.unrecorded_runs(runs, set(), owed, days, NOW, owed_tables=owed_tables)
    assert [f.key for f in found] == ["unrecorded:r-2", "unrecorded:r-3"]


def test_json_null_is_no_snapshot_in_the_flag_sql():
    """BI_DAILY_INCREMENTAL_DNA_DAY_T1 (06/11/2026) held snapshot_config JSON null: `IS NOT NULL`
    read it as an HRM snapshot and its runs refused before loading never reached the history."""
    import inspect
    import re

    from app.models.pipeline import Pipeline
    from app.modules.period_audit import service as period_service
    from orchestration.assets import _sync_flag as sf

    for module in (sf, audit, period_service):
        assert not re.search(r"snapshot_config\s+IS\s+(NOT\s+)?NULL", inspect.getsource(module), re.I), module
    assert Pipeline.__table__.c.snapshot_config.type.none_as_null is True


# A 15-minute pipeline whose run waited (#1295 queued 16:30-18:01 behind #1294,
# #1296 queued 18:15-19:10) had every occurrence in between reported as never
# created, though the scheduler folded each into the waiting run.
QUARTER = {"id": "p-1", "name": "QUARTER_HOURLY_FULLLOAD", "cron_expression": "*/15 * * * *",
           "created_at": datetime(2026, 9, 1, tzinfo=UTC), "updated_at": datetime(2026, 12, 1, tzinfo=UTC),
           "has_checks": False}
QUARTER_SINCE = datetime(2026, 12, 12, 9, 20, tzinfo=UTC)


def _waiting(number, occurrence, created, started=None, finished=None, **meta):
    meta.setdefault("scheduler_run_key", f"pipeline-cron-at-p-1-{occurrence}")
    return _run(number, "schedule", "success" if started else "failed", occurrence=occurrence,
                metadata=meta, created_at=created, started_at=started, data_started_at=None,
                finished_at=finished, is_retry=False, parent_run_id=None)


def _quarter_runs(**meta):
    return [
        _waiting(1295, "2026-12-12T09:30:00+00:00", datetime(2026, 12, 12, 9, 30, 28, tzinfo=UTC),
                 finished=datetime(2026, 12, 12, 11, 1, 1, tzinfo=UTC), **meta),
        _waiting(1296, "2026-12-12T11:15:00+00:00", datetime(2026, 12, 12, 11, 15, 33, tzinfo=UTC),
                 started=datetime(2026, 12, 12, 12, 10, 16, tzinfo=UTC),
                 finished=datetime(2026, 12, 12, 12, 30, tzinfo=UTC), **meta),
    ]


def test_occurrences_folded_into_a_waiting_run_are_not_lost():
    # Judged up to 12:10 (now - 30'): 09:45-11:00 waited in #1295, 11:30-12:00 in #1296.
    assert audit.lost_occurrences([QUARTER], _quarter_runs(), QUARTER_SINCE,
                                  datetime(2026, 12, 12, 12, 40, tzinfo=UTC)) == []


def test_an_occurrence_after_the_waiting_run_started_is_still_lost():
    found = audit.lost_occurrences([QUARTER], _quarter_runs(), QUARTER_SINCE,
                                   datetime(2026, 12, 12, 13, 0, tzinfo=UTC))
    assert [f.key for f in found] == ["lost:p-1:2026-12-12T12:15:00+00:00",
                                      "lost:p-1:2026-12-12T12:30:00+00:00"]


@pytest.mark.parametrize("meta", [
    {"trigger_request": {"table_ids": ["t-1"]}},
    {"trigger_request": {"table_ordinals": [0]}},
    {"backfill_campaign_id": "c-1"},
    {"scheduled_readiness": {"occurrence": "2026-12-12T09:30:00+00:00"}},
])
def test_only_a_run_the_scheduler_folds_into_serves_other_occurrences(meta):
    found = audit.lost_occurrences([QUARTER], _quarter_runs(**meta), QUARTER_SINCE,
                                   datetime(2026, 12, 12, 12, 40, tzinfo=UTC))
    assert "lost:p-1:2026-12-12T09:45:00+00:00" in {f.key for f in found}


def test_a_waiting_retry_or_a_run_of_another_day_serves_nothing():
    retry = _quarter_runs()
    retry[0]["is_retry"] = True
    found = audit.lost_occurrences([QUARTER], retry, QUARTER_SINCE, datetime(2026, 12, 12, 12, 40, tzinfo=UTC))
    assert "lost:p-1:2026-12-12T09:45:00+00:00" in {f.key for f in found}

    # 23:45 on 12/12 in Vietnam, still waiting after midnight: 13/12 is another run date.
    late = _waiting(1300, "2026-12-12T16:45:00+00:00", datetime(2026, 12, 12, 16, 45, 20, tzinfo=UTC))
    found = audit.lost_occurrences([QUARTER], [late], datetime(2026, 12, 12, 16, 40, tzinfo=UTC),
                                   datetime(2026, 12, 12, 17, 31, tzinfo=UTC))
    assert [f.key for f in found] == ["lost:p-1:2026-12-12T17:00:00+00:00"]
