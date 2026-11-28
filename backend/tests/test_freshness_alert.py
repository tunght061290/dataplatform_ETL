"""The late-data alert: what it says, when it stays quiet, which thread it joins.

02/11/2026 the chat got "Bảng chậm nhất đã 16068 phút chưa có lần nạp thành
công; ngưỡng 4320 phút" while an operator was mid-fix, and of October's five
such alerts four went off while the platform was still retrying.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from sqlalchemy import func, select

from app.modules.notifications import operational as op
from app.modules.notifications.batch_message import (
    duration_text,
    format_freshness_alert,
    freshness_body,
    plan_freshness_message,
)
from app.modules.notifications.schemas import NotificationEvent
from orchestration.sensors import batch_freshness as bf
from tests.test_batch_alert_incidents import _event, _run, _wire

UTC = timezone.utc
NOW = datetime(2026, 11, 2, 6, 49, tzinfo=UTC)  # 13:49 Hà Nội
PREFLIGHT = (
    "Schema đích SingleStore kiểu cột không đủ chứa dữ liệu nguồn: "
    + ", ".join(f"BSS_TINHCUOC_DBTT.C{i}: decimal(22,0) -> DECIMAL(38,18)" for i in range(9))
)


def _late(**kw):
    data = dict(
        system="SS", threshold_minutes=4320, tables_total=13, late_count=1,
        late=[{
            "table": "BSS_TINHCUOC_DBTT",
            "last_success_at": "2026-10-22T02:50:53+00:00",
            "last": {"status": "failed", "finished_at": "2026-11-02T06:37:00+00:00",
                     "run_number": 9, "reason": PREFLIGHT},
        }],
        next_run_at="2026-11-03T02:00:00+07:00", source_wait=False,
    )
    data.update(kw)
    return NotificationEvent(
        event_type="PIPELINE_FRESHNESS_LATE", severity="warning",
        resource_type="pipeline", resource_id="pipe-1",
        resource_name="BSS_MONTHLY_INCREMENTAL",
        title="BSS_MONTHLY_INCREMENTAL: dữ liệu trễ quá 3 ngày", body="",
        action_url="/pipelines/pipe-1?tab=operations",
        event_metadata={"pipeline_id": "pipe-1", "freshness": data},
    )


# ─── What it says ────────────────────────────────────────────────────────
def test_it_names_the_table_since_when_and_why_in_days_not_minutes():
    text = format_freshness_alert(_late(), now=NOW)
    lines = text.splitlines()
    assert lines[0] == "⏰ <b>DỮ LIỆU TRỄ</b> · <b>BSS_MONTHLY_INCREMENTAL</b> · SS"
    assert lines[1] == "Quá 3 ngày chưa có dữ liệu mới: 1/13 bảng"
    assert lines[2] == ("• BSS_TINHCUOC_DBTT — nạp được gần nhất 09:50 22/10 "
                        "(11 ngày 3 giờ trước)")
    assert lines[3].startswith("   ↳ Lần chạy #9 lúc 13:37 lỗi: Schema đích SingleStore")
    assert "phút" not in text
    assert "Lượt lịch kế tiếp: 02:00 03/11." in text
    assert "cần người xử lý" in text and "Mở pipeline" in text


def test_a_long_reason_is_cut_and_escaped():
    line = format_freshness_alert(_late(), now=NOW).splitlines()[3]
    assert line.endswith("…") and "C8" not in line
    assert "-&gt;" in line


def test_a_table_never_loaded_or_not_retried_says_so():
    event = _late(late_count=2, late=[
        {"table": "A", "last_success_at": None, "last": None},
        {"table": "B", "last_success_at": "2026-10-30T00:00:00+00:00",
         "last": {"status": "success", "finished_at": "2026-10-30T00:00:00+00:00", "run_number": 3}},
    ])
    body = freshness_body(event, now=NOW)
    assert "A — chưa từng nạp thành công\n  Chưa chạy lần nào" in body
    assert "B — nạp được gần nhất 07:00 30/10 (3 ngày 6 giờ trước)\n  Chưa chạy lại lần nào từ đó" in body


def test_more_tables_than_listed_are_counted():
    text = format_freshness_alert(_late(late_count=9), now=NOW)
    assert "• … và 8 bảng khác" in text


def test_threshold_reads_in_the_unit_the_wizard_used():
    assert duration_text(4320) == "3 ngày"
    assert duration_text(1560) == "26 giờ"
    assert duration_text(90) == "90 phút"


# ─── Which message it is ─────────────────────────────────────────────────
def test_it_opens_an_incident_with_a_ping_when_nothing_is_open():
    plan = plan_freshness_message(_late(), None, now=NOW)
    assert plan.reply_to is None and plan.silent is False
    assert plan.incident["message_id"] is None and plan.incident["occurrence"] is None


def test_it_replies_quietly_under_an_open_failure():
    incident = {"message_id": 77, "opened_at": "2026-11-02T08:00:00+07:00", "since": "x"}
    plan = plan_freshness_message(_late(), incident, now=NOW)
    assert plan.reply_to == 77 and plan.silent is True
    assert plan.text == "↪ ⏰ Dữ liệu trễ quá 3 ngày: BSS_TINHCUOC_DBTT"
    assert plan.incident["message_id"] == 77


def test_a_late_source_does_not_ring():
    plan = plan_freshness_message(_late(source_wait=True), None, now=NOW)
    assert plan.silent is True
    assert "nguồn chưa có dữ liệu" in plan.text and "cần người xử lý" not in plan.text


@pytest.mark.asyncio
async def test_late_data_and_failures_share_one_thread_closed_by_success(monkeypatch):
    store, calls = _wire(monkeypatch)
    await op._dispatch_operational_event(None, _late(), {})
    # The next failure of the same pipeline replies under it…
    await op._dispatch_operational_event(None, _run(_event(trigger="manual", occurrence=None), "r1"), {})
    # …and its next success closes it.
    fix = _event("PIPELINE_SUCCESS", trigger="manual", occurrence=None, failed=[], failed_count=0)
    await op._dispatch_operational_event(None, _run(fix, "r2"), {})
    assert [c["reply_to"] for c in calls] == [None, 101, 101]
    assert calls[0]["text"].startswith("⏰ <b>DỮ LIỆU TRỄ</b>") and calls[0]["silent"] is False
    assert calls[2]["text"].startswith("✅ <b>Đã ổn</b>")
    assert not [k for k in store.data if k.startswith(op._INCIDENT_PREFIX)]


@pytest.mark.asyncio
async def test_late_data_under_an_open_failure_is_one_quiet_line(monkeypatch):
    _store, calls = _wire(monkeypatch)
    await op._dispatch_operational_event(None, _run(_event(), "r1"), {})
    await op._dispatch_operational_event(None, _late(), {})
    assert calls[1]["reply_to"] == 101 and calls[1]["silent"] is True
    assert calls[1]["text"].startswith("↪ ⏰")


# ─── When it is late at all ──────────────────────────────────────────────
MONTHLY = "0 2 2,3 * *"


def _row(success=None, created=datetime(2026, 10, 5, tzinfo=UTC)):
    return {"last_success_at": success, "created_at": created}


def test_a_short_threshold_does_not_call_a_monthly_load_late_between_runs():
    loaded = datetime(2026, 11, 3, 0, 30, tzinfo=UTC)  # after the 03/11 02:00 run
    limit = timedelta(days=3)
    assert not bf._is_late(_row(loaded), MONTHLY, limit, datetime(2026, 11, 20, tzinfo=UTC))
    # Once the next scheduled run has come and gone without it, it is.
    assert bf._is_late(_row(loaded), MONTHLY, limit, datetime(2026, 12, 2, 1, tzinfo=UTC))


def test_a_table_that_never_loaded_is_late_counted_from_when_it_was_added():
    limit = timedelta(days=3)
    assert bf._is_late(_row(None), MONTHLY, limit, NOW)
    recent = _row(None, created=NOW - timedelta(days=1))
    assert not bf._is_late(recent, MONTHLY, limit, NOW)


def test_without_a_schedule_age_alone_decides():
    assert bf._is_late(_row(NOW - timedelta(hours=2)), None, timedelta(hours=1), NOW)
    assert not bf._is_late(_row(NOW - timedelta(minutes=30)), None, timedelta(hours=1), NOW)


def _run_row(triggered_by="schedule", ago=timedelta(hours=1), reason=None, error=None):
    told = {"batch_telegram": {"status": "skipped", "reason": reason}} if reason else {}
    return SimpleNamespace(triggered_by=triggered_by, finished_at=NOW - ago, started_at=None,
                           run_metadata=told, error_message=error)


def test_it_waits_while_someone_or_the_platform_is_on_it():
    assert bf._held(None, True, NOW)  # a run in flight
    assert bf._held(_run_row("manual"), None, NOW)
    assert bf._held(_run_row(reason="will_retry"), None, NOW)
    assert bf._held(_run_row(reason="source_wait"), None, NOW)
    # …but not for ever, and not after a failure the chat was already told.
    assert not bf._held(_run_row("manual", ago=timedelta(hours=4)), None, NOW)
    assert not bf._held(_run_row(), None, NOW)
    assert not bf._held(None, None, NOW)


def test_it_waits_while_the_scheduler_holds_an_occurrence_for_its_source():
    pipe = SimpleNamespace(next_run_at=NOW - timedelta(minutes=5))
    # Daily 08:00 (01:00 UTC); now 13:49 — the 08:00 slot is being held.
    assert bf._gate_holding(pipe, "0 8 * * *", NOW)
    assert not bf._gate_holding(SimpleNamespace(next_run_at=NOW + timedelta(hours=20)),
                                "0 8 * * *", NOW)
    assert not bf._gate_holding(pipe, None, NOW)


def test_a_source_wait_is_read_from_the_run():
    assert bf._source_wait(_run_row(reason="source_wait"))
    assert bf._source_wait(_run_row(error="Readiness timeout after 600s"))
    assert not bf._source_wait(_run_row(error="ORA-01555"))


# ─── The sensor, end to end ──────────────────────────────────────────────
async def _late_pipeline(db_session, admin_user, *, names=("A", "B")):
    from app.models.pipeline_operations import PipelineOperationPolicy
    from app.models.pipeline_run import PipelineRun
    from app.models.pipeline_table import PipelineTable, PipelineTableRun
    from app.repositories.pipeline_table_repository import PipelineTableRepository
    from tests.test_batch_completion import seed

    pipe = await seed(db_session, admin_user)
    pipe.status = "active"
    tables = await PipelineTableRepository(db_session).replace_for_pipeline(
        pipe.id, [PipelineTable(source_table=n, sink_table=n, ordinal=i) for i, n in enumerate(names)],
    )
    now = datetime.now(UTC)
    for i, table in enumerate(tables):
        run = PipelineRun(pipeline_id=pipe.id, run_number=i + 1, status="success",
                          triggered_by="schedule",
                          finished_at=now - timedelta(hours=10 if i == 0 else 4))
        db_session.add(run)
        await db_session.flush()
        db_session.add(PipelineTableRun(run_id=run.id, pipeline_table_id=table.id, ordinal=i,
                                        source_table=table.source_table,
                                        sink_table=table.sink_table, status="success"))
    policy = PipelineOperationPolicy(pipeline_id=pipe.id, freshness_minutes=60)
    db_session.add(policy)
    await db_session.flush()
    return pipe, tables, policy


@pytest.mark.asyncio
async def test_a_late_spell_is_reported_once_and_rearms_only_when_fresh(
    db_session, admin_user, monkeypatch,
):
    from app.models.pipeline_run import PipelineRun
    from app.models.pipeline_table import PipelineTableRun
    from app.modules.notifications.models import Notification, SubscriptionMatrix

    sent = []

    async def dispatch(_db, event, _state):
        sent.append(event)

    monkeypatch.setattr(bf, "_dispatch_operational_event", dispatch)
    db_session.add(SubscriptionMatrix(role_name="admin", event_type="PIPELINE_FRESHNESS_LATE", scope="all"))
    pipe, tables, policy = await _late_pipeline(db_session, admin_user)

    assert await bf.check_freshness(db_session, pipe.id) == 1
    event = sent[0]
    data = event.event_metadata["freshness"]
    assert [item["table"] for item in data["late"]] == ["A", "B"]  # oldest first
    assert event.title.endswith("dữ liệu trễ quá 1 giờ")
    assert event.body.startswith("A — nạp được gần nhất")
    # Same spell: silence, however often the sensor looks.
    assert await bf.check_freshness(db_session, pipe.id) == 0
    # A load of the oldest table alone does not re-announce the other.
    run = PipelineRun(pipeline_id=pipe.id, run_number=9, status="success",
                      finished_at=datetime.now(UTC))
    db_session.add(run)
    await db_session.flush()
    db_session.add(PipelineTableRun(run_id=run.id, pipeline_table_id=tables[0].id, ordinal=0,
                                    source_table="A", sink_table="A", status="success"))
    await db_session.flush()
    assert await bf.check_freshness(db_session, pipe.id) == 0 and len(sent) == 1
    # Everything fresh closes the spell; the next one is news again.
    run = PipelineRun(pipeline_id=pipe.id, run_number=10, status="success",
                      finished_at=datetime.now(UTC))
    db_session.add(run)
    await db_session.flush()
    db_session.add(PipelineTableRun(run_id=run.id, pipeline_table_id=tables[1].id, ordinal=1,
                                    source_table="B", sink_table="B", status="success"))
    await db_session.flush()
    assert await bf.check_freshness(db_session, pipe.id) == 0
    assert policy.alerted_for is None
    assert await db_session.scalar(select(func.count(Notification.id))) == 1


@pytest.mark.asyncio
async def test_nothing_is_sent_while_a_run_is_going(db_session, admin_user, monkeypatch):
    from app.models.pipeline_run import PipelineRun

    sent = []

    async def dispatch(_db, event, _state):
        sent.append(event)

    monkeypatch.setattr(bf, "_dispatch_operational_event", dispatch)
    pipe, _tables, policy = await _late_pipeline(db_session, admin_user)
    db_session.add(PipelineRun(pipeline_id=pipe.id, run_number=5, status="running",
                               started_at=datetime.now(UTC)))
    await db_session.flush()
    assert await bf.check_freshness(db_session, pipe.id) == 0
    assert sent == [] and policy.alerted_for is None


@pytest.mark.asyncio
async def test_saving_the_same_threshold_does_not_rearm_the_alert(db_session, admin_user):
    from app.api.v1.pipeline_operations import PolicyRequest, policy as put_policy

    pipe, _tables, policy = await _late_pipeline(db_session, admin_user)
    policy.alerted_for = "2026-10-22T03:01:11+00:00"
    await db_session.flush()
    await put_policy(pipe.id, PolicyRequest(freshness_minutes=60), db_session, admin_user)
    assert policy.alerted_for == "2026-10-22T03:01:11+00:00"
    await put_policy(pipe.id, PolicyRequest(freshness_minutes=120), db_session, admin_user)
    assert policy.alerted_for is None
