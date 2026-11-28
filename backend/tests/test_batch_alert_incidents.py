"""A batch run's team-chat alert: what it says, and which message it joins.

The week this was written, one pipeline's bad morning reached its group as
four identical "❌ thất bại" messages, nothing said when it healed, and a run
stopped by the readiness gate said nothing at all.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from app.core.config import settings
from app.modules.notifications import operational as op
from app.modules.notifications.batch_message import (
    batch_alert_hold,
    format_batch_alert,
    format_batch_update,
    plan_batch_message,
)
from app.modules.notifications.schemas import NotificationEvent
from app.services.batch_failure import batch_error_message

UTC = timezone.utc
OCCURRENCE = "2026-10-29T06:15:00+07:00"


def _alert(**kw):
    base = dict(
        system="SS", trigger="schedule", is_retry=False, run_number=12, user=None,
        scheduled=True, occurrence=OCCURRENCE,
        started_at="2026-10-28T23:15:05+00:00", finished_at="2026-10-28T23:26:00+00:00",
        attempt=None, max_attempts=3, reconcile_enabled=True,
        tables_total=1, tables_ok=0, failed_count=1,
        failed=[{"table": "V_CEM_BRCD_NET", "status": "failed",
                 "reason": "ORA-01555: snapshot too old: rollback segment number 762 too small [ORA-01555]",
                 "last_success_at": "2026-10-27T23:40:00+00:00"}],
        kind=None, readiness_check=None, readiness_wait_s=None,
    )
    base.update(kw)
    return base


def _event(event_type="PIPELINE_FAILED", **alert):
    return NotificationEvent(
        event_type=event_type,
        severity="error",
        resource_type="pipeline",
        resource_id="pipe-1",
        resource_name="BSS_DAILY_FULLLOAD_QLSC_V_CEM",
        title="❌ Pipeline thất bại: BSS_DAILY_FULLLOAD_QLSC_V_CEM",
        body="Đã ghi 7,209 bản ghi vào 1 bảng:\n• V_CEM_BRCD_NET: 7,209" if event_type == "PIPELINE_SUCCESS" else "x",
        action_url="/pipelines/pipe-1/runs/run-1",
        event_metadata={
            "run_id": "run-1",
            "error": "ORA-01555: snapshot too old: rollback segment number 762 too small [ORA-01555] [ORA-01555]",
            "failed_tables": ["V_CEM_BRCD_NET"],
            "rows_written": 7209,
            "alert": _alert(**alert),
        },
    )


# ─── What the opening message says ───────────────────────────────────────
def test_failure_names_status_pipeline_system_attempt_and_time():
    text = format_batch_alert(_event())
    head, when = text.splitlines()[:2]
    assert head == "🔴 <b>LỖI</b> · <b>BSS_DAILY_FULLLOAD_QLSC_V_CEM</b> · SS"
    assert when == "Lượt lịch 06:15 · 06:15–06:26 (10 phút)"


def test_failed_table_carries_its_reason_and_since_when_data_is_stale():
    text = format_batch_alert(_event())
    assert "Bảng chưa cập nhật 1/1:" in text
    line = next(l for l in text.splitlines() if l.startswith("• V_CEM_BRCD_NET"))
    assert "snapshot too old" in line and "[ORA-01555]" in line
    assert "nạp được gần nhất 06:40 28/10" in line
    # The run's own error is the same as the table's: say it once.
    assert "Nguyên nhân" not in text
    assert text.count("ORA-01555") == 1


def test_it_says_what_happens_next_and_links_the_run():
    text = format_batch_alert(_event(reconcilable=True))
    assert "Hệ thống sẽ tự chạy lại; kết quả trả lời ngay dưới tin này." in text
    assert '<a href="http' in text and "/pipelines/pipe-1/runs/run-1" in text
    assert "Mở run #12" in text


def test_a_failure_nothing_will_retry_asks_for_a_person():
    # The reconciler skips pipelines that never loaded on their own.
    text = format_batch_alert(_event(reconcilable=False))
    assert "Hệ thống không tự chạy lại job này — cần người xử lý." in text


def test_source_not_ready_reads_as_a_wait_not_a_crash():
    event = _event(kind="source_not_ready", failed=[], failed_count=0, tables_total=0,
                   readiness_check="Cờ DWD_GEO kỳ hôm qua", readiness_wait_s=602)
    event.severity = "warning"
    text = format_batch_alert(event)
    assert text.startswith("🟡 <b>CHỜ NGUỒN</b>")
    # Counted from the scheduled time: the gate held it before the run began.
    assert "Nguồn chưa có dữ liệu: Cờ DWD_GEO kỳ hôm qua — đã chờ 11 phút (từ 06:15)" in text
    assert "chạy ngay khi nguồn có" in text
    assert "LỖI" not in text and "cần người xử lý" not in text


def test_source_wait_counts_hours_from_the_scheduled_time():
    # 01/11/2026: "sau 10 phút chờ" for a run held from 08:00 to 17:18.
    event = _event(kind="source_not_ready", failed=[], failed_count=0, tables_total=0,
                   occurrence="2026-11-01T08:00:00+07:00", started_at="2026-11-01T10:08:00+00:00",
                   finished_at="2026-11-01T10:18:00+00:00", readiness_check="Cờ BI", readiness_wait_s=601)
    assert "đã chờ 9 giờ 18 phút (từ 08:00)" in format_batch_alert(event)


def test_partial_success_lists_the_missing_tables():
    event = _event("PIPELINE_PARTIAL_SUCCESS", tables_total=4, tables_ok=3)
    text = format_batch_alert(event)
    assert text.startswith("🟠 <b>THIẾU BẢNG</b>")
    assert "Bảng chưa cập nhật 1/4:" in text


def test_reconcile_attempt_is_numbered():
    text = format_batch_alert(_event(trigger="reconcile", attempt=2))
    assert "Đối soát chạy bù lần 2/3 (lượt lịch 06:15)" in text


def test_manual_run_names_who_ran_it_and_promises_nothing():
    text = format_batch_alert(_event(trigger="manual", user="Hoàng Tuấn Tùng", occurrence=None))
    assert "Chạy tay bởi Hoàng Tuấn Tùng" in text
    assert "hệ thống không tự chạy lại" in text


def test_names_and_errors_are_html_escaped():
    event = _event(failed=[{"table": "T<1>", "status": "failed", "reason": "a & b <c>"}])
    event.resource_name = "P&<Q>"
    text = format_batch_alert(event)
    assert "P&amp;&lt;Q&gt;" in text and "T&lt;1&gt;" in text and "a &amp; b &lt;c&gt;" in text


def test_success_body_uses_vietnamese_thousands():
    text = format_batch_alert(_event("PIPELINE_SUCCESS", tables_ok=1, failed=[], failed_count=0))
    assert text.startswith("✅ <b>ĐÃ XONG</b>")
    assert "7.209" in text and "7,209" not in text


def test_seatunnel_stall_is_said_in_vietnamese():
    event = _event(failed=[{"table": "GHTT", "status": "failed",
                            "reason": "Không có tiến độ rows_read/rows_written trong 1800s (last_status=RUNNING)"}])
    assert "Job đứng yên 30 phút không đọc/ghi thêm dòng nào" in format_batch_alert(event)


# ─── Repeated tags ───────────────────────────────────────────────────────
def test_describing_a_described_error_does_not_add_another_tag():
    raw = 'ORA-01555: snapshot too old: rollback segment number 762 with name "_S$" too small'
    once = batch_error_message(raw)
    assert batch_error_message(batch_error_message(once)) == once
    assert once.count("[ORA-01555]") == 1


# ─── Which message it joins ──────────────────────────────────────────────
NOW = datetime(2026, 10, 29, 1, 30, tzinfo=UTC)


def test_first_failure_opens_an_incident_with_a_ping():
    plan = plan_batch_message(_event(), None, now=NOW)
    assert plan.reply_to is None and plan.silent is False
    assert plan.incident["occurrence"] == OCCURRENCE and plan.incident["message_id"] is None


def test_retry_of_the_same_occurrence_replies_quietly():
    incident = {"message_id": 77, "occurrence": OCCURRENCE, "opened_at": NOW.isoformat(),
                "since": NOW.isoformat()}
    plan = plan_batch_message(_event(trigger="auto_retry"), incident, now=NOW)
    assert plan.reply_to == 77 and plan.silent is True
    assert plan.text.startswith("↪ 🔴 06:26 Tự thử lại (lượt lịch 06:15) — vẫn lỗi")
    assert plan.incident["message_id"] == 77


def test_last_reconcile_attempt_rings_and_asks_for_a_person():
    incident = {"message_id": 77, "occurrence": OCCURRENCE, "opened_at": NOW.isoformat()}
    plan = plan_batch_message(_event(trigger="reconcile", attempt=3), incident, now=NOW)
    assert plan.reply_to == 77 and plan.silent is False
    assert "Hệ thống đã tự chạy lại hết 3 lần — cần người xử lý" in plan.text


def test_success_closes_the_incident_under_its_message():
    opened = (NOW - timedelta(hours=2, minutes=2)).isoformat()
    incident = {"message_id": 77, "occurrence": OCCURRENCE, "opened_at": opened, "since": opened}
    event = _event("PIPELINE_SUCCESS", trigger="reconcile", attempt=1, tables_ok=1,
                   failed=[], failed_count=0, finished_at=NOW.isoformat())
    plan = plan_batch_message(event, incident, now=NOW)
    assert plan.reply_to == 77 and plan.incident is None
    assert plan.text.startswith("✅ <b>Đã ổn</b> lúc 08:30 · Đối soát chạy bù lần 1/3")
    assert "1/1 bảng · 7.209 dòng" in plan.text and "Sự cố kéo dài 2 giờ 2 phút" in plan.text


def test_success_with_nothing_open_has_nothing_to_say():
    assert plan_batch_message(_event("PIPELINE_SUCCESS"), None, now=NOW) is None


def test_next_days_failure_opens_a_new_message_and_counts_the_days():
    since = (NOW - timedelta(days=2)).isoformat()
    incident = {"message_id": 77, "occurrence": "2026-10-28T06:15:00+07:00", "since": since,
                "opened_at": (NOW - timedelta(days=1)).isoformat()}
    plan = plan_batch_message(_event(), incident, now=NOW)
    assert plan.reply_to is None
    assert "Lỗi lặp lại ngày thứ 3" in plan.text
    # The team already knows: a new day's message, but no ping.
    assert plan.silent is True and plan.incident["since"] == since


def test_manual_failure_does_not_ping():
    plan = plan_batch_message(_event(trigger="manual", occurrence=None), None, now=NOW)
    assert plan.silent is True


def test_update_without_occurrence_joins_only_a_recent_incident():
    recent = {"message_id": 5, "opened_at": (NOW - timedelta(hours=2)).isoformat()}
    stale = {"message_id": 5, "opened_at": (NOW - timedelta(hours=30)).isoformat()}
    event = _event(trigger="manual", occurrence=None)
    assert plan_batch_message(event, recent, now=NOW).reply_to == 5
    assert plan_batch_message(event, stale, now=NOW).reply_to is None


# ─── What is held back (01/11/2026: 31 messages for two source causes) ────
def test_a_failure_the_platform_will_retry_is_held():
    for alert in (dict(), dict(trigger="auto_retry"), dict(trigger="reconcile", attempt=2)):
        assert batch_alert_hold(_event(reconcilable=True, **alert)) == "will_retry", alert
    assert batch_alert_hold(_event("PIPELINE_PARTIAL_SUCCESS", reconcilable=True)) == "will_retry"


def test_the_last_attempt_and_unretried_failures_are_posted():
    assert batch_alert_hold(_event(reconcilable=True, trigger="reconcile", attempt=3)) is None
    assert batch_alert_hold(_event(reconcilable=False)) is None
    assert batch_alert_hold(_event()) is None  # older producer without the flag
    assert batch_alert_hold(_event(reconcilable=True, reconcile_enabled=False)) is None
    assert batch_alert_hold(_event(reconcilable=True, trigger="manual", occurrence=None)) is None
    assert batch_alert_hold(_event("PIPELINE_SUCCESS", reconcilable=True)) is None


def test_a_late_source_is_never_posted_per_pipeline():
    for alert in (dict(), dict(trigger="reconcile", attempt=3), dict(reconcilable=False)):
        assert batch_alert_hold(_event(kind="source_not_ready", **alert)) == "source_wait", alert


# ─── Delivery ────────────────────────────────────────────────────────────
class _Store:
    def __init__(self):
        self.data = {}

    async def get(self, key):
        return self.data.get(key)

    async def set(self, key, value, ex=None, nx=False):
        if nx and key in self.data:
            return False
        self.data[key] = value
        return True

    async def delete(self, key):
        self.data.pop(key, None)

    async def aclose(self):
        pass


def _wire(monkeypatch, *, success_on=False):
    store = _Store()
    monkeypatch.setattr("redis.asyncio.from_url", lambda *a, **k: store)
    monkeypatch.setattr(op, "_save_batch_delivery", AsyncMock())
    # Present only once the daily-digest policy is deployed alongside.
    monkeypatch.setattr(op, "_ROUTE_SUPPORTS_OUTCOME", True, raising=False)

    async def enabled(_db, _route, outcome):
        return outcome == "failure" or success_on

    monkeypatch.setattr(op, "telegram_route_enabled", enabled)
    monkeypatch.setattr(op, "resolve_telegram_route", AsyncMock(return_value=(
        "token", "http://mock", [SimpleNamespace(id="batch-ss", verified=True, chat_id="-1")])))
    try:
        import app.services.etl_digest_policy as policy
    except ImportError:
        policy = None
    if policy is not None:
        monkeypatch.setattr(policy, "should_suppress_manual_event", AsyncMock(return_value=False))
    calls = []

    async def send(token, api_base, destinations, text, route_key, **kw):
        calls.append({"text": text, **kw})
        if kw.get("receipts") is not None:
            kw["receipts"][str(destinations[0].id)] = 100 + len(calls)
        return 1

    monkeypatch.setattr(op, "send_to_destinations", send)
    return store, calls


def _run(event, run_id):
    event = event.model_copy(deep=True)
    event.event_metadata = {**event.event_metadata, "run_id": run_id}
    return event


@pytest.mark.asyncio
async def test_a_bad_morning_is_one_thread_that_ends_with_its_recovery(monkeypatch):
    store, calls = _wire(monkeypatch)
    await op._dispatch_operational_event(None, _run(_event(), "r1"), {})
    await op._dispatch_operational_event(None, _run(_event(trigger="auto_retry"), "r2"), {})
    success = _event("PIPELINE_SUCCESS", trigger="reconcile", attempt=1, tables_ok=1,
                     failed=[], failed_count=0)
    await op._dispatch_operational_event(None, _run(success, "r3"), {})

    assert [c["reply_to"] for c in calls] == [None, 101, 101]
    assert [c["silent"] for c in calls] == [False, True, True]
    assert all(c["html_mode"] for c in calls)
    assert calls[2]["text"].startswith("✅ <b>Đã ổn</b>")
    assert not [k for k in store.data if k.startswith(op._INCIDENT_PREFIX)]


@pytest.mark.asyncio
async def test_retries_stay_quiet_and_only_the_last_one_rings(monkeypatch):
    store, calls = _wire(monkeypatch)
    for number, alert in enumerate((dict(), dict(trigger="auto_retry"),
                                    dict(trigger="reconcile", attempt=1),
                                    dict(trigger="reconcile", attempt=2),
                                    dict(trigger="reconcile", attempt=3))):
        result = await op._dispatch_operational_event(
            None, _run(_event(reconcilable=True, **alert), f"r{number}"), {})
    assert len(calls) == 1 and calls[0]["reply_to"] is None and calls[0]["silent"] is False
    assert "đã tự chạy lại 3/3 lần" in calls[0]["text"]
    assert "cần người xử lý" in calls[0]["text"]
    success = _event("PIPELINE_SUCCESS", trigger="manual", occurrence=None, failed=[], failed_count=0)
    await op._dispatch_operational_event(None, _run(success, "r9"), {})
    assert calls[1]["reply_to"] == 101 and calls[1]["silent"] is True
    assert not [k for k in store.data if k.startswith(op._INCIDENT_PREFIX)]


@pytest.mark.asyncio
async def test_a_failure_healed_by_its_retry_sends_nothing(monkeypatch):
    _store, calls = _wire(monkeypatch)
    result = await op._dispatch_operational_event(None, _run(_event(reconcilable=True), "r1"), {})
    assert result["status"] == "skipped" and result["reason"] == "will_retry"
    healed = _event("PIPELINE_SUCCESS", trigger="auto_retry", failed=[], failed_count=0, reconcilable=True)
    await op._dispatch_operational_event(None, _run(healed, "r2"), {})
    assert calls == []


@pytest.mark.asyncio
async def test_a_late_source_sends_nothing_from_the_pipeline(monkeypatch):
    _store, calls = _wire(monkeypatch)
    for number, alert in enumerate((dict(), dict(trigger="reconcile", attempt=3))):
        result = await op._dispatch_operational_event(
            None, _run(_event(kind="source_not_ready", reconcilable=True, **alert), f"s{number}"), {})
        assert result["reason"] == "source_wait"
    assert calls == []


@pytest.mark.asyncio
async def test_a_muted_success_with_nothing_open_sends_nothing(monkeypatch):
    _store, calls = _wire(monkeypatch)
    result = await op._dispatch_operational_event(None, _run(_event("PIPELINE_SUCCESS"), "r9"), {})
    assert calls == [] and result["status"] == "delivered"


@pytest.mark.asyncio
async def test_a_manual_fix_still_closes_the_scheduled_failure(monkeypatch):
    pytest.importorskip("app.services.etl_digest_policy")
    _store, calls = _wire(monkeypatch)
    await op._dispatch_operational_event(None, _run(_event(), "r1"), {})
    monkeypatch.setattr("app.services.etl_digest_policy.should_suppress_manual_event",
                        AsyncMock(return_value=True))
    manual_fail = _event(trigger="manual", occurrence=None)
    await op._dispatch_operational_event(None, _run(manual_fail, "r2"), {})
    fix = _event("PIPELINE_SUCCESS", trigger="manual", occurrence=None, failed=[], failed_count=0)
    await op._dispatch_operational_event(None, _run(fix, "r3"), {})
    # The manual failure stays out of the chat; the manual fix closes the thread.
    assert len(calls) == 2 and calls[1]["reply_to"] == 101
    assert calls[1]["text"].startswith("✅ <b>Đã ổn</b>")


@pytest.mark.asyncio
async def test_redis_down_falls_back_to_one_message_per_run(monkeypatch):
    _store, calls = _wire(monkeypatch)

    def boom(*a, **k):
        raise RuntimeError("redis down")

    monkeypatch.setattr("redis.asyncio.from_url", boom)
    await op._dispatch_operational_event(None, _run(_event(), "r1"), {})
    await op._dispatch_operational_event(None, _run(_event(trigger="auto_retry"), "r2"), {})
    assert [c["reply_to"] for c in calls] == [None, None]


@pytest.mark.asyncio
async def test_sender_threads_mutes_and_falls_back_to_plain_text(monkeypatch):
    posted = []

    class Client:
        def __init__(self, **kw):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            pass

        async def post(self, url, json):
            posted.append(dict(json))
            if json.get("parse_mode"):
                return SimpleNamespace(status_code=400, json=lambda: {
                    "ok": False, "error_code": 400, "description": "Bad Request: can't parse entities"})
            return SimpleNamespace(status_code=200, json=lambda: {"ok": True, "result": {"message_id": 55}})

    monkeypatch.setattr(op.httpx, "AsyncClient", Client)
    monkeypatch.setattr(op.asyncio, "sleep", AsyncMock())
    receipts = {}
    sent = await op.send_to_destinations(
        "t", "http://mock", [SimpleNamespace(verified=True, id="d", chat_id="-1")],
        "<b>A &amp; B</b>", "batch", html_mode=True, reply_to=9, silent=True, receipts=receipts)
    assert sent == 1 and receipts == {"d": 55}
    assert posted[0]["parse_mode"] == "HTML" and posted[0]["disable_notification"] is True
    assert posted[0]["reply_parameters"] == {"message_id": 9, "allow_sending_without_reply": True}
    assert "parse_mode" not in posted[1] and posted[1]["text"] == "A & B"


# ─── The facts, read from the run ────────────────────────────────────────
@pytest.mark.asyncio
async def test_alert_context_reads_attempt_tables_and_source_wait(engine, db_session, admin_user, monkeypatch):
    from sqlalchemy.ext.asyncio import async_sessionmaker

    from app.models.pipeline_run import PipelineRun
    from orchestration.assets import _pipeline_run_db as run_db
    from tests.test_batch_completion import seed

    monkeypatch.setattr("app.core.database.AsyncSessionLocal",
                        async_sessionmaker(engine, expire_on_commit=False))
    pipe = await seed(db_session, admin_user)
    pipe.schedule_type = "cron"
    occurrence = "2026-10-29T06:15:00+07:00"
    first = PipelineRun(pipeline_id=pipe.id, run_number=1, status="failed", triggered_by="reconcile",
                        run_metadata={"scheduled_occurrence": occurrence})
    db_session.add(first)
    await db_session.flush()
    second = PipelineRun(pipeline_id=pipe.id, run_number=2, status="failed", triggered_by="reconcile",
                         triggered_by_user=admin_user.id,
                         run_metadata={"scheduled_occurrence": occurrence,
                                    "readiness": {"ready": False, "failed_check_id": str(uuid4()),
                                                  "elapsed_s": 602}})
    db_session.add(second)
    await db_session.commit()

    context = await run_db._alert_context(str(second.id), "Readiness timeout sau 602s — check x chưa pass.")
    assert context["trigger"] == "reconcile" and context["attempt"] == 2
    assert context["occurrence"] == occurrence and context["scheduled"] is True
    assert context["kind"] == "source_not_ready" and context["readiness_wait_s"] == 602
    assert context["system"] == settings.TELEGRAM_SYSTEM_LABEL and context["tables_total"] == 0
    assert context["user"]
    # Nothing of this pipeline has loaded on its own: the reconciler would not retry it.
    assert context["reconcilable"] is False


@pytest.mark.asyncio
async def test_a_run_failing_while_being_prepared_still_reports_its_outcome(monkeypatch):
    # Its last catch-up attempt is the one the team hears about.
    from orchestration.assets import _pipeline_run_db as run_db
    from orchestration.jobs import pipeline_trigger

    class _Conn:
        def __init__(self, returned):
            self.returned = returned

        async def fetchval(self, *_a):
            return self.returned

        async def close(self):
            pass

    emitted, pending = [], []
    monkeypatch.setattr(run_db, "mark_telegram_pending", AsyncMock(side_effect=pending.append))

    async def emit(**kw):
        emitted.append(kw)

    monkeypatch.setattr(run_db, "_emit_pipeline_terminal_event", emit)
    for returned, status, expected in (("pipe-1", "failed", 1), (None, "failed", 0), ("pipe-1", "canceled", 0)):
        emitted.clear()
        monkeypatch.setattr("asyncpg.connect", AsyncMock(return_value=_Conn(returned)))
        await pipeline_trigger._fail_envelope("run-1", "Không xác nhận được schema Oracle", status=status)
        assert len(emitted) == expected, (returned, status)
    assert pending == ["run-1"]
