"""What the period audit tells the chat, and how often.

02/11/2026 both chats got "Kiểm kỳ đã nạp: 3 kỳ lệch nguồn" every ten minutes
for hours: the source rewrote two columns over 25 days of one table and each
tick that queued its one reload posted. Now: one message when a table differs,
a reply with sound only when a period needs a person, a quiet reply when done.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import text

from app.modules.notifications import operational as op
from app.modules.notifications.batch_message import (
    format_period_audit_alert,
    is_period_audit_event,
    period_text,
    plan_period_audit_message,
)
from app.modules.notifications.schemas import NotificationEvent
from app.modules.period_audit import service as svc
from tests.test_batch_alert_incidents import _Store, _wire
from tests.test_period_audit_db import _audit_row, _day, accs, audits  # noqa: F401 — fixtures

UTC = timezone.utc
TABLE = "BI_OCDM_STAGE_BI_DDM_SUBSCRIPTION_LOG"
OCTOBER = [f"202610{d:02d}" for d in range(7, 24)]


def _ev(**data):
    body = dict(
        phase="open", mode="repair", system="SS", pipeline="BI_DAILY_INCREMENTAL", table=TABLE,
        periods=OCTOBER, columns=["ACCT_KEY", "ACCS_MTHD_KEY"], rows_differ=0, stuck=[],
        fixed=0, left=[], per_day=10, lookback_days=35,
    )
    body.update(data)
    return NotificationEvent(
        event_type="RECONCILIATION_UNMATCH", severity="info" if body["phase"] == "closed" else "warning",
        resource_type="pipeline_table", resource_id="t-1", resource_name=TABLE,
        title="x", action_url="/pipelines/p-1",
        event_metadata={"kind": "period_audit", "period_audit": body,
                        "dedupe": f"{body['phase']}:o:{len(body['stuck'])}"},
    )


STUCK = [{"period": "20261022", "why": "đã tự nạp lại, vẫn lệch"}]


def test_periods_read_the_way_the_team_says_them():
    assert period_text("20261007") == "07/10"
    assert period_text("202609") == "09/2026"
    assert period_text("*") == "toàn bảng"


def test_the_opening_message_names_the_table_the_periods_and_who_acts():
    text_ = format_period_audit_alert(_ev())
    assert text_.startswith("🔍 <b>LỆCH NGUỒN</b> · <b>BI_DAILY_INCREMENTAL</b> · SS\n")
    assert f"Bảng {TABLE}: 17 kỳ (07/10 → 23/10) đã nạp khác nguồn hiện tại." in text_
    assert "Số dòng vẫn khớp; khác ở cột ACCT_KEY, ACCS_MTHD_KEY." in text_
    assert "tự nạp lại từng kỳ (tối đa 10 lượt/ngày), không cần làm gì" in text_
    assert "Mở pipeline" in text_ and "Đối tượng" not in text_ and "Cần người xem" not in text_


def test_a_few_periods_are_listed_and_report_mode_says_reload_by_hand():
    text_ = format_period_audit_alert(_ev(mode="report", periods=["20261008", "20261009"], rows_differ=1))
    assert "2 kỳ đã nạp khác nguồn hiện tại — kỳ 08/10, 09/10." in text_
    assert "Số dòng khác ở 1 kỳ; cột khác: ACCT_KEY, ACCS_MTHD_KEY." in text_
    assert "Chế độ chỉ báo cáo" in text_ and "tự nạp lại từng kỳ" not in text_


def test_needs_a_person_and_closed_read_as_one_line_replies():
    stuck = format_period_audit_alert(_ev(phase="stuck", periods=[], stuck=STUCK))
    assert stuck.startswith(f"↪ ⚠️ Cần người xem · {TABLE}:\n• kỳ 22/10: đã tự nạp lại, vẫn lệch\n")
    closed = format_period_audit_alert(_ev(phase="closed", periods=[], fixed=17))
    assert closed == f"✅ Hết lệch nguồn · {TABLE}: 17 kỳ đã khớp lại."
    left = format_period_audit_alert(_ev(phase="closed", periods=[], fixed=15, left=["20260922", "20260923"]))
    assert "Còn 22/09, 23/09 cũ hơn 35 ngày vẫn lệch" in left


def test_the_plan_opens_replies_with_sound_only_for_a_person_and_closes_quietly():
    opened = plan_period_audit_message(_ev(), None)
    assert opened.reply_to is None and opened.silent is False and opened.incident["message_id"] is None
    incident = {"message_id": 7, "opened_at": "x"}
    stuck = plan_period_audit_message(_ev(phase="stuck", stuck=STUCK), incident)
    assert stuck.reply_to == 7 and stuck.silent is False and stuck.incident["message_id"] == 7
    closed = plan_period_audit_message(_ev(phase="closed", fixed=17), incident)
    assert closed.reply_to == 7 and closed.silent is True and closed.incident is None
    # The thread expired (a spell longer than its TTL): still said, on its own.
    assert plan_period_audit_message(_ev(phase="closed"), None).reply_to is None


def test_another_unmatch_event_keeps_the_generic_text():
    other = NotificationEvent(event_type="RECONCILIATION_UNMATCH", severity="warning", resource_type="pipeline",
                              resource_id="p-1", title="⚠️ Đối soát chênh lệch: X", body="b")
    assert not is_period_audit_event(other)
    assert op.format_message(other, "failure").startswith("⚠️ <b>Đối soát chênh lệch: X</b>")


@pytest.mark.asyncio
async def test_a_table_is_one_thread_and_closing_right_after_opening_is_not_a_repeat(monkeypatch):
    store, calls = _wire(monkeypatch)
    await op._dispatch_operational_event(None, _ev(), {})
    await op._dispatch_operational_event(None, _ev(phase="stuck", stuck=STUCK), {})
    await op._dispatch_operational_event(None, _ev(phase="closed", fixed=17), {})
    assert [(c["reply_to"], c["silent"]) for c in calls] == [(None, False), (101, False), (101, True)]
    assert not [k for k in store.data if k.startswith(op._INCIDENT_PREFIX)]


# ─── when the audit speaks ───────────────────────────────────────────────

def _row(**kw):
    row = dict(unresolved=False, repair_count=0, repair_status=None, validated_at=None,
               repair_requested_at=None, validations=1, loaded_at=None)
    row.update(kw)
    return row


def test_a_period_needs_a_person_once_the_audit_has_spent_its_reload():
    now = datetime.now(UTC)
    asked = now - timedelta(hours=1)
    assert svc._needs_person(_row()) is None
    assert svc._needs_person(_row(unresolved=True)) == "đã tự nạp lại, vẫn lệch"
    # Queued or running: the comparison after it decides.
    assert svc._needs_person(_row(repair_count=1, repair_status="running", repair_requested_at=asked,
                                  validated_at=now)) is None
    assert svc._needs_person(_row(repair_count=1, repair_status="success", repair_requested_at=asked,
                                  validated_at=asked - timedelta(minutes=5))) is None
    assert svc._needs_person(_row(repair_count=1, repair_status="failed", repair_requested_at=asked)) \
        == "lượt tự nạp lại bị lỗi"
    # Matched after its reload, then the source changed again: no second reload comes.
    assert svc._needs_person(_row(repair_count=1, repair_status="success", repair_requested_at=asked,
                                  validated_at=now)) == "đã tự nạp lại, vẫn lệch"


class _Told(_Store):
    async def mget(self, keys):
        return [self.data.get(k) for k in keys]


@pytest.mark.asyncio
async def test_a_spell_is_one_message_a_reply_for_a_person_and_a_quiet_close(db_session, audits, accs, monkeypatch):
    _pipe, table, audited = accs
    store = _Told()
    monkeypatch.setattr("redis.asyncio.from_url", lambda *a, **k: store)
    sent: list[NotificationEvent] = []

    async def emit(event):
        sent.append(event)

    monkeypatch.setattr("app.modules.notifications.emit.emit_event_standalone", emit)
    old = datetime.now(UTC) - timedelta(days=5)
    first, second = _day(3), _day(4)

    async def tick():
        before = len(sent)
        await svc.notify(db_session, [audited], "repair")
        return sent[before:]

    async def set_(period, **cols):
        assignments = ", ".join(f"{c} = :{c}" for c in cols)
        await db_session.execute(text(f"UPDATE batch_period_audits SET {assignments} "
                                      "WHERE pipeline_table_id = :t AND period = :p"),
                                 {"t": table.id, "p": period, **cols})
        await db_session.commit()

    # Seen once on an old load: could be the source mid-write — wait for the second look.
    await _audit_row(db_session, table.id, first, state="mismatch", validations=1, loaded_at=old,
                     rows_source=10, rows_target=10, diff='[{"column": "ACCT_KEY"}]')
    assert await tick() == []
    await set_(first, validations=2)
    [opened] = await tick()
    data = opened.event_metadata["period_audit"]
    assert (data["phase"], data["periods"], data["columns"]) == ("open", [first], ["ACCT_KEY"])
    assert opened.resource_id == str(table.id) and opened.title == "ACCS: 1 kỳ lệch nguồn"
    assert await tick() == []

    # More periods turning up and reloads putting them right: silence.
    await _audit_row(db_session, table.id, second, state="mismatch", validations=1, loaded_at=old)
    assert await tick() == []
    await set_(first, state="match")
    assert await tick() == []

    # The reload did not fix it: one reply, once.
    now = datetime.now(UTC)
    await set_(second, repair_count=1, repair_requested_at=now - timedelta(hours=1), validated_at=now,
               unresolved=True)
    [stuck] = await tick()
    assert stuck.event_metadata["period_audit"]["stuck"] == [{"period": second, "why": "đã tự nạp lại, vẫn lệch"}]
    assert await tick() == []

    await set_(second, state="match", unresolved=False)
    [closed] = await tick()
    assert closed.event_metadata["period_audit"]["fixed"] == 2 and closed.severity == "info"
    assert len({e.event_metadata["dedupe"] for e in sent}) == 3
    assert await tick() == [] and not store.data
