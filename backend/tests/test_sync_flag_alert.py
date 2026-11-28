"""A store behind on its sync flags alerts after a long spell, and on recovery.

On the SingleStore platform, 04/11/2026 08:50: "3 lượt bảo trì liên tiếp
không ghi được bảng cờ — cờ của các bảng không còn được cập nhật", while
every flag on both stores was right: the ticks were rewriting unchanged rows. A store is behind only when it lacks
rows the records say it holds, and the alert names them.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from app.queue.tasks import sync_flag as task

T0 = datetime(2026, 11, 4, 1, 40, tzinfo=timezone.utc)  # 08:40 VN
OK = {"hist": 448, "flags": 498, "starrocks": "ok", "oracle": "ok"}
BEHIND = {
    "hist": 448, "flags": 498, "starrocks": "TimeoutError: ", "oracle": "ok",
    "sent": {"starrocks": {"hist": 0, "flags": 0, "pruned": 0, "behind": ["BI_X 04/11", "BI_Y 04/11"]}},
}


class _Redis:
    def __init__(self):
        self.values = {}

    async def set(self, key, value, ex=None, nx=False):
        if nx and key in self.values:
            return None
        self.values[key] = value
        return True

    async def get(self, key):
        return self.values.get(key)

    async def getdel(self, key):
        return self.values.pop(key, None)


@pytest.fixture
def sent(monkeypatch):
    calls = []

    async def alert(store, since, now, lag):
        calls.append(("behind", store, int((now - since).total_seconds() // 60), lag[store]["tables"]))

    async def recovered(store, since, now):
        calls.append(("recovered", store))

    monkeypatch.setattr(task, "_alert", alert)
    monkeypatch.setattr(task, "_recovered", recovered)
    monkeypatch.setattr(task, "_stores", lambda: ("starrocks", "oracle"))
    return calls


async def _ticks(redis, results, start=T0):
    for i, result in enumerate(results):
        await task._track(redis, result, start + timedelta(minutes=5 * i))


@pytest.mark.asyncio
async def test_a_store_behind_for_half_an_hour_alerts_once_then_every_six_hours(sent):
    await _ticks(_Redis(), [BEHIND] * 80)
    assert sent == [("behind", "starrocks", 30, ["BI_X 04/11", "BI_Y 04/11"]),
                    ("behind", "starrocks", 390, ["BI_X 04/11", "BI_Y 04/11"])]


@pytest.mark.asyncio
async def test_recovery_after_an_alert_says_so(sent):
    redis = _Redis()
    await _ticks(redis, [BEHIND] * 7 + [OK] + [BEHIND])
    assert sent == [("behind", "starrocks", 30, ["BI_X 04/11", "BI_Y 04/11"]), ("recovered", "starrocks")]


@pytest.mark.asyncio
async def test_a_short_spell_stays_quiet(sent):
    await _ticks(_Redis(), [BEHIND, BEHIND, OK, BEHIND, BEHIND, BEHIND, OK])
    assert sent == []


@pytest.mark.asyncio
async def test_nothing_to_send_is_not_behind_whatever_the_store(sent):
    # StarRocks slow, but no flag changed: nothing was owed to it.
    assert task._lagging(OK) == {}
    assert task._lagging({"skipped": "disabled"}) == {}
    await _ticks(_Redis(), [OK] * 10)
    assert sent == []


def test_what_counts_as_behind(monkeypatch):
    monkeypatch.setattr(task, "_stores", lambda: ("starrocks", "oracle"))
    assert task._lagging(BEHIND) == {"starrocks": {"why": "TimeoutError: ", "tables": ["BI_X 04/11", "BI_Y 04/11"]}}
    refused = {**OK, "sent": {"oracle": {"behind": ["HRM_PUBLIC_HR_JOB 04/11"]}}}
    assert task._lagging(refused) == {"oracle": {"why": None, "tables": ["HRM_PUBLIC_HR_JOB 04/11"]}}
    down = task._lagging({"error": "pg down"})
    assert set(down) == {"starrocks", "oracle"} and "pg down" in down["oracle"]["why"]


@pytest.mark.asyncio
async def test_the_alert_names_the_tables_and_says_the_other_store_is_current(monkeypatch):
    monkeypatch.setattr(task, "_stores", lambda: ("starrocks", "oracle"))
    events = []

    async def emit(event):
        events.append(event)

    import app.modules.notifications.emit as emit_module
    monkeypatch.setattr(emit_module, "emit_event_standalone", emit)
    lag = task._lagging(BEHIND)
    await task._alert("starrocks", T0, T0 + timedelta(minutes=35), lag)
    body = events[0].body
    assert events[0].title == "Bảng cờ Lake trên StarRocks chậm cập nhật"
    assert "Từ 08:40 04/11 (35 phút)" in body and "2 bảng-ngày" in body
    assert "• BI_X 04/11" in body and "Lỗi: TimeoutError" in body
    assert "DB61 (TBL_SYNC_FLAG_SR): vẫn cập nhật đủ." in body


@pytest.mark.asyncio
async def test_the_alert_never_fails_the_sync(sent):
    class _Broken:
        async def set(self, *a, **kw):
            raise ConnectionError("redis down")

        async def getdel(self, key):
            raise ConnectionError("redis down")

    await task._track(_Broken(), BEHIND)
    await task._track(_Broken(), OK)
    await task._track(None, BEHIND)
