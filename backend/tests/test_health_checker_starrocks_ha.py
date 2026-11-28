"""StarRocks HA health: one dead FE/CN must alert even while the cluster serves.

27/11/2026: one FE sat "not ready" for 2h; `starrocks` stayed healthy because
it needs only one live FE, so nothing was sent.
"""
from __future__ import annotations

import pytest

from app.modules.monitoring import health_checker as hc


def _sr(fe_alive=(True, True, True), cn_alive=(True, True, True, True)) -> dict:
    return {
        "frontends": [
            {"name": f"fe{i}", "host": f"10.0.0.{12 + i}", "alive": a}
            for i, a in enumerate(fe_alive)
        ],
        "backends": [],
        "compute_nodes": [
            {"name": str(i), "host": f"10.0.0.{10 + i}", "alive": a}
            for i, a in enumerate(cn_alive)
        ],
    }


def test_all_alive_is_healthy_and_ha():
    status = hc.evaluate_services({"starrocks": _sr()})
    assert status["starrocks"] is True
    assert status["starrocks_ha"] is True


def test_one_fe_down_is_degraded_not_down():
    sr = _sr(fe_alive=(False, True, True))
    status = hc.evaluate_services({"starrocks": sr})
    assert status["starrocks"] is True
    assert status["starrocks_ha"] is False
    assert hc.starrocks_down_nodes(sr) == ["FE 10.0.0.12"]


def test_one_cn_down_is_degraded():
    sr = _sr(cn_alive=(True, False, True, True))
    status = hc.evaluate_services({"starrocks": sr})
    assert status["starrocks_ha"] is False
    assert hc.starrocks_down_nodes(sr) == ["CN 10.0.0.11"]


def test_full_outage_alerts_once_not_twice():
    status = hc.evaluate_services({"starrocks": _sr(fe_alive=(False, False, False))})
    assert status["starrocks"] is False
    assert "starrocks_ha" not in status
    assert "starrocks_ha" not in hc.evaluate_services({"starrocks": None})


@pytest.mark.asyncio
async def test_degraded_alert_names_the_node(monkeypatch):
    sent: list[tuple[str, str]] = []

    async def fake_in_app(title, body, is_down):
        sent.append((title, body))

    async def fake_telegram(title, body):
        return None

    monkeypatch.setattr(hc, "_send_in_app", fake_in_app)
    monkeypatch.setattr(hc, "_send_telegram", fake_telegram)
    metrics = {"starrocks": _sr(fe_alive=(False, True, True))}

    await hc._send_alert("starrocks_ha", "down", hc._alert_detail("starrocks_ha", metrics))
    await hc._send_alert("starrocks_ha", "recovered")

    (down_title, down_body), (ok_title, _ok_body) = sent
    assert down_title == "🔴 StarRocks FE/CN DEGRADED"
    assert "FE 10.0.0.12" in down_body
    assert ok_title == "🟢 StarRocks FE/CN RECOVERED"


class _FakeRedis:
    def __init__(self):
        self.kv: dict[str, str] = {}

    async def get(self, k):
        return self.kv.get(k)

    async def set(self, k, v, ex=None):
        self.kv[k] = v

    async def exists(self, k):
        return int(k in self.kv)

    async def delete(self, *ks):
        for k in ks:
            self.kv.pop(k, None)

    async def aclose(self):
        return None


@pytest.mark.asyncio
async def test_slow_send_does_not_block_cron_or_refire(monkeypatch):
    """27/11: the send outlived the 30 s cron timeout, so the alert re-fired every minute."""
    import asyncio
    import sys
    import types

    fake = _FakeRedis()
    metrics = {"starrocks": _sr(fe_alive=(False, True, True))}
    sends: list[str] = []
    release = asyncio.Event()

    async def slow_send(service, state, detail=None):
        if service == "starrocks_ha":  # the fake metrics leave other services "down" too
            sends.append(f"{service}:{state}")
        await release.wait()

    async def collect():
        return metrics

    async def snap(*a, **k):
        return None

    monkeypatch.setitem(sys.modules, "app.modules.monitoring.health_collector",
                        types.SimpleNamespace(collect_health_metrics=collect))
    monkeypatch.setitem(sys.modules, "app.modules.monitoring.health_snapshot",
                        types.SimpleNamespace(write_snapshot=snap))
    monkeypatch.setattr(hc.aioredis, "from_url", lambda *a, **k: fake)
    monkeypatch.setattr(hc, "_send_alert", slow_send)

    for _ in range(5):  # five ticks while the first send is still hanging
        await asyncio.wait_for(hc.health_check_cron({}), timeout=1)
        await asyncio.sleep(0)

    assert sends == ["starrocks_ha:down"]
    assert fake.kv.get("health:alerted:starrocks_ha") == "1"

    metrics["starrocks"] = _sr()
    await asyncio.wait_for(hc.health_check_cron({}), timeout=1)
    await asyncio.sleep(0)
    assert sends == ["starrocks_ha:down", "starrocks_ha:recovered"]
    assert "health:alerted:starrocks_ha" not in fake.kv
    release.set()
    await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_each_service_gets_its_own_telegram_dedupe_key(monkeypatch):
    """Two services failing within the 10 min window must both reach Telegram."""
    import sys
    import types

    from app.modules.notifications.operational import _dedupe_key

    events = []

    async def fake_emit(event):
        events.append(event)

    monkeypatch.setitem(sys.modules, "app.modules.notifications.emit",
                        types.SimpleNamespace(emit_event_standalone=fake_emit))
    await hc._send_alert("starrocks_ha", "down", "FE 10.0.0.12")
    await hc._send_alert("dagster", "down")

    keys = {_dedupe_key(e, "infra") for e in events}
    assert len(events) == 2 and len(keys) == 2
