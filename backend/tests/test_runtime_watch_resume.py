"""Liveness watchers after a suspended host / stepped clock (2026-12-02).

On 01/12 and 02/12 the lab VM woke up, the clock stepped forward hours, and
within 5–10 s "API / Dagster daemon KHÔNG PHẢN HỒI" paged although nothing
was wrong: every heartbeat read hours old, and arq replayed the missed cron
minutes back to back so three "consecutive" failures came in seconds.
"""
from __future__ import annotations

import sys
import types

import pytest

from app.modules.monitoring import health_checker as hc
from app.modules.monitoring import runtime_health as rh


class FakeRedis:
    def __init__(self):
        self.kv: dict[str, str] = {}
        self.hashes: dict[str, dict[str, str]] = {}

    async def set(self, key, value, ex=None, nx=False):
        if nx and key in self.kv:
            return None
        self.kv[key] = value
        return True

    async def get(self, key):
        return self.kv.get(key)

    async def exists(self, key):
        return int(key in self.kv)

    async def delete(self, *keys):
        removed = 0
        for key in keys:
            removed += int(self.kv.pop(key, None) is not None)
        return removed

    async def hgetall(self, key):
        return dict(self.hashes.get(key, {}))

    async def hset(self, key, mapping):
        self.hashes.setdefault(key, {}).update(mapping)

    async def expire(self, key, seconds):
        return True

    async def mget(self, keys):
        return [self.kv.get(k) for k in keys]

    async def scan_iter(self, match):
        prefix = match.rstrip("*")
        for key in list(self.kv):
            if key.startswith(prefix):
                yield key

    async def aclose(self):
        return None


class Clock:
    def __init__(self, now: float):
        self.now = now

    def __call__(self) -> float:
        return self.now


@pytest.mark.asyncio
async def test_no_stale_verdict_until_the_watcher_has_watched_long_enough(monkeypatch):
    redis = FakeRedis()
    clock = Clock(1_000_000.0)
    monkeypatch.setattr(rh.time, "time", clock)

    assert await rh.observing_long_enough(redis, "w") is False  # first start
    clock.now += 60
    assert await rh.observing_long_enough(redis, "w") is False
    clock.now += 60
    assert await rh.observing_long_enough(redis, "w") is False  # 120 s < 150 s
    clock.now += 60
    assert await rh.observing_long_enough(redis, "w") is True  # 180 s watched


@pytest.mark.asyncio
async def test_a_gap_in_the_watchers_own_runs_restarts_the_window(monkeypatch):
    redis = FakeRedis()
    clock = Clock(1_000_000.0)
    monkeypatch.setattr(rh.time, "time", clock)
    for _ in range(4):
        await rh.observing_long_enough(redis, "w")
        clock.now += 60
    assert await rh.observing_long_enough(redis, "w") is True

    clock.now += 6 * 3600  # host suspended overnight, clock stepped on resume
    assert await rh.observing_long_enough(redis, "w") is False
    clock.now += 1
    assert await rh.observing_long_enough(redis, "w") is False  # catch-up replay

    clock.now -= 3600  # clock stepped backwards
    assert await rh.observing_long_enough(redis, "w") is False


@pytest.mark.asyncio
async def test_catch_up_replays_of_the_health_cron_are_skipped(monkeypatch):
    redis = FakeRedis()
    collected: list[int] = []

    async def collect():
        collected.append(1)
        return {}

    async def snap(*_a, **_k):
        return None

    monkeypatch.setitem(sys.modules, "app.modules.monitoring.health_collector",
                        types.SimpleNamespace(collect_health_metrics=collect))
    monkeypatch.setitem(sys.modules, "app.modules.monitoring.health_snapshot",
                        types.SimpleNamespace(write_snapshot=snap))
    monkeypatch.setattr(hc.aioredis, "from_url", lambda *a, **k: redis)
    monkeypatch.setattr(hc, "_dispatch_alert", lambda *a, **k: None)

    for _ in range(5):  # arq replaying five missed minutes back to back
        await hc.health_check_cron({})

    assert collected == [1]


@pytest.mark.asyncio
async def test_stale_heartbeats_right_after_resume_do_not_page(monkeypatch):
    redis = FakeRedis()
    clock = Clock(2_000_000.0)
    monkeypatch.setattr(rh.time, "time", clock)
    # API and daemon last published before the host went to sleep.
    for component in ("api", "dagster_daemon"):
        redis.kv[f"{rh.HEARTBEAT_PREFIX}{component}"] = (
            f'{{"component": "{component}", "ts": {clock.now - 6 * 3600}}}'
        )
    sent: list[tuple[str, str]] = []

    async def collect():
        return {}

    async def snap(*_a, **_k):
        return None

    monkeypatch.setitem(sys.modules, "app.modules.monitoring.health_collector",
                        types.SimpleNamespace(collect_health_metrics=collect))
    monkeypatch.setitem(sys.modules, "app.modules.monitoring.health_snapshot",
                        types.SimpleNamespace(write_snapshot=snap))
    monkeypatch.setattr(hc.aioredis, "from_url", lambda *a, **k: redis)
    monkeypatch.setattr(hc, "_dispatch_alert", lambda service, state, *a: sent.append((service, state)))

    for _ in range(3):
        redis.kv.pop(hc.RUN_GUARD_KEY, None)  # a minute apart
        await hc.health_check_cron({})
        clock.now += 1

    assert not [s for s in sent if s[0].startswith("process:")]


@pytest.mark.asyncio
async def test_watchdog_pages_once_per_incident_and_reports_recovery(monkeypatch):
    from orchestration.sensors import runtime_watchdog as wd

    redis = FakeRedis()
    stale = rh.ComponentRuntime(
        component="worker", hostname="h", pid=1, published_at="", age_seconds=900,
        stale=True, memory_used_bytes=None, memory_limit_bytes=None,
        memory_ratio=None, oom_kill_count=0, limit_hit_count=0,
    )
    fresh = rh.ComponentRuntime(
        component="worker", hostname="h", pid=1, published_at="", age_seconds=5,
        stale=False, memory_used_bytes=None, memory_limit_bytes=None,
        memory_ratio=None, oom_kill_count=0, limit_hit_count=0,
    )

    async def run(beats, steady=True):
        alerts: list = []
        summary = {"checked": 0, "stale": [], "memory_pressure": [], "errors": 0}
        await wd._evaluate(redis, beats, steady, summary, alerts)
        return [a.title for a in alerts]

    assert await run([stale], steady=False) == []  # just woke up: no verdict
    first = await run([stale])
    assert len(first) == 1 and "không phản hồi" in first[0]
    assert await run([stale]) == []  # still down: no page every minute
    recovered = await run([fresh])
    assert len(recovered) == 1 and "hoạt động lại" in recovered[0]
    assert await run([fresh]) == []
