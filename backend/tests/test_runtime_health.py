"""Runtime health: cgroup reads, heartbeat staleness, OOM-kill detection."""

import json
import time

import pytest

from app.modules.monitoring import runtime_health as rh
from app.modules.monitoring.health_checker import (
    _detect_oom_kills,
    evaluate_runtime,
    service_label,
)


def _beat(component, *, age=0.0, ratio=None, oom=0):
    return rh.ComponentRuntime(
        component=component,
        hostname="host",
        pid=1,
        published_at="",
        age_seconds=age,
        stale=age > rh.HEARTBEAT_STALE_SEC,
        memory_used_bytes=None,
        memory_limit_bytes=None,
        memory_ratio=ratio,
        oom_kill_count=oom,
        limit_hit_count=0,
    )


# ── cgroup parsing ───────────────────────────────────────────────────────


def test_reads_cgroup_v2_including_oom_counter(tmp_path, monkeypatch):
    (tmp_path / "memory.current").write_text("1073741824\n")
    (tmp_path / "memory.max").write_text("2147483648\n")
    (tmp_path / "memory.events").write_text("low 0\nhigh 3\nmax 7\noom 2\noom_kill 5\n")
    monkeypatch.setattr(rh, "_CGROUP_V2", str(tmp_path))

    mem = rh.read_self_cgroup()

    assert mem.used_bytes == 1073741824
    assert mem.limit_bytes == 2147483648
    assert mem.used_ratio == pytest.approx(0.5)
    assert mem.oom_kill_count == 5
    assert mem.limit_hit_count == 7
    assert mem.cgroup_version == 2


def test_reclaimable_page_cache_is_not_counted_as_used(tmp_path, monkeypatch):
    """09/10: a 240 MB backup dump left the worker 'at 94%' for two hours
    while the process used ~160 MB of its 512 MB."""
    (tmp_path / "memory.current").write_text(str(480 * 2**20) + "\n")
    (tmp_path / "memory.max").write_text(str(512 * 2**20) + "\n")
    (tmp_path / "memory.events").write_text("oom_kill 0\n")
    (tmp_path / "memory.stat").write_text(
        f"anon {160 * 2**20}\nfile {320 * 2**20}\nactive_file {10 * 2**20}\n"
        f"inactive_file {310 * 2**20}\n"
    )
    monkeypatch.setattr(rh, "_CGROUP_V2", str(tmp_path))

    mem = rh.read_self_cgroup()

    assert mem.used_bytes == 170 * 2**20
    assert mem.used_ratio == pytest.approx(170 / 512)


def test_v1_working_set_excludes_inactive_cache(tmp_path, monkeypatch):
    monkeypatch.setattr(rh, "_CGROUP_V2", str(tmp_path / "absent"))
    v1 = tmp_path / "v1"
    v1.mkdir()
    (v1 / "memory.usage_in_bytes").write_text("1000\n")
    (v1 / "memory.limit_in_bytes").write_text("2000\n")
    (v1 / "memory.stat").write_text("total_inactive_file 400\n")
    monkeypatch.setattr(rh, "_CGROUP_V1_MEM", str(v1))

    mem = rh.read_self_cgroup()

    assert mem.used_bytes == 600 and mem.used_ratio == pytest.approx(0.3)


def test_unlimited_cgroup_reports_no_ratio(tmp_path, monkeypatch):
    """`memory.max` of "max" means uncapped — a ratio would be meaningless."""
    (tmp_path / "memory.current").write_text("1000\n")
    (tmp_path / "memory.max").write_text("max\n")
    (tmp_path / "memory.events").write_text("oom_kill 0\n")
    monkeypatch.setattr(rh, "_CGROUP_V2", str(tmp_path))

    mem = rh.read_self_cgroup()

    assert mem.limit_bytes is None
    assert mem.used_ratio is None


def test_v1_sentinel_limit_is_not_treated_as_a_real_cap(tmp_path, monkeypatch):
    monkeypatch.setattr(rh, "_CGROUP_V2", str(tmp_path / "absent"))
    v1 = tmp_path / "v1"
    v1.mkdir()
    (v1 / "memory.usage_in_bytes").write_text("2048\n")
    (v1 / "memory.limit_in_bytes").write_text("9223372036854771712\n")
    monkeypatch.setattr(rh, "_CGROUP_V1_MEM", str(v1))

    mem = rh.read_self_cgroup()

    assert mem.cgroup_version == 1
    assert mem.limit_bytes is None
    assert mem.used_ratio is None


def test_no_cgroup_returns_none(tmp_path, monkeypatch):
    monkeypatch.setattr(rh, "_CGROUP_V2", str(tmp_path / "nope"))
    monkeypatch.setattr(rh, "_CGROUP_V1_MEM", str(tmp_path / "also-nope"))

    assert rh.read_self_cgroup() is None


# ── heartbeat registry ───────────────────────────────────────────────────


class FakeRedis:
    def __init__(self, initial=None):
        self.store = dict(initial or {})

    async def set(self, key, value, ex=None, nx=False):
        if nx and key in self.store:
            return None
        self.store[key] = value
        return True

    async def get(self, key):
        return self.store.get(key)

    async def mget(self, keys):
        return [self.store.get(key) for key in keys]

    async def scan_iter(self, match):
        prefix = match.rstrip("*")
        for key in list(self.store):
            if key.startswith(prefix):
                yield key


@pytest.mark.asyncio
async def test_publish_then_read_roundtrip(tmp_path, monkeypatch):
    (tmp_path / "memory.current").write_text("500\n")
    (tmp_path / "memory.max").write_text("1000\n")
    (tmp_path / "memory.events").write_text("oom_kill 1\n")
    monkeypatch.setattr(rh, "_CGROUP_V2", str(tmp_path))
    redis = FakeRedis()

    await rh.publish_heartbeat(redis, "worker")
    beats = await rh.read_heartbeats(redis)

    assert len(beats) == 1
    assert beats[0].component == "worker"
    assert beats[0].memory_ratio == pytest.approx(0.5)
    assert beats[0].oom_kill_count == 1
    assert beats[0].stale is False


@pytest.mark.asyncio
async def test_old_heartbeat_is_stale_not_missing():
    """A dead component must remain visible as stale — a vanished key looks
    identical to one that never existed, and nothing would be reported."""
    stale_ts = time.time() - (rh.HEARTBEAT_STALE_SEC + 60)
    redis = FakeRedis(
        {
            f"{rh.HEARTBEAT_PREFIX}worker": json.dumps(
                {"component": "worker", "ts": stale_ts, "oom_kill_count": 0}
            )
        }
    )

    beats = await rh.read_heartbeats(redis)

    assert beats[0].stale is True
    assert beats[0].age_seconds > rh.HEARTBEAT_STALE_SEC


@pytest.mark.asyncio
async def test_unreadable_redis_yields_no_beats_rather_than_raising():
    class Broken:
        def scan_iter(self, match):
            raise RuntimeError("redis down")

    assert await rh.read_heartbeats(Broken()) == []


# ── evaluation ───────────────────────────────────────────────────────────


def test_stale_process_is_unhealthy():
    status = evaluate_runtime([_beat("api", age=999)], self_component="worker")

    assert status["process:api"] is False


def test_memory_pressure_flags_before_the_kill():
    status = evaluate_runtime([_beat("api", ratio=0.95)], self_component="worker")

    assert status["process:api"] is True
    assert status["memory:api"] is False


def test_healthy_component_passes_both_checks():
    status = evaluate_runtime([_beat("api", ratio=0.4)], self_component="worker")

    assert status["process:api"] is True
    assert status["memory:api"] is True


def test_worker_does_not_judge_its_own_liveness():
    """The health cron runs inside the worker, so a dead worker runs no checks
    at all — claiming health here would be reporting on a corpse."""
    status = evaluate_runtime([_beat("worker", ratio=0.1)], self_component="worker")

    assert status == {}


def test_dead_component_does_not_also_raise_a_memory_alert():
    status = evaluate_runtime([_beat("api", age=999, ratio=0.99)], self_component="worker")

    assert status["process:api"] is False
    assert "memory:api" not in status


def test_component_without_a_memory_limit_skips_the_memory_check():
    status = evaluate_runtime([_beat("api", ratio=None)], self_component="worker")

    assert status["process:api"] is True
    assert "memory:api" not in status


# ── OOM detection ────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_first_observation_records_baseline_without_alerting():
    """A fresh deploy must not page for every OOM in the container's history."""
    redis = FakeRedis()

    detected = await _detect_oom_kills(redis, [_beat("worker", oom=4)])

    assert detected == []
    assert redis.store["health:oomkill:worker"] == "4"


@pytest.mark.asyncio
async def test_counter_growth_reports_the_delta():
    redis = FakeRedis({"health:oomkill:worker": "4"})

    detected = await _detect_oom_kills(redis, [_beat("worker", oom=6)])

    assert detected == [("worker", 2)]


@pytest.mark.asyncio
async def test_unchanged_counter_is_silent():
    redis = FakeRedis({"health:oomkill:worker": "4"})

    assert await _detect_oom_kills(redis, [_beat("worker", oom=4)]) == []


@pytest.mark.asyncio
async def test_counter_reset_rebaselines_instead_of_going_deaf():
    """Recreating a container gives it a fresh cgroup, so the counter restarts
    at zero. Keeping the old baseline would silence every later kill."""
    redis = FakeRedis({"health:oomkill:worker": "4"})

    assert await _detect_oom_kills(redis, [_beat("worker", oom=0)]) == []
    assert redis.store["health:oomkill:worker"] == "0"

    detected = await _detect_oom_kills(redis, [_beat("worker", oom=1)])

    assert detected == [("worker", 1)]


# ── labels ───────────────────────────────────────────────────────────────


def test_namespaced_keys_get_readable_labels():
    assert service_label("process:worker") == "Worker nền"
    assert service_label("memory:api").startswith("Bộ nhớ")
    assert service_label("postgresql") == "PostgreSQL"
