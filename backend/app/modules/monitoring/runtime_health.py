"""Per-process runtime health: cgroup memory + cross-process heartbeats.

Why this exists
---------------
`health_collector` probes *dependencies* (PG, Redis, Dagster).
Nothing watched the platform's own processes, so an OOM-killed container was
invisible: `host_memory` only fires above 95% of the whole host, which a 2 GB
container never reaches on a 31 GB box.

Worse, `health_check_cron` runs inside the arq worker. When that worker dies
the health checking dies with it — the one failure mode guaranteed to go
unreported. So every process publishes a heartbeat and the watchers are
mutual: the worker cron checks the API, and a Dagster sensor (separate
container) checks the worker.

Reading our own cgroup
----------------------
A container can read its own limits under /sys/fs/cgroup without any docker
socket or cAdvisor sidecar. cgroup v2 exposes `memory.current`, `memory.max`
and — crucially — `memory.events`, whose `oom_kill` counter records that the
kernel killed a process in *this* cgroup. That counter is the only durable
evidence an OOM happened: by the time anything polls, the victim is gone.

Falls back to cgroup v1 paths, and degrades to None when neither is readable
(bare metal, rootless, macOS dev) so callers just skip the check.
"""
from __future__ import annotations

import json
import os
import socket
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timezone

import structlog

log = structlog.get_logger(__name__)

HEARTBEAT_PREFIX = "dp:runtime:hb:"
# A dead component must stay *visible* as stale, not vanish — a key that
# expired looks identical to a component that never existed, and the watchers
# would stop reporting the outage they exist to report. So the TTL outlives
# the staleness threshold by a wide margin; it only reaps components that were
# genuinely retired.
HEARTBEAT_TTL_SEC = 86_400
# A component is "stale" well before its key expires — expiry is the backstop,
# staleness is the signal. 3× the 30 s publish cadence plus slack.
HEARTBEAT_STALE_SEC = 150
# Memory headroom below which we warn. Above ~90% of the cgroup limit the
# kernel is already reclaiming hard and the next allocation spike is the OOM.
MEMORY_WARN_RATIO = 0.90

_CGROUP_V2 = "/sys/fs/cgroup"
_CGROUP_V1_MEM = "/sys/fs/cgroup/memory"


@dataclass
class CgroupMemory:
    used_bytes: int
    limit_bytes: int | None
    used_ratio: float | None
    oom_kill_count: int
    limit_hit_count: int
    cgroup_version: int


@dataclass
class ComponentRuntime:
    component: str
    hostname: str
    pid: int
    published_at: str
    age_seconds: float
    stale: bool
    memory_used_bytes: int | None
    memory_limit_bytes: int | None
    memory_ratio: float | None
    oom_kill_count: int
    limit_hit_count: int


def _read_int(path: str) -> int | None:
    try:
        with open(path) as handle:
            raw = handle.read().strip()
    except OSError:
        return None
    if raw == "max":
        return None
    try:
        return int(raw)
    except ValueError:
        return None


def _read_events(path: str) -> dict[str, int]:
    """Parse the `key value` lines of memory.events / memory.events.local."""
    result: dict[str, int] = {}
    try:
        with open(path) as handle:
            for line in handle:
                parts = line.split()
                if len(parts) == 2:
                    try:
                        result[parts[0]] = int(parts[1])
                    except ValueError:
                        continue
    except OSError:
        return {}
    return result


def read_self_cgroup() -> CgroupMemory | None:
    """Memory usage, limit and OOM-kill count for the calling process's cgroup.

    Returns None when no cgroup memory controller is readable, which callers
    treat as "not containerised" rather than "unhealthy".
    """
    used = _read_int(f"{_CGROUP_V2}/memory.current")
    if used is not None:
        # The working set, as `docker stats`, cAdvisor and the kubelet count
        # it: page cache the kernel can drop without anyone noticing is not
        # memory the process holds. `memory.current` alone kept the worker at
        # 94% for two hours after the 01:40 backup wrote its 240 MB dumps
        # (09/10), while the process itself used ~160 MB.
        stat = _read_events(f"{_CGROUP_V2}/memory.stat")
        used = max(0, used - stat.get("inactive_file", 0))
        limit = _read_int(f"{_CGROUP_V2}/memory.max")
        events = _read_events(f"{_CGROUP_V2}/memory.events")
        return CgroupMemory(
            used_bytes=used,
            limit_bytes=limit,
            used_ratio=(used / limit) if limit else None,
            oom_kill_count=events.get("oom_kill", 0),
            limit_hit_count=events.get("max", 0),
            cgroup_version=2,
        )

    used = _read_int(f"{_CGROUP_V1_MEM}/memory.usage_in_bytes")
    if used is None:
        return None
    v1_stat = _read_events(f"{_CGROUP_V1_MEM}/memory.stat")
    used = max(0, used - v1_stat.get("total_inactive_file", 0))
    limit = _read_int(f"{_CGROUP_V1_MEM}/memory.limit_in_bytes")
    # v1 reports "no limit" as a sentinel near 2^63 rather than the string
    # "max"; anything past a petabyte is that sentinel, not a real cap.
    if limit is not None and limit > (1 << 50):
        limit = None
    v1_events = _read_events(f"{_CGROUP_V1_MEM}/memory.oom_control")
    return CgroupMemory(
        used_bytes=used,
        limit_bytes=limit,
        used_ratio=(used / limit) if limit else None,
        oom_kill_count=v1_events.get("oom_kill", 0),
        limit_hit_count=0,
        cgroup_version=1,
    )


async def publish_heartbeat(redis, component: str) -> None:
    """Record that `component` is alive, with its current memory position.

    Fail-soft by design: a component that cannot reach Redis must keep doing
    its real work. The watchers will see the stale heartbeat and report it,
    which is the correct outcome — Redis being down is itself an incident.
    """
    mem = read_self_cgroup()
    payload = {
        "component": component,
        "hostname": socket.gethostname(),
        "pid": os.getpid(),
        "published_at": datetime.now(timezone.utc).isoformat(),
        "ts": time.time(),
        "memory_used_bytes": mem.used_bytes if mem else None,
        "memory_limit_bytes": mem.limit_bytes if mem else None,
        "memory_ratio": mem.used_ratio if mem else None,
        "oom_kill_count": mem.oom_kill_count if mem else 0,
        "limit_hit_count": mem.limit_hit_count if mem else 0,
    }
    try:
        await redis.set(
            f"{HEARTBEAT_PREFIX}{component}",
            json.dumps(payload),
            ex=HEARTBEAT_TTL_SEC,
        )
    except Exception:  # noqa: BLE001
        log.debug("runtime_heartbeat.publish_failed", component=component)


async def read_heartbeats(redis) -> list[ComponentRuntime]:
    """All components that have published a heartbeat, newest state first."""
    result: list[ComponentRuntime] = []
    try:
        keys = [key async for key in redis.scan_iter(f"{HEARTBEAT_PREFIX}*")]
    except Exception:  # noqa: BLE001
        log.debug("runtime_heartbeat.scan_failed")
        return result
    if not keys:
        return result
    try:
        raws = await redis.mget(keys)
    except Exception:  # noqa: BLE001
        log.debug("runtime_heartbeat.mget_failed")
        return result

    now = time.time()
    for raw in raws:
        if not raw:
            continue
        try:
            data = json.loads(raw)
        except (TypeError, ValueError):
            continue
        age = max(0.0, now - float(data.get("ts") or 0))
        result.append(
            ComponentRuntime(
                component=str(data.get("component") or "unknown"),
                hostname=str(data.get("hostname") or ""),
                pid=int(data.get("pid") or 0),
                published_at=str(data.get("published_at") or ""),
                age_seconds=round(age, 1),
                stale=age > HEARTBEAT_STALE_SEC,
                memory_used_bytes=data.get("memory_used_bytes"),
                memory_limit_bytes=data.get("memory_limit_bytes"),
                memory_ratio=data.get("memory_ratio"),
                oom_kill_count=int(data.get("oom_kill_count") or 0),
                limit_hit_count=int(data.get("limit_hit_count") or 0),
            )
        )
    result.sort(key=lambda item: item.component)
    return result


def runtime_to_dict(items: list[ComponentRuntime]) -> list[dict]:
    return [asdict(item) for item in items]


WATCHER_PREFIX = "dp:runtime:watcher:"


async def observing_long_enough(redis, watcher: str) -> bool:
    """Whether `watcher` has looked without a break for longer than the
    staleness threshold, so a stale heartbeat really means a silent process.

    Heartbeat age is wall-clock time. When the host is suspended (a lab VM
    whose host slept) or the clock is stepped, every heartbeat reads hours
    old the moment the watcher wakes, before any process had a chance to
    publish — and arq then replays the missed cron minutes back to back.
    That paged "API / Dagster daemon KHÔNG PHẢN HỒI" within 5–10 s of the
    clock step on 01/12 and 02/12/2026 with nothing wrong. A gap in the
    watcher's own runs longer than the threshold (or a clock running
    backwards) restarts its observation window; no stale verdict until the
    window is older than the threshold. The same holds on first start.

    Fail-open (True) when Redis is unreachable: heartbeats are unreadable
    then anyway, and Redis being down is reported on its own.
    """
    key = f"{WATCHER_PREFIX}{watcher}"
    now = time.time()
    try:
        state = await redis.hgetall(key) or {}
        last = float(state.get("last") or 0)
        since = float(state.get("since") or 0)
        if not last or not since or now < last or now - last > HEARTBEAT_STALE_SEC:
            since = now
        await redis.hset(key, mapping={"last": str(now), "since": str(since)})
        await redis.expire(key, HEARTBEAT_TTL_SEC)
    except Exception:  # noqa: BLE001
        log.debug("runtime_watcher.state_failed", watcher=watcher)
        return True
    return now - since > HEARTBEAT_STALE_SEC
