"""System health auto-checker — arq cron task every 60s.

Collects metrics, compares with previous state in Redis, debounces flapping,
and sends alerts (in-app + Telegram) on sustained state changes.

Design:
- 3 consecutive failures → alert (avoids flapping noise)
- Redis tracks fail counts + alerted flags (self-contained, no PG needed for state)
- Telegram sent directly via httpx (works even when PG is down)
- in-app via emit_event_standalone (graceful fail if PG unreachable)
"""
from __future__ import annotations

import asyncio
import time

import httpx
import structlog
import redis.asyncio as aioredis

from app.core.config import settings
from app.modules.monitoring.runtime_health import (
    MEMORY_WARN_RATIO,
    ComponentRuntime,
    observing_long_enough,
    publish_heartbeat,
    read_heartbeats,
)

log = structlog.get_logger()

FAIL_THRESHOLD = 3
FAIL_PREFIX = "health:fail:"
ALERT_PREFIX = "health:alerted:"
ALERT_COOLDOWN = 3600
OOM_SEEN_PREFIX = "health:oomkill:"
# arq computes a cron's next run from the previous *scheduled* run, so after a
# clock step or a suspended host it replays every missed minute back to back.
# Three of those replays in a few seconds met the 3-consecutive-failures rule
# that is meant to span ~3 minutes. One check per window, the rest skipped.
RUN_GUARD_KEY = "health:check:guard"
RUN_GUARD_SEC = 30

# This cron runs inside the arq worker, so the worker cannot judge its own
# liveness — a dead worker runs no checks. The Dagster daemon's
# `runtime_watchdog` sensor covers it from another container; here it is
# skipped so no health is claimed that cannot be observed.
SELF_COMPONENT = "worker"


def evaluate_services(metrics: dict) -> dict[str, bool]:
    """Derive per-service healthy/unhealthy from raw metrics."""
    status: dict[str, bool] = {}

    status["postgresql"] = metrics.get("pg_connections") is not None
    status["redis"] = metrics.get("redis_memory_bytes") is not None
    status["minio"] = metrics.get("minio_buckets") is not None

    sr = metrics.get("starrocks")
    if sr and isinstance(sr, dict):
        fes = sr.get("frontends", [])
        bes = sr.get("backends", [])
        cns = sr.get("compute_nodes", [])
        # [2026-06-02] StarRocks UP = FE alive AND (BE alive OR CN alive).
        # Cụm 4.0 shared-data dùng COMPUTE NODES (không có BE) → chấp nhận CN,
        # tránh báo DOWN giả + bắn alert CRITICAL giả mỗi giờ.
        fe_ok = bool(fes and any(f.get("alive") for f in fes))
        worker_ok = any(b.get("alive") for b in bes) or any(c.get("alive") for c in cns)
        status["starrocks"] = fe_ok and worker_ok
        # [2026-11-27] "UP" above needs only ONE live FE, so FE .124 sat
        # "not ready" (replay stuck) for 2h with no alert while the cluster
        # ran on 2/3 FEs — one more loss and BDB has no quorum. A separate
        # key so a lost node reads as DEGRADED, not as StarRocks DOWN; only
        # judged while the cluster is up, so a full outage alerts once.
        if status["starrocks"]:
            status["starrocks_ha"] = not starrocks_down_nodes(sr)
    else:
        status["starrocks"] = False

    dag = metrics.get("dagster")
    status["dagster"] = (dag.get("status") == "up") if isinstance(dag, dict) else False

    # SeaTunnel liveness — only judged when configured (metrics != None).
    st = metrics.get("seatunnel")
    if isinstance(st, dict):
        status["seatunnel"] = st.get("status") == "up"

    # [Module8 P0-2 / 2026-05-19] Guard division-by-zero: memory_total_bytes
    # can be 0 or missing when /proc/meminfo parsing fails or Docker cgroup
    # isn't exposed (esp. on rootless containers). Previously crashed the arq
    # cron and silently froze the monitoring background job.
    host = metrics.get("host")
    if isinstance(host, dict):
        total = host.get("memory_total_bytes") or 0
        used = host.get("memory_used_bytes") or 0
        if total > 0:
            used_pct = used / total
            status["host_memory"] = used_pct < 0.95
        else:
            log.warning(
                "health_check_missing_memory_total",
                memory_total_bytes=total,
                memory_used_bytes=used,
            )
            status["host_memory"] = True
    else:
        status["host_memory"] = True

    return status


def evaluate_runtime(
    heartbeats: list[ComponentRuntime], self_component: str | None = SELF_COMPONENT
) -> dict[str, bool]:
    """Liveness + memory headroom per platform process.

    Keys are namespaced (`process:api`, `memory:api`) so they never collide
    with dependency keys and so the two failure modes debounce separately —
    a component can be alive but running out of memory, and that is the
    warning worth acting on before it becomes a restart.
    """
    status: dict[str, bool] = {}
    for beat in heartbeats:
        if self_component and beat.component == self_component:
            continue
        status[f"process:{beat.component}"] = not beat.stale
        # A component we already know is dead reports a frozen memory ratio;
        # alerting on it too would just double the page for one incident.
        if beat.stale or beat.memory_ratio is None:
            continue
        status[f"memory:{beat.component}"] = beat.memory_ratio < MEMORY_WARN_RATIO
    return status


async def _detect_oom_kills(
    r: aioredis.Redis, heartbeats: list[ComponentRuntime]
) -> list[tuple[str, int]]:
    """Components whose cgroup oom_kill counter grew since the last check.

    An OOM kill is an event, not a state: by the time anything polls, the
    victim process is already gone and usually restarted. The counter is the
    only durable trace, so this reports the delta rather than a health flag,
    and bypasses the 3-tick debounce that state checks use.
    """
    detected: list[tuple[str, int]] = []
    for beat in heartbeats:
        key = f"{OOM_SEEN_PREFIX}{beat.component}"
        try:
            previous_raw = await r.get(key)
            await r.set(key, str(beat.oom_kill_count))
        except Exception:  # noqa: BLE001
            continue
        if previous_raw is None:
            # First observation — record the baseline instead of reporting
            # every historical kill on a fresh deploy.
            continue
        try:
            previous = int(previous_raw)
        except (TypeError, ValueError):
            continue
        # Recreating a container gives it a fresh cgroup, so the counter
        # restarts at zero. Without this the stored baseline would stay above
        # every subsequent count and the next real kill would go unreported.
        if beat.oom_kill_count < previous:
            continue
        if beat.oom_kill_count > previous:
            detected.append((beat.component, beat.oom_kill_count - previous))
    return detected


async def runtime_heartbeat_cron(ctx: dict) -> None:
    """Publish the worker's own heartbeat. Runs more often than the health
    check so a dead worker is detectable well inside one alert window."""
    r = aioredis.from_url(str(settings.REDIS_URL), decode_responses=True)
    try:
        await publish_heartbeat(r, SELF_COMPONENT)
    finally:
        await r.aclose()


def starrocks_down_nodes(sr: dict) -> list[str]:
    """FE/BE/CN of the StarRocks snapshot that are not alive, e.g. ``FE 10.0.0.12``."""
    down: list[str] = []
    for kind, key in (("FE", "frontends"), ("BE", "backends"), ("CN", "compute_nodes")):
        for node in sr.get(key) or []:
            if not node.get("alive"):
                down.append(f"{kind} {node.get('host') or node.get('name') or '?'}")
    return down


def _alert_detail(service: str, metrics: dict) -> str | None:
    if service == "starrocks_ha" and isinstance(metrics.get("starrocks"), dict):
        return ", ".join(starrocks_down_nodes(metrics["starrocks"])) or None
    return None


async def health_check_cron(ctx: dict) -> None:
    """Arq cron entry point — collect, cache snapshot, evaluate, alert.

    [2026-06-09] Cache snapshot vào Redis (`health:snapshot:v1`) để API
    `/system/health` đọc thay vì collect live. Việc cache là PHASE đầu tiên
    sau collect — nếu alert logic bên dưới fail, FE vẫn có data.
    """
    from app.modules.monitoring.health_collector import collect_health_metrics
    from app.modules.monitoring.health_snapshot import write_snapshot

    r: aioredis.Redis | None = None
    try:
        r = aioredis.from_url(str(settings.REDIS_URL), decode_responses=True)
        try:
            first = await r.set(RUN_GUARD_KEY, "1", nx=True, ex=RUN_GUARD_SEC)
        except Exception:  # noqa: BLE001 — Redis down is itself checked below
            first = True
        if not first:
            log.debug("health_checker.catch_up_skipped")
            return

        t0 = time.perf_counter()
        metrics = await collect_health_metrics()
        collection_ms = int((time.perf_counter() - t0) * 1000)

        await write_snapshot(metrics, collection_ms, source="cron")

        heartbeats = await read_heartbeats(r)

        current = evaluate_services(metrics)
        # Process liveness only once this checker has itself been running
        # long enough for every process to have published since it woke.
        if await observing_long_enough(r, "health_check"):
            current.update(evaluate_runtime(heartbeats))

        # An OOM kill is an event, not a state: report each one at once.
        for component, killed in await _detect_oom_kills(r, heartbeats):
            log.error("health_checker.oom_kill", component=component, count=killed)
            _dispatch_oom_alert(component, killed)

        for service, healthy in current.items():
            fail_key = f"{FAIL_PREFIX}{service}"
            alert_key = f"{ALERT_PREFIX}{service}"

            if not healthy:
                fail_count = int(await r.get(fail_key) or 0) + 1
                await r.set(fail_key, str(fail_count), ex=600)

                already_alerted = await r.exists(alert_key)
                if fail_count >= FAIL_THRESHOLD and not already_alerted:
                    log.warning("health_checker.service_down", service=service, fails=fail_count)
                    # Mark before sending (27/11): the send outlived arq's 30 s
                    # cron timeout, the mark was never written, and the alert
                    # re-fired to every recipient each minute.
                    await r.set(alert_key, "1", ex=ALERT_COOLDOWN)
                    _dispatch_alert(service, "down", _alert_detail(service, metrics))
            else:
                was_alerted = await r.exists(alert_key)
                if was_alerted:
                    log.info("health_checker.service_recovered", service=service)
                    await r.delete(alert_key)
                    _dispatch_alert(service, "recovered")
                await r.delete(fail_key)

    except Exception:
        log.exception("health_checker.error")
    finally:
        if r:
            await r.aclose()


# ── Alert dispatch ───────────────────────────────────────────────────────

# The in-app emit also mails every recipient, retrying each address; with a
# dead SMTP host that took ~6 s a recipient, so sending inline blew the cron's
# 30 s budget. Alerts go out on their own task; strong refs keep them alive.
_PENDING_ALERTS: set[asyncio.Task] = set()


def _dispatch_alert(service: str, state: str, detail: str | None = None) -> None:
    task = asyncio.create_task(_send_alert(service, state, detail))
    _PENDING_ALERTS.add(task)
    task.add_done_callback(_alert_done)


def _alert_done(task: asyncio.Task) -> None:
    _PENDING_ALERTS.discard(task)
    if not task.cancelled() and task.exception() is not None:
        log.warning("health_checker.alert_send_failed", error=str(task.exception()))

_LABELS = {
    "postgresql": "PostgreSQL",
    "redis": "Redis",
    "minio": "MinIO",
    "starrocks": "StarRocks",
    "starrocks_ha": "StarRocks FE/CN",
    "dagster": "Dagster",
    "host_memory": "Host Memory (>95%)",
    "seatunnel": "SeaTunnel",
}


_COMPONENT_LABELS = {
    "api": "API",
    "worker": "Worker nền",
    "dagster_daemon": "Dagster daemon",
}


def component_label(component: str) -> str:
    return _COMPONENT_LABELS.get(component, component)


def service_label(service: str) -> str:
    """Human label for a health key, including the namespaced runtime ones."""
    if service.startswith("process:"):
        return component_label(service.split(":", 1)[1])
    if service.startswith("memory:"):
        return f"Bộ nhớ {component_label(service.split(':', 1)[1])}"
    return _LABELS.get(service, service)


def _dispatch_oom_alert(component: str, killed: int) -> None:
    task = asyncio.create_task(_send_oom_alert(component, killed))
    _PENDING_ALERTS.add(task)
    task.add_done_callback(_alert_done)


async def _send_oom_alert(component: str, killed: int) -> None:
    label = component_label(component)
    title = f"🔴 {label} bị OOM-kill"
    body = (
        f"Kernel đã kill {killed} tiến trình trong container vì hết bộ nhớ "
        f"(cgroup memory.events oom_kill +{killed}). Dữ liệu đang xử lý ở "
        "thời điểm đó có thể đã mất — kiểm tra lại run gần nhất. "
        "Khắc phục: nâng mem_limit hoặc giảm song song."
    )
    await _send_in_app(title, body, True)
    await _send_telegram(title, body)


# Services whose failure leaves the platform running: worded DEGRADED, not DOWN.
_DEGRADED_ONLY = frozenset({"starrocks_ha"})


async def _send_alert(service: str, state: str, detail: str | None = None) -> None:
    """Send in-app notification + direct Telegram to infra group chat."""
    label = service_label(service)
    is_down = state == "down"
    down_word = "DEGRADED" if service in _DEGRADED_ONLY else "DOWN"

    title = f"{'🔴' if is_down else '🟢'} {label} {down_word if is_down else 'RECOVERED'}"
    if service.startswith("process:"):
        title = f"{'🔴' if is_down else '🟢'} {label} {'KHÔNG PHẢN HỒI' if is_down else 'ĐÃ TRỞ LẠI'}"
        body = (
            f"{label} không gửi nhịp tim trong nhiều chu kỳ kiểm tra. "
            "Nhiều khả năng tiến trình đã chết hoặc bị OOM-kill. "
            "Kiểm tra: `docker ps` và `docker logs --tail 200`."
            if is_down else f"{label} đã gửi nhịp tim trở lại."
        )
    elif service.startswith("memory:"):
        title = f"{'🟠' if is_down else '🟢'} {label} {'SẮP HẾT' if is_down else 'ĐÃ HẠ'}"
        body = (
            f"{label} đang vượt {MEMORY_WARN_RATIO:.0%} hạn mức cgroup của "
            "container. Tiến trình sẽ bị OOM-kill nếu tiếp tục tăng — cân "
            "nhắc nâng mem_limit hoặc tìm rò rỉ bộ nhớ."
            if is_down else f"{label} đã về dưới ngưỡng cảnh báo."
        )
    elif is_down and service == "starrocks_ha":
        body = (
            f"Not alive for {FAIL_THRESHOLD} consecutive checks (~{FAIL_THRESHOLD} min): "
            f"{detail or 'unknown node'}. The cluster still serves, with no spare: "
            "losing one more FE leaves the metadata quorum short."
        )
    elif is_down:
        body = f"{label} has been unreachable for {FAIL_THRESHOLD} consecutive checks (~{FAIL_THRESHOLD} min)."
    else:
        body = (
            "All FE and CN nodes are alive again." if service == "starrocks_ha"
            else f"{label} is back online."
        )

    await _send_in_app(title, body, is_down)
    await _send_telegram(title, body)


async def _send_in_app(title: str, body: str, is_down: bool) -> None:
    try:
        from app.modules.notifications.emit import emit_event_standalone
        from app.modules.notifications.schemas import NotificationEvent

        await emit_event_standalone(NotificationEvent(
            event_type="ALERT_FIRING" if is_down else "ALERT_RESOLVED",
            severity="critical" if is_down else "info",
            resource_type="system",
            resource_name="System Health",
            title=title,
            body=body,
            action_url="/monitoring?tab=health",
            # The Telegram de-dupe key is event_type+route+resource, which is
            # the same for every service here: a second service failing
            # within 10 min was dropped. The title names service and state.
            event_metadata={"dedupe": title},
        ))
    except Exception:
        log.warning("health_checker.in_app_failed", title=title)


async def _send_telegram(title: str, body: str) -> None:
    token = settings.TELEGRAM_BOT_TOKEN
    chat_id = settings.HEALTH_ALERT_CHAT_ID
    if not token or not chat_id:
        return
    try:
        text = f"*{title}*\n{body}"
        url = f"{settings.TELEGRAM_API_BASE}/bot{token}/sendMessage"
        async with httpx.AsyncClient(timeout=10) as client:
            await client.post(url, json={
                "chat_id": chat_id,
                "text": text,
                "parse_mode": "Markdown",
            })
    except Exception:
        log.warning("health_checker.telegram_failed", chat_id=chat_id)
