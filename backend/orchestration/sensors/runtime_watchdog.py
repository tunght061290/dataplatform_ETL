"""Runtime watchdog — cross-container liveness for the platform's own processes.

Why this exists
---------------
`health_check_cron` lives inside the arq worker, so the worker is the one
component it can never judge: if that container is OOM-killed, every health
check stops with it and nothing reports the outage. The same circularity
applies to the API, which nothing observes from outside.

This sensor runs in the Dagster daemon — a third container — and reads the
heartbeats every process publishes to Redis. Together with the worker cron
(which watches the API and the Dagster daemon) the watch is mutual: no single
container's death can silence the alert about that death.

It complements `sensor_watchdog`, which answers a different question: that one
asks whether Dagster's *sensors* are still ticking, this one asks whether the
platform's *processes* are still alive.

QUY TẮC (memory: feedback_dagster_sensor_engine_per_tick.md)
-------------------------------------------------------------
- KHÔNG `from __future__ import annotations` — Dagster 1.8 strict
  context-hint validator rejects stringified `SensorEvaluationContext`.
- Per-component failure: log + continue, never raise out of evaluate.
"""
import asyncio
from typing import Any

import structlog
from dagster import (
    DefaultSensorStatus,
    SensorEvaluationContext,
    SkipReason,
    sensor,
)

from app.core.config import settings
from app.modules.monitoring.runtime_health import (
    MEMORY_WARN_RATIO,
    publish_heartbeat,
    read_heartbeats,
)
from app.modules.notifications.emit import emit_event_standalone
from app.modules.notifications.schemas import NotificationEvent

logger = structlog.get_logger(__name__)

_WATCHDOG_INTERVAL_SEC = 60
_SELF_COMPONENT = "dagster_daemon"

# Components this sensor is responsible for reporting on. The worker is the
# whole point; the API is included because the worker cron can miss it during
# its own restart window.
_WATCHED = ("worker", "api")


async def _scan_once() -> dict[str, Any]:
    import redis.asyncio as aioredis

    summary: dict[str, Any] = {
        "checked": 0,
        "stale": [],
        "memory_pressure": [],
        "errors": 0,
    }
    alerts: list[NotificationEvent] = []

    client = aioredis.from_url(str(settings.REDIS_URL), decode_responses=True)
    try:
        await publish_heartbeat(client, _SELF_COMPONENT)
        beats = await read_heartbeats(client)
    except Exception as exc:  # noqa: BLE001
        summary["errors"] += 1
        logger.error("runtime_watchdog_read_failed", error=str(exc))
        return summary
    finally:
        await client.aclose()

    by_component = {beat.component: beat for beat in beats}
    for component in _WATCHED:
        beat = by_component.get(component)
        if beat is None:
            # Never published — either not deployed or predates this feature.
            # Silence beats a false page on a component that may not exist.
            continue
        summary["checked"] += 1

        if beat.stale:
            summary["stale"].append({"component": component, "age_sec": beat.age_seconds})
            alerts.append(
                NotificationEvent(
                    event_type="ALERT_FIRING",
                    severity="critical",
                    resource_type="system",
                    resource_id=f"runtime:{component}",
                    resource_name=component,
                    title=f"🔴 Tiến trình '{component}' không phản hồi",
                    body=(
                        f"Không nhận được nhịp tim từ '{component}' trong "
                        f"{int(beat.age_seconds)}s. Nhiều khả năng container đã "
                        "chết hoặc bị OOM-kill. Kiểm tra: `docker ps` và "
                        "`docker logs --tail 200`."
                    ),
                    action_url="/monitoring?tab=system",
                    event_metadata={
                        "component": component,
                        "age_sec": beat.age_seconds,
                        "source": "runtime_watchdog",
                    },
                )
            )
            logger.warning(
                "runtime_watchdog_stale", component=component, age_sec=beat.age_seconds
            )
            continue

        if beat.memory_ratio is not None and beat.memory_ratio >= MEMORY_WARN_RATIO:
            summary["memory_pressure"].append(
                {"component": component, "ratio": beat.memory_ratio}
            )
            alerts.append(
                NotificationEvent(
                    event_type="ALERT_FIRING",
                    severity="error",
                    resource_type="system",
                    resource_id=f"runtime_memory:{component}",
                    resource_name=component,
                    title=f"🟠 Tiến trình '{component}' sắp hết bộ nhớ",
                    body=(
                        f"'{component}' đang dùng {beat.memory_ratio:.0%} hạn mức "
                        "bộ nhớ của container. Tiến trình sẽ bị OOM-kill nếu "
                        "tiếp tục tăng — cân nhắc nâng mem_limit hoặc tìm rò rỉ."
                    ),
                    action_url="/monitoring?tab=system",
                    event_metadata={
                        "component": component,
                        "memory_ratio": beat.memory_ratio,
                        "source": "runtime_watchdog",
                    },
                )
            )

    for event in alerts:
        try:
            await emit_event_standalone(event)
        except Exception as exc:  # noqa: BLE001
            summary["errors"] += 1
            logger.error(
                "runtime_watchdog_emit_failed",
                component=event.resource_id,
                error=str(exc),
            )
    return summary


@sensor(
    minimum_interval_seconds=_WATCHDOG_INTERVAL_SEC,
    default_status=DefaultSensorStatus.RUNNING,
    name="runtime_watchdog",
)
def runtime_watchdog(context: SensorEvaluationContext):
    """Pages when the worker or API stops heart-beating, or nears its memory cap."""
    try:
        summary: dict[str, Any] = asyncio.run(_scan_once())
    except Exception as exc:  # noqa: BLE001
        context.log.error(f"runtime_watchdog fatal: {exc}")
        return SkipReason(f"watchdog error: {exc}")

    stale = len(summary["stale"])
    pressure = len(summary["memory_pressure"])
    context.log.info(
        f"runtime_watchdog checked={summary['checked']} stale={stale} "
        f"memory_pressure={pressure} errors={summary['errors']}"
    )
    if stale or pressure:
        names = ",".join(
            item["component"] for item in summary["stale"] + summary["memory_pressure"]
        )
        return SkipReason(f"unhealthy: {names}")
    return SkipReason(f"checked={summary['checked']} all healthy")
