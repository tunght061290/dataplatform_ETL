"""Sensor watchdog — 2026-05-25.

Why this exists
---------------
The Dagster daemon spawns a gRPC code_server child (PID 11) that holds
`orchestration.definitions`. If that child OOM-dies, the daemon parent
keeps writing `daemon_heartbeats` rows (so `dagster-daemon liveness-check`
still passes) but every sensor stops ticking. Result: silent outage —
pipeline_scheduler stops launching cron runs, orphan_run_sweeper stops
reconciling stuck runs, om_lineage_* stops shipping lineage to OM, etc.

That actually happened on 2026-05-24: code_server OOM-killed at 12:36
UTC, daemon stayed "Up 23h", `liveness-check` returned 0, but every
Pipeline_Demo_1 cron failed for 24h with
`DagsterUserCodeUnreachableError: gRPC UNAVAILABLE`.

This sensor is the platform-level heartbeat that turns a silent
multi-hour outage into a paging alert within 5 min.

Behavior
--------
Every 5 minutes:
  1. Query `dagster_storage.job_ticks JOIN instigators` to get
     `(sensor_name, min_interval_sec, last_tick_at)` per active sensor.
  2. For each sensor, stale_threshold = max(3 × min_interval, 300s).
     If `NOW() - last_tick_at > stale_threshold` → emit ALERT_FIRING.
  3. Sensors with status != DECLARED_IN_CODE are ignored (user-paused).
  4. Sensors with zero ticks ever (just-deployed) get a 600s grace
     window from instigator.create_timestamp before alerting.

Alerts dedupe at the notification layer (in_app + email + telegram) via
event_metadata.sensor_name (one alert per sensor per stale window).

QUY TẮC (memory: feedback_dagster_sensor_engine_per_tick.md)
-------------------------------------------------------------
- KHÔNG `from __future__ import annotations` — Dagster 1.8 strict
  context-hint validator rejects stringified `SensorEvaluationContext`.
- Fresh engine + dispose per tick — global pool dies on Dagster
  sensor re-evaluations because the daemon recycles its asyncio loop.
- Per-sensor failure: log + continue, never raise out of evaluate.

Self-exclusion: the watchdog skips its own selector_id when scanning,
so a watchdog stuck > 3× its own interval is detected by *external*
docker healthcheck (autoheal sidecar restarts dp_dagster_daemon).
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
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.config import settings
from app.modules.notifications.emit import emit_event_standalone
from app.modules.notifications.schemas import NotificationEvent

logger = structlog.get_logger(__name__)

# Watchdog runs every 5 min. With stale_threshold = max(3×min_int, 300s)
# even a 30s-cadence sensor needs to miss 10 consecutive ticks before
# we page — that's a real outage, not a transient daemon hiccup.
_WATCHDOG_INTERVAL_SEC = 300
_MIN_STALE_SEC = 300  # never alert for < 5 min stale (avoid flap on restart)
_STALE_MULTIPLIER = 3
# Grace window for sensors that have NEVER ticked since instigator was
# declared (e.g. fresh deploy). Without this we'd page on every restart.
_FIRST_TICK_GRACE_SEC = 600

# Sensor name of this watchdog itself — used for self-exclusion so we
# never recursively alert on our own staleness (handled by external
# docker healthcheck instead).
_SELF_SENSOR_NAME = "sensor_watchdog"


def _dagster_pg_async_url() -> str:
    """Convert sync PG URL → asyncpg driver URL for the dagster_storage DB.

    [2026-06-02] DAGSTER_PG_URL mang libpq query params (keepalives*,
    connect_timeout) cần cho psycopg2/Dagster storage, NHƯNG asyncpg.connect()
    KHÔNG nhận chúng làm kwargs → mỗi tick watchdog crash 'unexpected keyword
    argument keepalives'. Strip query string trước khi đưa cho asyncpg.
    """
    import urllib.parse

    raw = settings.DAGSTER_PG_URL
    if raw.startswith("postgresql://"):
        raw = raw.replace("postgresql://", "postgresql+asyncpg://", 1)
    elif raw.startswith("postgres://"):
        raw = raw.replace("postgres://", "postgresql+asyncpg://", 1)
    parts = urllib.parse.urlsplit(raw)
    return urllib.parse.urlunsplit((parts.scheme, parts.netloc, parts.path, "", ""))


# Query joins instigators (sensor metadata) with each one's newest tick.
# instigator_body is text/JSON — cast to jsonb to extract `origin.job_name`
# and `job_specific_data.min_interval`. LEFT JOIN so never-ticked sensors
# still appear (last_tick = NULL).
#
# The newest tick is read through idx_tick_selector_timestamp, one row per
# sensor. Aggregating every tick of every sensor took 9.6 s on 280k ticks
# (12/11/2026), ran every few minutes and filled the Postgres slow-query log
# (log_min_duration_statement=2000): 2.3 ms now, same rows.
_SCAN_SQL = text(
    """
    SELECT
        (i.instigator_body::jsonb->'origin'->>'job_name') AS sensor_name,
        COALESCE(
            (i.instigator_body::jsonb->'job_specific_data'->>'min_interval')::int,
            30
        ) AS min_interval_sec,
        max(t.last_tick_at) AS last_tick_at,
        i.create_timestamp AS instigator_created_at
    FROM instigators i
    LEFT JOIN LATERAL (
        SELECT j.timestamp AS last_tick_at
        FROM job_ticks j
        WHERE j.selector_id = i.selector_id
        ORDER BY j.timestamp DESC
        LIMIT 1
    ) t ON TRUE
    WHERE i.instigator_type = 'SENSOR'
      AND i.status = 'DECLARED_IN_CODE'
    GROUP BY sensor_name, min_interval_sec, i.create_timestamp
    """
)


async def _scan_once() -> dict[str, Any]:
    summary: dict[str, Any] = {
        "sensors_checked": 0,
        "stale_count": 0,
        "stale_sensors": [],
        "errors": 0,
    }
    engine = create_async_engine(
        _dagster_pg_async_url(),
        pool_size=2,
        max_overflow=0,
        pool_pre_ping=True,
    )
    Session = async_sessionmaker(engine, expire_on_commit=False)
    stale_alerts: list[NotificationEvent] = []
    try:
        async with Session() as session:
            try:
                from datetime import datetime, timezone

                now = datetime.now(timezone.utc).replace(tzinfo=None)
                result = await session.execute(_SCAN_SQL)
                rows = result.fetchall()
                for row in rows:
                    sensor_name = row.sensor_name or "<unknown>"
                    if sensor_name == _SELF_SENSOR_NAME:
                        continue
                    summary["sensors_checked"] += 1
                    min_int = int(row.min_interval_sec or 30)
                    threshold = max(_STALE_MULTIPLIER * min_int, _MIN_STALE_SEC)
                    last_tick = row.last_tick_at
                    created = row.instigator_created_at

                    if last_tick is None:
                        # Never ticked — only alert past grace window.
                        if created is None:
                            continue
                        age = (now - created).total_seconds()
                        if age <= _FIRST_TICK_GRACE_SEC:
                            continue
                        stale_kind = "never_ticked"
                        age_sec = int(age)
                    else:
                        age = (now - last_tick).total_seconds()
                        if age <= threshold:
                            continue
                        stale_kind = "stale"
                        age_sec = int(age)

                    summary["stale_count"] += 1
                    summary["stale_sensors"].append(
                        {
                            "name": sensor_name,
                            "age_sec": age_sec,
                            "threshold_sec": threshold,
                            "kind": stale_kind,
                        }
                    )
                    stale_alerts.append(
                        NotificationEvent(
                            event_type="ALERT_FIRING",
                            severity="error",
                            resource_type="sensor",
                            resource_id=sensor_name,
                            resource_name=sensor_name,
                            title=f"Dagster sensor '{sensor_name}' đã ngừng tick",
                            body=(
                                f"Sensor không tick {age_sec}s "
                                f"(ngưỡng {threshold}s, kind={stale_kind}). "
                                "Khả năng: code_server OOM hoặc daemon mất kết "
                                "nối gRPC. Kiểm tra: "
                                "`docker logs dp_dagster_daemon --tail 200`."
                            ),
                            action_url="/monitoring",
                            event_metadata={
                                "sensor_name": sensor_name,
                                "stale_age_sec": age_sec,
                                "threshold_sec": threshold,
                                "stale_kind": stale_kind,
                                "source": "sensor_watchdog",
                            },
                        )
                    )
                    logger.warning(
                        "sensor_watchdog_stale",
                        sensor=sensor_name,
                        age_sec=age_sec,
                        threshold_sec=threshold,
                        kind=stale_kind,
                    )
            except Exception as exc:  # noqa: BLE001
                summary["errors"] += 1
                logger.error("sensor_watchdog_scan_failed", error=str(exc))
    finally:
        await engine.dispose()

    # Emit notifications OUTSIDE the dagster_storage session — emit uses
    # the platform DB (AsyncSessionLocal), a different engine.
    for evt in stale_alerts:
        try:
            await emit_event_standalone(evt)
        except Exception as exc:  # noqa: BLE001
            summary["errors"] += 1
            logger.error(
                "sensor_watchdog_emit_failed",
                sensor=evt.resource_id,
                error=str(exc),
            )
    return summary


@sensor(
    minimum_interval_seconds=_WATCHDOG_INTERVAL_SEC,
    default_status=DefaultSensorStatus.RUNNING,
    name="sensor_watchdog",
)
def sensor_watchdog(context: SensorEvaluationContext):
    """Heartbeat watchdog: scans dagster_storage.job_ticks; pages on stale
    sensors so silent multi-hour outages become 5-min alerts.
    """
    try:
        summary: dict[str, Any] = asyncio.run(_scan_once())
    except Exception as exc:  # noqa: BLE001
        context.log.error(f"sensor_watchdog fatal: {exc}")
        return SkipReason(f"watchdog error: {exc}")

    context.log.info(
        f"sensor_watchdog checked={summary['sensors_checked']} "
        f"stale={summary['stale_count']} "
        f"errors={summary['errors']}"
    )
    if summary["stale_count"]:
        names = ",".join(s["name"] for s in summary["stale_sensors"])
        return SkipReason(
            f"checked={summary['sensors_checked']} stale={summary['stale_count']} ({names})"
        )
    return SkipReason(
        f"checked={summary['sensors_checked']} all healthy"
    )
