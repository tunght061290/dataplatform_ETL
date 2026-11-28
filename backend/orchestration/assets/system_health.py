"""Dagster op — collect PG/Redis stats và push vào Prometheus Gauges.

Sprint E1 (2026-05-15): chạy 1 phút/lần để FastAPI `/metrics` có gauges
mới nhất khi Prometheus scrape.

NOTE: process Dagster (worker) phải share registry với app-api process —
KHÔNG đúng vì 2 process khác nhau. Cách giải quyết: gauges này chỉ có tác
dụng nếu chạy trong cùng process FastAPI (ít gặp). Sprint sau có thể
dùng Pushgateway. Tạm thời log số ra structlog + lưu vào platform DB
helper table nếu cần. Hiện tại chỉ log để FE/Prom có thể fetch trực tiếp.

KHÔNG `from __future__ import annotations` — Dagster 1.8 introspects
runtime; stringified `OpExecutionContext` → validator reject.
"""
import asyncio

from dagster import OpExecutionContext, ScheduleDefinition, job, op

from app.core.config import settings


@op
def collect_system_health_op(context: OpExecutionContext) -> dict:
    return asyncio.run(_collect(context))


async def _collect(context: OpExecutionContext) -> dict:
    from sqlalchemy import text

    from app.core.config import settings
    from app.core.database import engine
    from app.core.metrics import (
        pg_connections_active,
        pg_database_size_bytes,
        pipeline_runs_stuck,
        redis_memory_used_bytes,
    )

    stats: dict = {"pg_conn": {}, "pg_size": {}, "redis_mem": 0, "stuck": {}}

    # ── PostgreSQL ────────────────────────────────────────────────────
    try:
        async with engine.connect() as conn:
            res = await conn.execute(
                text(
                    "SELECT datname, COUNT(*) "
                    "FROM pg_stat_activity "
                    "WHERE state = 'active' AND datname IS NOT NULL "
                    "GROUP BY datname"
                )
            )
            for row in res:
                db_name, count = row
                pg_connections_active.labels(database=db_name).set(count)
                stats["pg_conn"][db_name] = count

            res = await conn.execute(
                text(
                    "SELECT datname, pg_database_size(datname) "
                    "FROM pg_database "
                    "WHERE datname NOT IN ('template0','template1','postgres')"
                )
            )
            for row in res:
                db_name, size = row
                pg_database_size_bytes.labels(database=db_name).set(size)
                stats["pg_size"][db_name] = size
    except Exception as exc:
        context.log.warning(f"pg_health_check_failed: {exc}")

    # ── Stuck pipeline runs (2026-05-22) ──────────────────────────────
    # Early-warning gauge: 3 age buckets so ops can wire one alert
    # for "soft warn" (>5min batch run still running) and a louder one
    # for "page" (>30min). CDC runs are excluded (sync_mode='cdc') —
    # they stay 'running' by design.
    try:
        async with engine.connect() as conn:
            for label, minutes in (
                ("gt_5min", 5),
                ("gt_30min", 30),
                ("gt_60min", 60),
            ):
                # `make_interval(mins => :m)` — asyncpg can't auto-cast
                # int through `(:m || ' minutes')::interval`.
                # `sync_mode` is on `pipelines`, not `pipeline_runs` →
                # JOIN to exclude CDC (stays 'running' by design).
                res = await conn.execute(
                    text(
                        "SELECT COUNT(*) FROM pipeline_runs pr "
                        "JOIN pipelines p ON p.id = pr.pipeline_id "
                        "WHERE pr.status = 'running' "
                        "AND COALESCE(p.sync_mode, 'full_load') <> 'cdc' "
                        "AND pr.started_at < NOW() - make_interval(mins => :m)"
                    ),
                    {"m": minutes},
                )
                count = res.scalar() or 0
                pipeline_runs_stuck.labels(age_bucket=label).set(count)
                stats["stuck"][label] = count
    except Exception as exc:
        context.log.warning(f"stuck_runs_check_failed: {exc}")

    # ── Redis ─────────────────────────────────────────────────────────
    try:
        import redis.asyncio as redis_async

        r = redis_async.from_url(settings.REDIS_URL)
        info = await r.info("memory")
        used = info.get("used_memory", 0)
        redis_memory_used_bytes.set(used)
        stats["redis_mem"] = used
        await r.aclose()
    except Exception as exc:
        context.log.warning(f"redis_health_check_failed: {exc}")

    context.log.info(f"system_health stats={stats}")
    return stats


@job(name="system_health_collector_job")
def system_health_collector_job():
    collect_system_health_op()


system_health_schedule = ScheduleDefinition(
    job=system_health_collector_job,
    cron_schedule="*/1 * * * *",
    execution_timezone=settings.APP_TIMEZONE,
    name="system_health_schedule",
)
