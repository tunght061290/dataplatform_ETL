"""Arq worker entrypoint — `arq app.queue.worker.WorkerSettings`.

Run separately from app-api (own container) to isolate restarts and RAM. See
docker-compose.dev.yml `app-worker` service.

WorkerSettings is the contract Arq's CLI looks for. `functions` must list every
task callable; `cron_jobs` are scheduled callbacks. Both share the worker's
context dict (`ctx`), populated by `startup`.
"""
from __future__ import annotations

import structlog
from arq import cron
from arq.connections import RedisSettings
from arq.worker import func

from app.core.config import settings
from app.modules.monitoring.health_checker import health_check_cron, runtime_heartbeat_cron
from app.queue.pool import _redis_settings  # reuse DB-1 derivation logic
from app.queue.tasks.audit_logs import index_access_log, index_query_log
from app.queue.tasks.batch_publish import batch_orphan_table_sweep, batch_publish_healer
from app.queue.tasks.snapshot_sync import (
    run_snapshot_sync,
    snapshot_failed_retry,
    snapshot_window_schedule,
)
from app.queue.tasks.metadata_backup import metadata_backup
from app.queue.tasks.period_audit import period_audit
from app.queue.tasks.sync_flag import sync_flag_audit, sync_flag_maintenance

logger = structlog.get_logger(__name__)


async def startup(ctx: dict) -> None:
    """Worker boot — initialize shared clients (ES, OM, etc.).

    `ctx["es"]` may be None when Elasticsearch is unreachable. Index tasks
    branch on that so the queue keeps draining (fail-soft).
    """
    from app.core.process_limits import raise_open_file_limit
    from app.integrations.es_client import get_es_client
    from app.integrations.es_lifecycle import bootstrap_lifecycles

    # HRM snapshot loads hold ~13 descriptors per open Iceberg table; the
    # container default of 1024 broke every run of 38 tables (26-27/09).
    raise_open_file_limit()
    ctx["es"] = await get_es_client()
    if ctx["es"] is not None:
        try:
            await bootstrap_lifecycles(ctx["es"])
        except Exception as exc:  # pragma: no cover — ES bootstrap optional
            logger.warning("es_ilm_bootstrap_failed", error=str(exc))
    logger.info("arq_worker_startup", env=settings.ENVIRONMENT, es_ready=ctx["es"] is not None)


async def shutdown(ctx: dict) -> None:
    """Worker tear-down — close clients started in `startup`."""
    from app.integrations.es_client import close_es_client
    await close_es_client()
    # [2026-05-22] Dispose worker's SQLAlchemy pool — without this every
    # worker restart leaks pool_size + overflow conns onto PG. Worker is
    # restarted on every rolling deploy → cumulative leak at customer.
    try:
        from app.core.database import engine
        await engine.dispose()
    except Exception as exc:  # pragma: no cover
        logger.warning("worker_pg_engine_dispose_failed", error=str(exc))
    try:
        from app.core.database import monitoring_engine
        await monitoring_engine.dispose()
    except Exception as exc:  # pragma: no cover
        logger.warning("worker_monitoring_engine_dispose_failed", error=str(exc))
    try:
        from app.core.database import _starrocks_engine
        if _starrocks_engine is not None:
            await _starrocks_engine.dispose()
    except Exception as exc:  # pragma: no cover
        logger.warning("worker_starrocks_dispose_failed", error=str(exc))
    logger.info("arq_worker_shutdown")


class WorkerSettings:
    """Arq worker configuration. Loaded by `arq app.queue.worker.WorkerSettings`."""

    functions = [
        index_query_log,
        index_access_log,
        # Snapshot SSH (a snapshot source server) can wait for a late export and then
        # stream ~760 MB of CSV into Iceberg; never retried automatically.
        func(run_snapshot_sync, timeout=43200, max_tries=1, keep_result=86400),
    ]
    cron_jobs = [
        cron(health_check_cron, second={0}, timeout=30),
        # The worker's own heartbeat, twice a minute: the Dagster daemon's
        # runtime_watchdog reports a worker that stops sending it.
        cron(runtime_heartbeat_cron, second={0, 30}, timeout=10),
        # Iceberg batch write-audit-publish: settle intents whose run died
        # (every minute) and drop refs a settled publish left behind (hourly).
        cron(batch_publish_healer, second={45}, timeout=120),
        # Every minute: queue the Snapshot SSH pipelines whose delivery window
        # (plus their configured delay) is now.
        cron(snapshot_window_schedule, second={0}, timeout=60),
        # Every 5 minutes: auto-retry recently failed direct Snapshot SSH runs
        # on transient errors (failed files only when known, max 2 attempts).
        cron(snapshot_failed_retry, minute=set(range(2, 60, 5)), second={15}, timeout=60),
        cron(batch_orphan_table_sweep, minute={17}, second={0}, timeout=300),
        # Every 5 minutes: the recent days' sync flags rebuilt from Postgres;
        # a store is sent only the rows it was not sent yet (new seeds, a
        # write a run lost), so a quiet tick touches neither store.
        cron(sync_flag_maintenance, minute=set(range(0, 60, 5)), second={20}, timeout=240),
        # Hourly: both stores read, sent back only what they lack or hold
        # otherwise, and checked against the runs and schedules; what is
        # newly wrong goes to the infra route.
        cron(sync_flag_audit, minute={47}, second={50}, timeout=600),
        # Every 10 minutes: loaded periods compared with their source on one
        # sub-partition, source re-runs noticed. Bounded per tick
        # (PERIOD_AUDIT_*); does nothing while PERIOD_AUDIT_MODE=off.
        cron(period_audit, minute=set(range(8, 60, 10)), second={40}, timeout=300),
        # Daily logical backup of the metadata + Dagster databases into the
        # volume mounted at METADATA_BACKUP_DIR. The container clock is UTC:
        # 18:40 UTC is 01:40 in Vietnam, before the night's batch wave.
        cron(metadata_backup, hour={18}, minute={40}, second={0}, timeout=7200),
    ]
    on_startup = startup
    on_shutdown = shutdown
    redis_settings: RedisSettings = _redis_settings()

    # Concurrency + timeouts
    max_jobs = 10
    job_timeout = 60  # seconds — fail loud on slow tasks
    keep_result = 3600  # 1h — gives DLQ scanner time to detect failures
    health_check_interval = 30
    # [P2-6] Explicit retry cap — matches arq's current default (5) but pinned so
    # an arq upgrade can't silently change it. Index tasks are idempotent
    # (deterministic ES doc_id) so retries never duplicate. Source of truth for
    # the audit record is PG; ES re-index is recoverable if all tries fail.
    max_tries = 5
