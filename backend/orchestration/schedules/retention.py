"""Disk retention cron — INFRA-4 (2026-05-16).

Phục vụ máy dev 20GB RAM / 150GB disk: giữ dữ liệu time-series ngắn, expire
snapshot cũ. Trên production điều chỉnh thông qua env `RETENTION_PROFILE=prod`.

Schedules:
- `iceberg_expire_snapshots_schedule` — daily 13:30 — reclaim lake storage (orchestration/assets/_iceberg_gc.py)
- `query_profile_cleanup_schedule` — daily 03:30 — drop PG `query_profiles` rows > N days
- `audit_log_cleanup_schedule` — weekly Sunday 04:00 — drop `audit_logs` rows > N days

PG cleanup chạy plain SQL DELETE. Iceberg expire dùng PyIceberg
`Table.expire_snapshots(...)`. ILM trên Elasticsearch tự xoá indices cũ qua
`backend/app/integrations/es_lifecycle.py` — không cần Dagster.

KHÔNG dùng `from __future__ import annotations` (Dagster introspect runtime).
"""
import asyncio
import os
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import structlog
from dagster import DefaultScheduleStatus, RunRequest, ScheduleEvaluationContext, job, op, schedule
from sqlalchemy import text

from app.core.config import settings
from app.core.database import AsyncSessionLocal

logger = structlog.get_logger(__name__)


def _retention_days(profile_default_dev: int, profile_default_prod: int) -> int:
    """Pick retention horizon based on RETENTION_PROFILE env (prod when ENVIRONMENT=production)."""
    default_profile = "prod" if settings.ENVIRONMENT == "production" else "dev"
    profile = (os.getenv("RETENTION_PROFILE") or default_profile).lower()
    return profile_default_prod if profile == "prod" else profile_default_dev


# ─── Iceberg expire_snapshots ────────────────────────────────────────────────


@op
def iceberg_expire_snapshots_op(context) -> dict:
    """Reclaim the lake storage that lake batch pipelines' tables no longer need.

    Overdue rollback tags, staging branches of ended runs, snapshots older than
    `_iceberg_gc.RETAIN_DAYS` and the files only they referenced, and failed
    writes past the grace period (`orchestration/assets/_iceberg_gc.py`).
    Reclaimed files wait `QUARANTINE_DAYS` in `_gc_quarantine/` before they
    are deleted. Tables other writers own (other systems sharing the catalog)
    are not touched.

    Until 02/10/2026 this op ran `ExpireSnapshots` alone over every table of
    every namespace: metadata only, protected by tags that never expired, and
    on a schedule that was STOPPED — nothing was ever reclaimed.
    """
    from orchestration.assets._iceberg_gc import run_owned_tables_gc

    return run_owned_tables_gc(info=context.log.info, warn=context.log.warning)


@job
def iceberg_expire_snapshots_job():
    iceberg_expire_snapshots_op()


# 13:30: between the morning loads and the 18:00 monthly ones, so publishes
# rarely race the expiry (a race is safe, only slower).
@schedule(
    cron_schedule="30 13 * * *",
    job=iceberg_expire_snapshots_job,
    # Without a timezone Dagster reads the cron in UTC: the SR build ran this
    # at 20:30 Vietnam time, in the evening loads.
    execution_timezone=settings.APP_TIMEZONE,
    default_status=DefaultScheduleStatus.RUNNING,
)
def iceberg_expire_snapshots_schedule(context: ScheduleEvaluationContext):
    return RunRequest(run_key=f"iceberg-expire-{context.scheduled_execution_time:%Y%m%d}")


# ─── Month-end trim of day-by-day lake tables ───────────────────────────────


async def _month_end_targets() -> list[dict]:
    """Each configured table with its namespace and whether its pipeline is running."""
    from orchestration.assets._lake_month_end import configured_tables

    wanted = configured_tables()
    if not wanted:
        return []
    async with AsyncSessionLocal() as session:
        rows = (await session.execute(text(
            """
            SELECT t.sink_table, coalesce(p.sink_database, :ns) AS ns, p.name,
                   EXISTS (SELECT 1 FROM pipeline_runs r WHERE r.pipeline_id = p.id
                             AND r.status IN ('pending','queued','running','waiting_source',
                                              'canceling','publishing')) AS busy
            FROM pipeline_tables t JOIN pipelines p ON p.id = t.pipeline_id
            WHERE p.pipeline_type = 'batch' AND upper(t.sink_table) = ANY(:tables)
            """
        ), {"ns": settings.LAKEHOUSE_DATABASE, "tables": [t.upper() for t, _ in wanted]})).mappings().all()
    columns = {t.upper(): c for t, c in wanted}
    return [dict(r, column=columns[str(r["sink_table"]).upper()]) for r in rows]


@op
def lake_month_end_retention_op(context) -> dict:
    """Drop every day of a past month but its last from the configured lake tables.

    `LAKE_MONTH_END_RETENTION` names them; a table whose pipeline is running
    waits for next month rather than race its publish.
    """
    from orchestration.assets._lake_month_end import prune_table

    today = datetime.now(ZoneInfo(settings.APP_TIMEZONE)).date()
    results = []
    for target in asyncio.run(_month_end_targets()):
        ident = f"{target['ns']}.{target['sink_table']}"
        if target["busy"]:
            context.log.warning(f"{ident}: pipeline {target['name']} đang chạy — bỏ qua tháng này")
            results.append({"table": ident, "skipped": "pipeline đang chạy"})
            continue
        results.append(prune_table(ident, target["column"], today, apply=True, info=context.log.info))
    return {"tables": results}


@job
def lake_month_end_retention_job():
    lake_month_end_retention_op()


# 5th of the month, 13:00: the month's last slice (T-2) has landed and the
# morning loads are done. The daily expiry reclaims the dropped files later.
@schedule(
    cron_schedule="0 13 5 * *",
    job=lake_month_end_retention_job,
    execution_timezone=settings.APP_TIMEZONE,
    default_status=DefaultScheduleStatus.RUNNING,
)
def lake_month_end_retention_schedule(context: ScheduleEvaluationContext):
    return RunRequest(run_key=f"lake-month-end-{context.scheduled_execution_time:%Y%m}")


# ─── PG query_profiles cleanup ──────────────────────────────────────────────


@op
def query_profile_cleanup_op(context) -> dict:
    """Drop rows from PG `query_profiles` older than retention horizon.

    Table populated by T1.1 Query Profile Visualizer (JSONB profile blobs).
    Dev: 7d. Prod: 30d.
    """
    days = _retention_days(7, 30)
    cutoff = datetime.now(timezone.utc) - timedelta(days=days)

    async def _run() -> int:
        async with AsyncSessionLocal() as session:
            # Table created by T1.1 migration. Until then this is a no-op.
            res = await session.execute(
                text("DELETE FROM query_profiles WHERE created_at < :cutoff"),
                {"cutoff": cutoff},
            )
            await session.commit()
            return res.rowcount or 0

    try:
        deleted = asyncio.run(_run())
    except Exception as exc:
        # Table may not exist yet (T1.1 chưa migrate)
        context.log.warning(f"query_profile_cleanup skipped: {exc}")
        return {"deleted": 0, "skipped": True}

    context.log.info(f"query_profile_cleanup deleted={deleted}")
    return {"deleted": deleted, "cutoff": cutoff.isoformat()}


@job
def query_profile_cleanup_job():
    query_profile_cleanup_op()


@schedule(
    cron_schedule="30 3 * * *",
    job=query_profile_cleanup_job,
    execution_timezone=settings.APP_TIMEZONE,
    default_status=DefaultScheduleStatus.RUNNING,
)
def query_profile_cleanup_schedule(context: ScheduleEvaluationContext):
    return RunRequest(run_key=f"qprof-cleanup-{context.scheduled_execution_time:%Y%m%d}")


# ─── PG audit_logs cleanup ──────────────────────────────────────────────────


@op
def audit_log_cleanup_op(context) -> dict:
    """Drop rows from `audit_logs` older than 1 year (prod) / 30 days (dev).

    Audit logs cho compliance — banks thường yêu cầu 1 năm.
    """
    days = _retention_days(30, 365)
    cutoff = datetime.now(timezone.utc) - timedelta(days=days)

    async def _run() -> int:
        async with AsyncSessionLocal() as session:
            # Migration 025 installs trg_audit_logs_no_delete which blocks
            # DELETE unless the caller explicitly opts in for the transaction.
            await session.execute(text("SET LOCAL app.allow_audit_purge = 'on'"))
            res = await session.execute(
                text("DELETE FROM audit_logs WHERE created_at < :cutoff"),
                {"cutoff": cutoff},
            )
            await session.commit()
            return res.rowcount or 0

    try:
        deleted = asyncio.run(_run())
    except Exception as exc:
        context.log.warning(f"audit_log_cleanup skipped: {exc}")
        return {"deleted": 0, "skipped": True}

    context.log.info(f"audit_log_cleanup deleted={deleted}")
    return {"deleted": deleted, "cutoff": cutoff.isoformat()}


@job
def audit_log_cleanup_job():
    audit_log_cleanup_op()


@schedule(
    cron_schedule="0 4 * * 0",
    job=audit_log_cleanup_job,
    execution_timezone=settings.APP_TIMEZONE,
    default_status=DefaultScheduleStatus.RUNNING,
)  # Sunday 04:00
def audit_log_cleanup_schedule(context: ScheduleEvaluationContext):
    return RunRequest(run_key=f"audit-cleanup-{context.scheduled_execution_time:%Y%m%d}")


# ─── PG notifications cleanup ──────────────────────────────────────────────
# Module 9 P1-4 2026-05-19 — NHNN TT09 yêu cầu giữ audit-able records 1 năm,
# beyond đó được purge để giảm pressure trên PG. notification_dispatch_log
# CASCADE từ notifications nên DELETE notifications kéo theo log child rows.


@op
def notifications_cleanup_op(context) -> dict:
    """Drop `notifications` older than 365 days (both dev + prod constant).

    NHNN TT09 yêu cầu giữ 1 năm — không downgrade kể cả dev (memory
    `project_pre_v1_build_queue.md` đã chốt 365d cho audit-able tables).
    `notification_dispatch_log` có FK CASCADE từ notifications → orphan rows
    tự dọn theo. Plain SQL DELETE qua asyncpg, không chia batch ở v1 (volume
    dev nhỏ; production sẽ revisit nếu rowcount tăng > 1M/run).
    """
    days = 365
    cutoff = datetime.now(timezone.utc) - timedelta(days=days)

    async def _run() -> int:
        async with AsyncSessionLocal() as session:
            res = await session.execute(
                text("DELETE FROM notifications WHERE created_at < :cutoff"),
                {"cutoff": cutoff},
            )
            await session.commit()
            return res.rowcount or 0

    try:
        deleted = asyncio.run(_run())
    except Exception as exc:
        context.log.warning(f"notifications_cleanup skipped: {exc}")
        return {"deleted": 0, "skipped": True}

    context.log.info(f"notifications_cleanup deleted={deleted}")
    return {"deleted": deleted, "cutoff": cutoff.isoformat()}


@job
def notifications_cleanup_job():
    notifications_cleanup_op()


# 04:15 daily — slot sau audit_log_cleanup (weekly 04:00); chạy daily vì
# notification volume cao hơn audit_logs nhiều lần.
@schedule(
    cron_schedule="15 4 * * *",
    job=notifications_cleanup_job,
    execution_timezone=settings.APP_TIMEZONE,
    default_status=DefaultScheduleStatus.RUNNING,
)
def notifications_cleanup_schedule(context: ScheduleEvaluationContext):
    return RunRequest(
        run_key=f"notif-cleanup-{context.scheduled_execution_time:%Y%m%d}"
    )


# ─── 4-table cleanup (deep re-audit CROSS-RETENTION-1, 2026-05-19) ─────────
# Audit found pipeline_runs, dq_run_results, query_history, expired PATs have
# no purge cron — at banking ingest cadence they each grow 10k–100k rows/day.
# Constant 90-day window for the three operational tables (auditors get
# bounded "last 90d" view) + immediate purge of PATs past expires_at (token
# rows past expiry have no value but DO expand attack surface). Each op is
# self-contained with structlog warning on missing-table so a fresh install
# never crashes Dagster.


def _delete_older_than(table: str, column: str, days: int) -> tuple[int, str]:
    cutoff = datetime.now(timezone.utc) - timedelta(days=days)

    async def _run() -> int:
        async with AsyncSessionLocal() as session:
            res = await session.execute(
                text(f"DELETE FROM {table} WHERE {column} < :cutoff"),
                {"cutoff": cutoff},
            )
            await session.commit()
            return res.rowcount or 0

    return asyncio.run(_run()), cutoff.isoformat()


@op
def pipeline_runs_cleanup_op(context) -> dict:
    """Drop `pipeline_runs` older than 90 days (banking constant)."""
    try:
        deleted, cutoff = _delete_older_than("pipeline_runs", "created_at", 90)
    except Exception as exc:
        context.log.warning(f"pipeline_runs_cleanup skipped: {exc}")
        return {"deleted": 0, "skipped": True}
    context.log.info(f"pipeline_runs_cleanup deleted={deleted}")
    return {"deleted": deleted, "cutoff": cutoff}


@job
def pipeline_runs_cleanup_job():
    pipeline_runs_cleanup_op()


@schedule(
    cron_schedule="30 4 * * *",
    job=pipeline_runs_cleanup_job,
    execution_timezone=settings.APP_TIMEZONE,
    default_status=DefaultScheduleStatus.RUNNING,
)
def pipeline_runs_cleanup_schedule(context: ScheduleEvaluationContext):
    return RunRequest(
        run_key=f"pipeline-runs-cleanup-{context.scheduled_execution_time:%Y%m%d}"
    )


@op
def query_history_cleanup_op(context) -> dict:
    """Drop `query_history` older than 90 days. Service-layer per-user trim
    keeps the latest QUERY_HISTORY_KEEP_PER_USER rows; this cron purges any
    older rows that ageing-out caps wouldn't catch (e.g. low-frequency users
    with rows from 2 years ago).
    """
    try:
        deleted, cutoff = _delete_older_than("query_history", "created_at", 90)
    except Exception as exc:
        context.log.warning(f"query_history_cleanup skipped: {exc}")
        return {"deleted": 0, "skipped": True}
    context.log.info(f"query_history_cleanup deleted={deleted}")
    return {"deleted": deleted, "cutoff": cutoff}


@job
def query_history_cleanup_job():
    query_history_cleanup_op()


@schedule(
    cron_schedule="0 5 * * *",
    job=query_history_cleanup_job,
    execution_timezone=settings.APP_TIMEZONE,
    default_status=DefaultScheduleStatus.RUNNING,
)
def query_history_cleanup_schedule(context: ScheduleEvaluationContext):
    return RunRequest(
        run_key=f"qhist-cleanup-{context.scheduled_execution_time:%Y%m%d}"
    )


@op
def expired_pats_cleanup_op(context) -> dict:
    """Hard-delete `personal_access_tokens` where expires_at < now.

    Expired tokens cannot authenticate (auth path enforces TTL) but they
    keep the row + hash searchable. Per CROSS-10-PAT-1 (covered by
    CROSS-RETENTION-1) the audit asked these be purged.
    """
    async def _run() -> int:
        async with AsyncSessionLocal() as session:
            res = await session.execute(
                text(
                    "DELETE FROM personal_access_tokens "
                    "WHERE expires_at IS NOT NULL AND expires_at < now()"
                ),
            )
            await session.commit()
            return res.rowcount or 0

    try:
        deleted = asyncio.run(_run())
    except Exception as exc:
        context.log.warning(f"expired_pats_cleanup skipped: {exc}")
        return {"deleted": 0, "skipped": True}
    context.log.info(f"expired_pats_cleanup deleted={deleted}")
    return {"deleted": deleted}


@job
def expired_pats_cleanup_job():
    expired_pats_cleanup_op()


@schedule(
    cron_schedule="15 5 * * *",
    job=expired_pats_cleanup_job,
    execution_timezone=settings.APP_TIMEZONE,
    default_status=DefaultScheduleStatus.RUNNING,
)
def expired_pats_cleanup_schedule(context: ScheduleEvaluationContext):
    return RunRequest(
        run_key=f"pat-cleanup-{context.scheduled_execution_time:%Y%m%d}"
    )


# ─── Dagster local compute logs & artifacts cleanup ─────────────────────────
# LocalComputeLogManager writes stdout/stderr per run under
# `$DAGSTER_HOME/logs/<run_id>/`; LocalArtifactStorage writes op outputs under
# `$DAGSTER_HOME/artifacts/storage/<run_id>/`. Without pruning, long-running
# production deployments accumulate gigabytes of stale run logs on disk.


def _prune_old_dagster_files(base_dir: str, days: int) -> dict[str, int]:
    """Delete files older than `days` under `base_dir` and remove empty leaf dirs.

    Never deletes `base_dir` itself or the `__repository__` sensor log root.
    """
    import shutil
    from pathlib import Path

    root = Path(base_dir)
    if not root.exists() or not root.is_dir():
        return {"files_removed": 0, "dirs_removed": 0, "bytes_freed": 0}

    cutoff_ts = (datetime.now(timezone.utc) - timedelta(days=days)).timestamp()
    files_removed = 0
    dirs_removed = 0
    bytes_freed = 0

    for entry in list(root.iterdir()):
        # Keep top-level __repository__ directory structure; prune only old files inside it.
        if entry.name == "__repository__":
            for f in entry.rglob("*"):
                if f.is_file():
                    try:
                        st = f.stat()
                        if st.st_mtime < cutoff_ts:
                            f.unlink(missing_ok=True)
                            files_removed += 1
                            bytes_freed += st.st_size
                    except OSError:
                        pass
            continue

        if entry.is_dir():
            # A run directory is safe to delete if every file inside is older than cutoff.
            try:
                latest_mtime = entry.stat().st_mtime
                dir_bytes = 0
                dir_files = 0
                for f in entry.rglob("*"):
                    if f.is_file():
                        st = f.stat()
                        if st.st_mtime > latest_mtime:
                            latest_mtime = st.st_mtime
                        dir_bytes += st.st_size
                        dir_files += 1
                if latest_mtime < cutoff_ts:
                    shutil.rmtree(entry, ignore_errors=True)
                    dirs_removed += 1
                    files_removed += dir_files
                    bytes_freed += dir_bytes
            except OSError:
                pass
        elif entry.is_file():
            try:
                st = entry.stat()
                if st.st_mtime < cutoff_ts:
                    entry.unlink(missing_ok=True)
                    files_removed += 1
                    bytes_freed += st.st_size
            except OSError:
                pass

    return {
        "files_removed": files_removed,
        "dirs_removed": dirs_removed,
        "bytes_freed": bytes_freed,
    }


@op
def dagster_compute_logs_cleanup_op(context) -> dict:
    """Prune Dagster local compute logs and artifacts older than retention horizon.

    Dev: 7d. Prod: 30d.
    """
    days = _retention_days(7, 30)
    dagster_home = settings.DAGSTER_HOME
    logs_stats = _prune_old_dagster_files(os.path.join(dagster_home, "logs"), days)
    # LocalArtifactStorage keeps one directory per run under `storage/`; prune
    # at that level (the `artifacts/` root holds only `storage/` itself).
    artifacts_stats = _prune_old_dagster_files(
        os.path.join(dagster_home, "artifacts", "storage"), days
    )
    summary = {
        "retention_days": days,
        "logs": logs_stats,
        "artifacts": artifacts_stats,
    }
    context.log.info(f"dagster_compute_logs_cleanup {summary}")
    return summary


@job
def dagster_compute_logs_cleanup_job():
    dagster_compute_logs_cleanup_op()


@schedule(
    cron_schedule="30 5 * * *",
    job=dagster_compute_logs_cleanup_job,
    execution_timezone=settings.APP_TIMEZONE,
    default_status=DefaultScheduleStatus.RUNNING,
)
def dagster_compute_logs_cleanup_schedule(context: ScheduleEvaluationContext):
    return RunRequest(
        run_key=f"dagster-logs-cleanup-{context.scheduled_execution_time:%Y%m%d}"
    )
