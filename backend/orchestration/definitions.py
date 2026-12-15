"""Dagster Definitions entry point — batch ingestion.

Jobs:
- `dataplatform_pipeline_job`: source readiness gate, then `ingest_pipeline`
  (SeaTunnel submit/poll, publish to the Iceberg lake).
- `pipeline_trigger_job`: builds a run's job config and dispatches it.
- `catalog_sync_job`: crawls a source's dictionary into the catalog cache the
  pipeline wizard reads.

The job name must match `settings.DAGSTER_JOB_NAME`.
"""
from dagster import Definitions, in_process_executor, job

from app.core.config import settings

from orchestration.assets.alert_eval import (
    alert_evaluator_job,
    alert_evaluator_schedule,
)
from orchestration.assets.catalog import catalog_sync_op
from orchestration.assets.seatunnel import ingest_pipeline
from orchestration.jobs.pipeline_trigger import pipeline_trigger_job
from orchestration.ops.source_readiness_op import source_readiness_check_op
from orchestration.assets.system_health import (
    system_health_collector_job,
    system_health_schedule,
)
from orchestration.schedules.catalog import catalog_sync_schedule
from orchestration.schedules.catalog_nightly import catalog_nightly_schedule
from orchestration.schedules.retention import (
    audit_log_cleanup_job,
    audit_log_cleanup_schedule,
    dagster_compute_logs_cleanup_job,
    dagster_compute_logs_cleanup_schedule,
    expired_pats_cleanup_job,
    expired_pats_cleanup_schedule,
    iceberg_expire_snapshots_job,
    iceberg_expire_snapshots_schedule,
    lake_month_end_retention_job,
    lake_month_end_retention_schedule,
    notifications_cleanup_job,
    notifications_cleanup_schedule,
    pipeline_runs_cleanup_job,
    pipeline_runs_cleanup_schedule,
    query_history_cleanup_job,
    query_history_cleanup_schedule,
    query_profile_cleanup_job,
    query_profile_cleanup_schedule,
)
from orchestration.sensors.reconciliation_trigger import (
    reconciliation_trigger_sensor,
)
from orchestration.sensors.batch_freshness_reconciler import (
    batch_freshness_reconciler,
)
from orchestration.sensors.batch_partial_success_retry import (
    batch_partial_success_retry_sensor,
)
# Pipeline cron scheduler: polls pipelines.cron_expression and triggers
# runs through PipelineRunService.trigger(triggered_by='schedule').
from orchestration.sensors.pipeline_scheduler import pipeline_scheduler
from orchestration.sensors.batch_backfill import batch_backfill_sensor
from orchestration.sensors.batch_freshness import batch_freshness_sensor
# Last-resort safety net for pipeline_runs stuck at 'running' when the
# Dagster op dies before mark_terminal() can write.
from orchestration.sensors.orphan_run_sweeper import orphan_run_sweeper
from orchestration.sensors.batch_orphan_job_reaper import (
    batch_orphan_job_reaper,
)
# Sensor heartbeat watchdog: alerts when an active sensor stops ticking
# (a code-server OOM that `dagster-daemon liveness-check` cannot see).
from orchestration.sensors.sensor_watchdog import sensor_watchdog
# Cross-container liveness: reports the worker (and API) when their
# heartbeats stop — the worker cannot report its own death.
from orchestration.sensors.runtime_watchdog import runtime_watchdog


# `dp/slot` puts every run of this job in the ingest pool of dagster.yaml,
# whatever launched it (sensor, API, retry). Job tags are copied onto each
# run at creation, so no launch path can forget it.
@job(
    name=settings.DAGSTER_JOB_NAME,
    executor_def=in_process_executor,
    tags={"dp/slot": "ingest"},
)
def dataplatform_pipeline_job():
    # The readiness op answers ready=True at once for a pipeline without
    # checks (~50 ms), so it always gates ingest_pipeline.
    readiness = source_readiness_check_op()
    ingest_pipeline(start=readiness)


@job(name="catalog_sync_job")
def catalog_sync_job():
    catalog_sync_op()


defs = Definitions(
    assets=[],
    jobs=[
        dataplatform_pipeline_job,
        pipeline_trigger_job,
        catalog_sync_job,
        system_health_collector_job,
        alert_evaluator_job,
        # Lake storage: expired snapshots, dead refs and orphan files
        iceberg_expire_snapshots_job,
        # Past months keep their last day only (LAKE_MONTH_END_RETENTION)
        lake_month_end_retention_job,
        query_profile_cleanup_job,
        audit_log_cleanup_job,
        notifications_cleanup_job,
        pipeline_runs_cleanup_job,
        query_history_cleanup_job,
        expired_pats_cleanup_job,
        dagster_compute_logs_cleanup_job,
    ],
    schedules=[
        catalog_sync_schedule,
        # Heavy sources (auto_crawl_disabled=true) — crawled at night
        catalog_nightly_schedule,
        system_health_schedule,
        alert_evaluator_schedule,
        iceberg_expire_snapshots_schedule,
        lake_month_end_retention_schedule,
        query_profile_cleanup_schedule,
        audit_log_cleanup_schedule,
        notifications_cleanup_schedule,
        pipeline_runs_cleanup_schedule,
        query_history_cleanup_schedule,
        expired_pats_cleanup_schedule,
        dagster_compute_logs_cleanup_schedule,
    ],
    sensors=[
        batch_backfill_sensor,
        batch_freshness_sensor,
        pipeline_scheduler,
        # Count check source vs target after an ingest success (+ grace).
        reconciliation_trigger_sensor,
        # One retry of the failed tables of a partial_success run.
        batch_partial_success_retry_sensor,
        # Runs a scheduled occurrence that never produced a run.
        batch_freshness_reconciler,
        orphan_run_sweeper,
        batch_orphan_job_reaper,
        sensor_watchdog,
        runtime_watchdog,
    ],
    resources={},
)
