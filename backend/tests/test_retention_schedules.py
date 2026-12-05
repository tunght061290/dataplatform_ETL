"""Regression tests for Dagster retention and cleanup schedules."""
from __future__ import annotations

from dagster import DefaultScheduleStatus

from app.core.config import settings
from orchestration.schedules import retention


def test_all_retention_schedules_enabled_with_app_timezone():
    schedules = [
        retention.iceberg_expire_snapshots_schedule,
        retention.lake_month_end_retention_schedule,
        retention.query_profile_cleanup_schedule,
        retention.audit_log_cleanup_schedule,
        retention.notifications_cleanup_schedule,
        retention.pipeline_runs_cleanup_schedule,
        retention.query_history_cleanup_schedule,
        retention.expired_pats_cleanup_schedule,
        retention.dagster_compute_logs_cleanup_schedule,
    ]
    for sched in schedules:
        assert sched.default_status == DefaultScheduleStatus.RUNNING, sched.name
        assert sched.execution_timezone == settings.APP_TIMEZONE, sched.name
    assert retention.iceberg_expire_snapshots_schedule.cron_schedule == "30 13 * * *"


def test_prune_old_dagster_files(tmp_path):
    import os
    import time

    old_run = tmp_path / "run-old-111"
    (old_run / "compute_logs").mkdir(parents=True)
    old_file = old_run / "compute_logs" / "step.out"
    old_file.write_text("old log")

    fresh_run = tmp_path / "run-fresh-222"
    (fresh_run / "compute_logs").mkdir(parents=True)
    fresh_file = fresh_run / "compute_logs" / "step.out"
    fresh_file.write_text("fresh log")

    repo_dir = tmp_path / "__repository__" / "pipeline_scheduler"
    repo_dir.mkdir(parents=True)
    old_sensor_log = repo_dir / "old.log"
    old_sensor_log.write_text("old sensor")

    old_ts = time.time() - 40 * 86400
    os.utime(old_file, (old_ts, old_ts))
    os.utime(old_run, (old_ts, old_ts))
    os.utime(old_sensor_log, (old_ts, old_ts))

    stats = retention._prune_old_dagster_files(str(tmp_path), days=30)
    assert not old_run.exists()
    assert fresh_run.exists() and fresh_file.exists()
    assert (tmp_path / "__repository__").exists()
    assert not old_sensor_log.exists()
    assert stats["dirs_removed"] == 1
    assert stats["files_removed"] == 2


def test_retention_days_defaults_to_prod_in_production(monkeypatch):
    monkeypatch.delenv("RETENTION_PROFILE", raising=False)
    monkeypatch.setattr(retention.settings, "ENVIRONMENT", "production")
    assert retention._retention_days(7, 30) == 30
    assert retention._retention_days(30, 365) == 365

    monkeypatch.setattr(retention.settings, "ENVIRONMENT", "development")
    assert retention._retention_days(7, 30) == 7
    assert retention._retention_days(30, 365) == 30

    monkeypatch.setenv("RETENTION_PROFILE", "prod")
    assert retention._retention_days(30, 365) == 365


def test_compute_logs_cleanup_prunes_artifacts_per_run(tmp_path, monkeypatch):
    """`artifacts/` holds a single `storage/` dir; runs live one level below."""
    import os
    import time

    from dagster import build_op_context

    storage = tmp_path / "artifacts" / "storage"
    old_run = storage / "run-old" / "ingest_pipeline"
    fresh_run = storage / "run-fresh" / "ingest_pipeline"
    for d in (old_run, fresh_run):
        d.mkdir(parents=True)
        (d / "result").write_text("pickle")
    # A finished run's directories age with it: their mtime is the last write.
    old_ts = time.time() - 40 * 86400
    for path in (old_run / "result", old_run, old_run.parent):
        os.utime(path, (old_ts, old_ts))
    (tmp_path / "logs").mkdir()

    monkeypatch.setattr(retention.settings, "DAGSTER_HOME", str(tmp_path))
    monkeypatch.setenv("RETENTION_PROFILE", "prod")
    summary = retention.dagster_compute_logs_cleanup_op(build_op_context())

    assert not (storage / "run-old").exists()
    assert (storage / "run-fresh").exists()
    assert storage.exists()
    assert summary["artifacts"]["dirs_removed"] == 1
