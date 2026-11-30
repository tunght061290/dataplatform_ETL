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
    ]
    for sched in schedules:
        assert sched.default_status == DefaultScheduleStatus.RUNNING, sched.name
        assert sched.execution_timezone == settings.APP_TIMEZONE, sched.name
    assert retention.iceberg_expire_snapshots_schedule.cron_schedule == "30 13 * * *"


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
