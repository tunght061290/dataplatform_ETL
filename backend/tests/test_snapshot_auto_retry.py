"""Bounded transient auto-retry of direct Snapshot SSH runs."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import uuid4

from app.queue.tasks.snapshot_sync import (
    SNAPSHOT_AUTO_RETRY_BACKOFF_MINUTES,
    SNAPSHOT_AUTO_RETRY_MAX_AGE_HOURS,
    SNAPSHOT_AUTO_RETRY_MAX_ATTEMPTS,
    auto_retry_job_id,
    is_transient_snapshot_error,
    plan_snapshot_auto_retry,
)

_LOST_CONNECTION = "1 file lỗi — team_contract: (2013, 'Lost connection to MySQL server during query')"


def _run(
    *,
    status: str = "failed",
    triggered_by: str = "schedule",
    finished_at: datetime | None = None,
    error_message: str | None = _LOST_CONNECTION,
    run_metadata: dict | None = None,
    parent_run_id=None,
):
    now = finished_at or datetime(2026, 12, 6, 5, 37, tzinfo=timezone.utc)
    return SimpleNamespace(
        id=uuid4(),
        status=status,
        triggered_by=triggered_by,
        created_at=now - timedelta(minutes=15),
        finished_at=now,
        error_message=error_message,
        run_metadata=run_metadata or {"stage": "loading_gold", "window": "1200"},
        parent_run_id=parent_run_id,
    )


def _snapshot(*, key="20261206_120101", window="1200", state="gold_failed", run_id=None, completed_at=None):
    return SimpleNamespace(
        id=uuid4(),
        snapshot_key=key,
        snapshot_window=window,
        state=state,
        completed_at=completed_at,
        snapshot_metadata={"run_id": str(run_id)} if run_id else {},
    )


def _file(table: str, state: str = "reconciled"):
    return SimpleNamespace(source_table=table, state=state)


def test_transient_error_classifier() -> None:
    assert is_transient_snapshot_error(_LOST_CONNECTION) is True
    assert is_transient_snapshot_error("(1205, 'Lock wait timeout exceeded')") is True
    assert is_transient_snapshot_error("Waiting for table metadata lock") is True
    assert is_transient_snapshot_error(
        "(2003, \"Can't connect to MySQL server on 'lake' ([Errno 111] Connection refused)\")"
    ) is True
    assert is_transient_snapshot_error("SSH connection timed out while reading banner") is True
    assert is_transient_snapshot_error("ORA-00028: your session has been killed") is True
    assert is_transient_snapshot_error("503 Service Unavailable") is True

    # Non-transient failures are never auto-retried.
    assert is_transient_snapshot_error("") is False
    assert is_transient_snapshot_error(None) is False
    assert is_transient_snapshot_error("Metadata snapshot đã thay đổi; schema drift") is False
    assert is_transient_snapshot_error("Oracle quality ghi nhận 2 bảng lệch") is False
    assert is_transient_snapshot_error("Thiếu file CSV cho bảng team") is False
    assert is_transient_snapshot_error("Authentication failed: invalid password") is False
    assert is_transient_snapshot_error(
        "(1045, \"Access denied for user 'loader'@'192.0.2.1' (using password: YES)\")"
    ) is False
    assert is_transient_snapshot_error("Run bị hủy bởi người vận hành") is False
    assert is_transient_snapshot_error("Một run khác đang giữ execution lock") is False
    # A number that is not an error code is not a lost connection.
    assert is_transient_snapshot_error("2013 dòng đã nạp trước khi dừng") is False


def test_retries_only_failed_files_after_cooldown() -> None:
    t0 = datetime(2026, 12, 6, 5, 37, tzinfo=timezone.utc)
    r1 = _run(finished_at=t0)
    snap = _snapshot(run_id=r1.id)
    files = [_file("department", "reconciled"), _file("team_contract", "load_failed")]

    plan, reason = plan_snapshot_auto_retry(
        latest_run=r1, recent_runs=[r1], latest_snapshot=snap, snapshot_files=files,
        now=t0 + timedelta(minutes=SNAPSHOT_AUTO_RETRY_BACKOFF_MINUTES[0] - 5),
    )
    assert plan is None and reason == "cooldown"

    plan, reason = plan_snapshot_auto_retry(
        latest_run=r1, recent_runs=[r1], latest_snapshot=snap, snapshot_files=files,
        now=t0 + timedelta(minutes=SNAPSHOT_AUTO_RETRY_BACKOFF_MINUTES[0]),
    )
    assert reason == "retry_failed_files"
    assert plan is not None
    assert plan.snapshot_key == "20261206_120101"
    assert plan.window is None
    assert plan.source_tables == ["team_contract"]
    assert plan.force is True
    assert plan.attempt == 1
    assert plan.parent_run_id == r1.id


def test_backoff_and_max_attempts_cap() -> None:
    t0 = datetime(2026, 12, 6, 5, 37, tzinfo=timezone.utc)
    r0 = _run(triggered_by="schedule", finished_at=t0)
    r1 = _run(triggered_by="auto_retry", parent_run_id=r0.id, finished_at=t0 + timedelta(minutes=12))
    snap = _snapshot(run_id=r1.id)
    files = [_file("team_contract", "load_failed")]

    plan, reason = plan_snapshot_auto_retry(
        latest_run=r1, recent_runs=[r1, r0], latest_snapshot=snap, snapshot_files=files,
        now=r1.finished_at + timedelta(minutes=15),
    )
    assert plan is None and reason == "cooldown"

    plan, reason = plan_snapshot_auto_retry(
        latest_run=r1, recent_runs=[r1, r0], latest_snapshot=snap, snapshot_files=files,
        now=r1.finished_at + timedelta(minutes=SNAPSHOT_AUTO_RETRY_BACKOFF_MINUTES[1]),
    )
    assert plan is not None
    assert plan.attempt == SNAPSHOT_AUTO_RETRY_MAX_ATTEMPTS
    assert plan.parent_run_id == r1.id

    r2 = _run(triggered_by="auto_retry", parent_run_id=r1.id, finished_at=r1.finished_at + timedelta(minutes=22))
    plan, reason = plan_snapshot_auto_retry(
        latest_run=r2, recent_runs=[r2, r1, r0], latest_snapshot=_snapshot(run_id=r2.id),
        snapshot_files=files, now=r2.finished_at + timedelta(minutes=30),
    )
    assert plan is None and reason == "max_attempts_reached"


def test_skips_non_transient_manual_stale_and_bad_files() -> None:
    t0 = datetime(2026, 12, 6, 5, 37, tzinfo=timezone.utc)

    manual = _run(triggered_by="manual", finished_at=t0)
    plan, reason = plan_snapshot_auto_retry(
        latest_run=manual, recent_runs=[manual], latest_snapshot=_snapshot(run_id=manual.id),
        snapshot_files=[_file("t1", "load_failed")], now=t0 + timedelta(minutes=15),
    )
    assert plan is None and reason == "not_automatic_run"

    old = _run(finished_at=t0)
    plan, reason = plan_snapshot_auto_retry(
        latest_run=old, recent_runs=[old], latest_snapshot=_snapshot(run_id=old.id),
        snapshot_files=[_file("t1", "load_failed")],
        now=t0 + timedelta(hours=SNAPSHOT_AUTO_RETRY_MAX_AGE_HOURS, minutes=1),
    )
    assert plan is None and reason == "too_old"

    r1 = _run(finished_at=t0)
    plan, reason = plan_snapshot_auto_retry(
        latest_run=r1, recent_runs=[r1], latest_snapshot=_snapshot(run_id=r1.id),
        snapshot_files=[_file("t1", "load_failed"), _file("t2", "invalid")],
        now=t0 + timedelta(minutes=15),
    )
    assert plan is None and reason == "non_transient_file_state"

    running = _run(status="running", finished_at=t0)
    plan, reason = plan_snapshot_auto_retry(
        latest_run=running, recent_runs=[running], latest_snapshot=None, snapshot_files=[],
        now=t0 + timedelta(minutes=15),
    )
    assert plan is None and reason == "latest_status_running"


def test_pre_snapshot_ssh_timeout_retries_window() -> None:
    t0 = datetime(2026, 12, 6, 5, 5, tzinfo=timezone.utc)
    r1 = _run(
        finished_at=t0,
        error_message="SSH connection timed out to 192.0.2.40:22",
        run_metadata={"stage": "connecting_source", "window": "1200"},
    )
    prev_snap = _snapshot(key="20261205_230101", window="2300", state="gold_success",
                          completed_at=t0 - timedelta(hours=13))
    plan, reason = plan_snapshot_auto_retry(
        latest_run=r1, recent_runs=[r1], latest_snapshot=prev_snap, snapshot_files=[],
        now=t0 + timedelta(minutes=12),
    )
    assert reason == "retry_pre_snapshot"
    assert plan is not None
    assert (plan.snapshot_key, plan.window, plan.source_tables, plan.force, plan.attempt) == (
        None, "1200", None, False, 1)


def test_the_same_window_failing_on_two_days_gets_two_job_ids() -> None:
    """The queue keeps a finished job's result for a day: a job id built from
    the window alone would be taken by yesterday's retry, and today's retry
    run would fail to enqueue."""
    pipe = uuid4()
    meta = {"stage": "connecting_source", "window": "1200"}
    ids = []
    for day in (6, 7):
        t0 = datetime(2026, 12, day, 5, 5, tzinfo=timezone.utc)
        run = _run(finished_at=t0, error_message="SSH connection timed out", run_metadata=meta)
        plan, _ = plan_snapshot_auto_retry(
            latest_run=run, recent_runs=[run], latest_snapshot=None, snapshot_files=[],
            now=t0 + timedelta(minutes=12),
        )
        ids.append(auto_retry_job_id(pipe, plan))
    assert ids[0] != ids[1]
    assert all(i.startswith(f"snapshot:auto-retry:{pipe}:") and i.endswith(":a1") for i in ids)
