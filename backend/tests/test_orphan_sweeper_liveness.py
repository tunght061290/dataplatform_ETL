"""Tests cho orphan_run_sweeper liveness-based (088 / 2026-06-11).

Sự cố b4c38dcd: sweep theo TUỔI 60' reap nhầm batch hợp lệ 2h13'. Fix:
'running' sweep theo heartbeat — các case phủ ở đây chạy _SWEEP_SQL thật
trên test PG (không mock) để khớp đúng hành vi make_interval/CASE.
"""
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import text

from orchestration.sensors.orphan_run_sweeper import (
    HEARTBEAT_STALE_MIN,
    ORPHAN_THRESHOLD_MIN,
    RUNNING_MIN_AGE_MIN,
    STUCK_CANCELING_THRESHOLD_MIN,
    STUCK_INFLIGHT_THRESHOLD_MIN,
    _SWEEP_SQL,
)


def _ago(minutes: float) -> datetime:
    return datetime.now(timezone.utc) - timedelta(minutes=minutes)


async def _mk_conn(db) -> uuid.UUID:
    """Connection tối thiểu (FK NOT NULL của pipelines)."""
    cid = uuid.uuid4()
    await db.execute(
        text(
            """
            INSERT INTO connections
                (id, name, slug, sink_table_prefix, db_type, host, port,
                 database_name, username, ssl_enabled, conn_timeout,
                 max_pool_size, roles)
            VALUES (:id, :name, :slug, :slug, 'postgresql', 'h', 5432, 'd',
                    'u', false, 30, 10, ARRAY['source'])
            """
        ),
        {
            "id": str(cid),
            "name": f"sweep-conn-{cid.hex[:8]}",
            "slug": f"swc{cid.hex[:8]}",
        },
    )
    return cid


async def _mk_pipeline(db, *, sync_mode="full_load") -> uuid.UUID:
    pid = uuid.uuid4()
    cid = await _mk_conn(db)
    await db.execute(
        text(
            """
            INSERT INTO pipelines
                (id, name, source_connection_id, source_table,
                 sink_table, sync_mode, status)
            VALUES (:id, :name, :conn, 't', :sink, :mode, 'active')
            """
        ),
        {
            "id": str(pid),
            "name": f"sweep-test-{pid.hex[:8]}",
            "conn": str(cid),
            "sink": f"sink_{pid.hex[:8]}",
            "mode": sync_mode,
        },
    )
    return pid


async def _mk_run(
    db, pipeline_id, *, status="running", started_min_ago=0.0,
    heartbeat_min_ago=None,
) -> uuid.UUID:
    rid = uuid.uuid4()
    await db.execute(
        text(
            """
            INSERT INTO pipeline_runs
                (id, pipeline_id, run_number, status, triggered_by,
                 started_at, heartbeat_at, created_at)
            VALUES (:id, :pid, :num, :status, 'manual',
                    :started, :hb, :started)
            """
        ),
        {
            "id": str(rid),
            "pid": str(pipeline_id),
            # run_number unique per pipeline — dùng phần int của uuid.
            "num": rid.int % 1_000_000,
            "status": status,
            "started": _ago(started_min_ago),
            "hb": _ago(heartbeat_min_ago) if heartbeat_min_ago is not None else None,
        },
    )
    return rid


async def _sweep(db) -> set:
    res = await db.execute(
        text(_SWEEP_SQL),
        {
            "running_thr": ORPHAN_THRESHOLD_MIN,
            "waiting_thr": 15,
            "hb_stale": HEARTBEAT_STALE_MIN,
            "running_min_age": RUNNING_MIN_AGE_MIN,
            "stuck_thr": STUCK_INFLIGHT_THRESHOLD_MIN,
            "cancel_thr": STUCK_CANCELING_THRESHOLD_MIN,
            "hb_label": f"heartbeat stale >{HEARTBEAT_STALE_MIN} min",
            "running_label": f"no terminal status after {ORPHAN_THRESHOLD_MIN} min",
            "waiting_label": "no terminal status after 15 min",
            "stuck_label": (
                f"stuck in-flight >{STUCK_INFLIGHT_THRESHOLD_MIN} min"
            ),
        },
    )
    return {row[0] for row in res.fetchall()}


@pytest.mark.asyncio
async def test_long_running_with_fresh_heartbeat_not_reaped(db_session):
    """Case b4c38dcd: batch 2h+ hợp lệ, heartbeat tươi → KHÔNG reap."""
    pid = await _mk_pipeline(db_session)
    rid = await _mk_run(
        db_session, pid, started_min_ago=135, heartbeat_min_ago=0.2,
    )
    reaped = await _sweep(db_session)
    assert rid not in reaped


@pytest.mark.asyncio
async def test_stale_heartbeat_reaped_fast(db_session):
    """Op chết thật (heartbeat stale 12' > 10') + tuổi 20' → reap NGAY,
    không phải đợi 60' như cũ."""
    pid = await _mk_pipeline(db_session)
    rid = await _mk_run(
        db_session, pid, started_min_ago=20, heartbeat_min_ago=12,
    )
    reaped = await _sweep(db_session)
    assert rid in reaped
    # Row đã flip failed + message nói rõ heartbeat.
    row = (await db_session.execute(
        text("SELECT status, error_message FROM pipeline_runs WHERE id=:id"),
        {"id": str(rid)},
    )).one()
    assert row[0] == "failed"
    assert "heartbeat stale" in row[1]


@pytest.mark.asyncio
async def test_stale_heartbeat_but_too_young_not_reaped(db_session):
    """Heartbeat stale nhưng tuổi < min-age 15' → chưa reap (đệm chống race
    lúc op vừa khởi động/restart)."""
    pid = await _mk_pipeline(db_session)
    rid = await _mk_run(
        db_session, pid, started_min_ago=12, heartbeat_min_ago=11,
    )
    reaped = await _sweep(db_session)
    assert rid not in reaped


@pytest.mark.asyncio
async def test_legacy_no_heartbeat_uses_old_60min_threshold(db_session):
    """Run pre-088 (heartbeat NULL): giữ hành vi cũ — 70' reap, 30' không."""
    pid = await _mk_pipeline(db_session)
    old = await _mk_run(db_session, pid, started_min_ago=70)
    young = await _mk_run(db_session, pid, started_min_ago=30)
    reaped = await _sweep(db_session)
    assert old in reaped
    assert young not in reaped


@pytest.mark.asyncio
async def test_waiting_source_threshold_unchanged(db_session):
    pid = await _mk_pipeline(db_session)
    rid = await _mk_run(
        db_session, pid, status="waiting_source", started_min_ago=20,
    )
    reaped = await _sweep(db_session)
    assert rid in reaped


@pytest.mark.asyncio
async def test_cdc_runs_never_reaped(db_session):
    """CDC chạy 'running' vĩnh viễn by design — filter giữ nguyên."""
    pid = await _mk_pipeline(db_session, sync_mode="cdc")
    rid = await _mk_run(
        db_session, pid, started_min_ago=999, heartbeat_min_ago=999,
    )
    reaped = await _sweep(db_session)
    assert rid not in reaped


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["canceling", "pending", "queued"])
async def test_stuck_inflight_reaped_after_threshold(db_session, status):
    """[2026-06-23] Root-cause TEST_BATCH_2: run kẹt canceling/pending/queued
    (job Dagster chết, không asset-loop flip) — quá 30' phải bị reap, nếu
    không sẽ chặn trigger vĩnh viễn."""
    pid = await _mk_pipeline(db_session)
    rid = await _mk_run(
        db_session, pid, status=status, started_min_ago=35,
    )
    reaped = await _sweep(db_session)
    assert rid in reaped


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["canceling", "pending", "queued"])
async def test_fresh_inflight_not_reaped(db_session, status):
    """Run in-flight còn mới (<30') KHÔNG bị reap — tránh giết run vừa tạo /
    đang chờ slot queue hợp lệ."""
    pid = await _mk_pipeline(db_session)
    rid = await _mk_run(
        db_session, pid, status=status, started_min_ago=5,
    )
    reaped = await _sweep(db_session)
    assert rid not in reaped


@pytest.mark.asyncio
async def test_a_queued_run_waiting_for_its_source_is_not_reaped(db_session):
    """The dispatcher waits up to 90 minutes for a busy source and touches the
    run's heartbeat on every retry. Reaped at 30 minutes by age alone, the run
    was marked failed and the dispatcher then silently dropped that day's load.
    """
    pid = await _mk_pipeline(db_session)
    waiting = await _mk_run(
        db_session, pid, status="queued", started_min_ago=40, heartbeat_min_ago=1,
    )
    abandoned = await _mk_run(
        db_session, pid, status="queued", started_min_ago=40,
        heartbeat_min_ago=STUCK_INFLIGHT_THRESHOLD_MIN + 5,
    )
    reaped = await _sweep(db_session)
    assert waiting not in reaped
    assert abandoned in reaped
