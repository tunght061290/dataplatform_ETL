"""A live worker keeps its run alive through a long publish, and a reaped one
publishes nothing (13/10 audit F06)."""
from __future__ import annotations

import asyncio
import uuid

import pytest

from orchestration.assets import _liveness


@pytest.mark.asyncio
async def test_a_long_step_keeps_beating_and_stops_when_it_ends(monkeypatch):
    beats: list[str] = []

    async def _beat(run_id):
        beats.append(run_id)

    monkeypatch.setattr(_liveness.db, "update_heartbeat", _beat)
    async with _liveness.keep_alive("r1", beat_seconds=0.01):
        await asyncio.sleep(0.08)  # a COUNT/ANALYZE/rename with no progress of its own
    during = len(beats)
    await asyncio.sleep(0.05)

    assert during >= 4
    assert len(beats) == during, "no beat once the step is over"


@pytest.mark.asyncio
async def test_a_step_stuck_past_the_cap_stops_beating(monkeypatch):
    beats: list[str] = []

    async def _beat(run_id):
        beats.append(run_id)

    monkeypatch.setattr(_liveness.db, "update_heartbeat", _beat)
    async with _liveness.keep_alive("r1", max_seconds=0.03, beat_seconds=0.01):
        await asyncio.sleep(0.15)

    assert 2 <= len(beats) <= 6


@pytest.mark.asyncio
async def test_a_failing_heartbeat_never_fails_the_step(monkeypatch):
    async def _down(_run_id):
        raise OSError("pg down")

    monkeypatch.setattr(_liveness.db, "update_heartbeat", _down)
    async with _liveness.keep_alive("r1", beat_seconds=0.01):
        await asyncio.sleep(0.03)


async def _run_with_status(db_session, admin_user, status):
    from app.models.connection import Connection
    from app.models.pipeline import Pipeline
    from app.models.pipeline_run import PipelineRun

    tag = uuid.uuid4().hex[:6]
    conn = Connection(name=f"lv{tag}", slug=f"lv{tag}", db_type="oracle", host="h", port=1,
                      database_name="d", username="u", roles=["source"])
    db_session.add(conn)
    await db_session.flush()
    pipe = Pipeline(name=f"lv{tag}", source_connection_id=conn.id, source_table="T",
                    sink_table="T", status="active", created_by=admin_user.id)
    db_session.add(pipe)
    await db_session.flush()
    run = PipelineRun(pipeline_id=pipe.id, run_number=1, status=status, triggered_by="manual")
    db_session.add(run)
    await db_session.commit()
    return str(run.id)


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["failed", "success", "partial_success", "canceled"])
async def test_a_run_finalized_under_its_worker_is_not_published(db_session, admin_user, status):
    run_id = await _run_with_status(db_session, admin_user, status)

    with pytest.raises(_liveness.RunNoLongerOwned):
        await _liveness.assert_owned(run_id)


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["running", "canceling"])
async def test_a_live_run_is_still_its_workers(db_session, admin_user, status):
    await _liveness.assert_owned(await _run_with_status(db_session, admin_user, status))


@pytest.mark.asyncio
async def test_an_unknown_run_is_never_fenced(db_session):
    await _liveness.assert_owned(str(uuid.uuid4()))


def test_the_fence_cannot_be_swallowed_by_a_publish_steps_except_exception():
    assert not issubclass(_liveness.RunNoLongerOwned, Exception)


@pytest.mark.asyncio
async def test_a_reaped_run_leaves_its_branches_to_the_healer(db_session, admin_user, monkeypatch):
    from orchestration.assets import _iceberg_publish as wap

    called: list[str] = []

    async def _unfenced(*_a, **_k):
        called.append("published")
        return {"published": {}, "failures": {}}

    monkeypatch.setattr(wap, "_publish_staged_unfenced", _unfenced)
    closed = await _run_with_status(db_session, admin_user, "failed")
    with pytest.raises(_liveness.RunNoLongerOwned):
        await wap.publish_staged(closed, {})
    assert called == []

    live = await _run_with_status(db_session, admin_user, "running")
    assert await wap.publish_staged(live, {}) == {"published": {}, "failures": {}}
    assert called == ["published"]
