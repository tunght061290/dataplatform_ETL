"""Runs waiting for a source's readers take their turns in queue order (14/12/2026).

Each waiting dispatch asks again every two minutes, and the one that asked
first after the source freed up used to get it: DAILY_LARGE,
queued at 08:49, took the source at 08:51 from DAILY_WIDE,
waiting since 08:45, which then waited 35 minutes more. On 12/12 WIDE gave
up after 90 minutes of losing that race.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from dagster import RetryRequested
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.models.connection import Connection
from app.models.pipeline import Pipeline
from app.models.pipeline_run import PipelineRun
from app.models.user import User
from app.repositories.connection_repository import ConnectionRepository
from app.repositories.pipeline_repository import PipelineRepository
from app.repositories.pipeline_run_repository import PipelineRunRepository
from app.services.pipeline_run_service import (
    PipelineRunService,
    SourceConnectionBusyException,
)
from app.services.source_reader_pool import (
    WAITER_FRESH_SECONDS,
    WAITER_STRICT_AFTER_SECONDS,
    ReaderNeed,
    Waiter,
    allocate,
    turns_ahead,
    waiter_need,
    waiters_ahead,
)
from orchestration.jobs import pipeline_trigger as trig
from tests.test_pipeline_runs import (  # noqa: F401 — fixtures
    _MockDagster,
    _patch_lakehouse_urls,
    _two_pipes_on_source,
    src_conn,
)


def _w(need, *, holding=0, waited=60.0, label="W #1"):
    return Waiter(label=label, need=need, holding=holding, waited_seconds=waited)


# ─── The turn rule ───────────────────────────────────────────────────────

def test_an_earlier_waiter_that_can_start_goes_first():
    # 14/12 08:51: the source is free, WIDE (8 of 10) waits, LARGE asks.
    turns = turns_ahead(budget=10, used=0, waiters=[_w(8, label="WIDE #122")])
    assert turns.reserved == 8 and turns.blocker is None
    assert [w.label for w in turns.first] == ["WIDE #122"]
    assert allocate(budget=10, used=0 + turns.reserved, need=ReaderNeed(8, 8), independent=False) is None


def test_a_later_run_still_starts_beside_it_when_both_fit():
    turns = turns_ahead(budget=10, used=0, waiters=[_w(8)])
    assert allocate(budget=10, used=turns.reserved, need=ReaderNeed(2, 2), independent=False) == 2


def test_a_waiter_that_plans_is_counted_once():
    # It holds one reader while it plans; it needs seven more, not eight.
    turns = turns_ahead(budget=10, used=1, waiters=[_w(8, holding=1)])
    assert turns.reserved == 7
    assert allocate(budget=10, used=1 + turns.reserved, need=ReaderNeed(2, 2), independent=False) == 2


def test_a_smaller_run_uses_what_an_earlier_waiter_cannot_use_yet():
    # WIDE holds 8; OTHER waits for 8; a one-reader load fits in the other 2.
    turns = turns_ahead(budget=10, used=8, waiters=[_w(8, waited=300)])
    assert turns.reserved == 0 and turns.blocker is None and turns.first == ()
    assert allocate(budget=10, used=8, need=ReaderNeed(1, 1), independent=False) == 1


def test_after_half_an_hour_nobody_behind_a_waiter_starts():
    turns = turns_ahead(
        budget=10, used=8,
        waiters=[_w(8, waited=WAITER_STRICT_AFTER_SECONDS, label="OTHER #23")],
    )
    assert turns.blocker is not None and turns.blocker.label == "OTHER #23"


def test_waiters_take_their_turns_in_order():
    turns = turns_ahead(budget=10, used=2, waiters=[
        _w(6, label="a"),   # fits: 2 + 6
        _w(4, label="b"),   # 8 + 4 > 10: waits, too young to block
        _w(2, label="c"),   # fits in the last 2
    ])
    assert [w.label for w in turns.first] == ["a", "c"]
    assert turns.reserved == 8 and turns.blocker is None


def test_a_waiter_bigger_than_the_source_runs_alone():
    assert turns_ahead(budget=4, used=0, waiters=[_w(6)]).reserved == 4
    assert turns_ahead(budget=4, used=1, waiters=[_w(6)]).reserved == 0


@pytest.mark.parametrize("awaiting, need", [
    ({"need": 8, "reason": "x"}, 8),
    # Recorded now: a wait for something else.
    ({"need": None, "reason": "lượt này cần 8"}, None),
    # Recorded before this change: the reason says it.
    ({"reason": "DB nguồn đang dùng 8/10 luồng đọc (...); lượt này cần 8 — sẽ chạy"}, 8),
    ({"reason": "Từ điển Oracle chậm"}, None),
    ({"need": True}, None),
    (None, None),
])
def test_what_a_waiter_needs(awaiting, need):
    assert waiter_need(awaiting) == need


# ─── On the database ─────────────────────────────────────────────────────

async def _waiting(db_session, pipe, number, *, need, created, beat=None, claimed=False,
                   since=None, status="queued"):
    awaiting = {"attempt": 3, "max_attempts": 45, "reason": "chờ", "need": need}
    if since is not None:
        awaiting["since"] = since.isoformat()
    run = PipelineRun(
        pipeline_id=pipe.id, run_number=number, status=status, triggered_by="schedule",
        run_metadata={"source_claimed": claimed, "source_readers": 1, "awaiting_source": awaiting},
    )
    db_session.add(run)
    await db_session.flush()
    await db_session.execute(
        text("UPDATE pipeline_runs SET created_at = :c, heartbeat_at = :b WHERE id = :i"),
        {"c": created, "b": beat or datetime.now(timezone.utc), "i": run.id},
    )
    await db_session.commit()
    return run


async def _third_pipe(db_session, admin_user, conn, parallelism):
    pipe = Pipeline(
        name="budget_source_c", source_connection_id=conn.id, source_table="orders_c",
        sink_database="datalake", sink_schema="raw", sink_table="orders_c",
        sync_mode="full_load", seatunnel_job_config="env {}", status="active",
        parallelism=parallelism, created_by=admin_user.id,
    )
    db_session.add(pipe)
    await db_session.commit()
    return pipe


def _svc(db_session, mock):
    return PipelineRunService(
        PipelineRunRepository(db_session),
        PipelineRepository(db_session),
        ConnectionRepository(db_session),
        dagster=mock,
    )


async def _ten_reader_source(db_session, conn):
    conn.extra = {"source_sessions_per_user": "unlimited"}
    conn.max_pool_size = 20
    await db_session.commit()


@pytest.fixture
def needs(monkeypatch):
    """Ten readers on the source, as on the busiest source; each pipeline needs what it is told."""
    import app.services.source_reader_pool as pool

    monkeypatch.setattr(settings, "BATCH_SOURCE_MAX_READER_BUDGET", 10)
    told: dict = {}

    def _need(waves, *, independent):
        n = told.get("n", 1)
        return ReaderNeed(n, n)

    monkeypatch.setattr(pool, "run_reader_need", _need)
    return told


@pytest.mark.asyncio
async def test_waiters_ahead_are_the_live_ones_queued_earlier(
    db_session: AsyncSession, admin_user: User, src_conn: Connection
):
    pipes = await _two_pipes_on_source(db_session, admin_user, src_conn, 1)
    third = await _third_pipe(db_session, admin_user, src_conn, 1)
    now = datetime.now(timezone.utc)
    first = await _waiting(db_session, pipes[0], 1, need=8, created=now - timedelta(minutes=30),
                           since=now - timedelta(minutes=29))
    planning = await _waiting(db_session, pipes[1], 1, need=4, created=now - timedelta(minutes=20),
                              claimed=True)
    # Its dispatch stopped asking: it holds nobody back.
    await _waiting(db_session, third, 1, need=8, created=now - timedelta(minutes=25),
                   beat=now - timedelta(seconds=WAITER_FRESH_SECONDS + 60))

    everyone = await waiters_ahead(db_session, src_conn.id, budget=10)
    assert [(w.label, w.need, w.holding) for w in everyone] == [
        ("budget_source_a #1", 8, 0), ("budget_source_b #1", 4, 1),
    ]
    assert 28 * 60 < everyone[0].waited_seconds < 31 * 60
    assert [w.label for w in await waiters_ahead(
        db_session, src_conn.id, budget=10, run_id=planning.id)] == ["budget_source_a #1"]
    assert await waiters_ahead(db_session, src_conn.id, budget=10, run_id=first.id) == []


@pytest.mark.asyncio
async def test_a_wait_for_something_else_is_no_turn(
    db_session: AsyncSession, admin_user: User, src_conn: Connection
):
    pipes = await _two_pipes_on_source(db_session, admin_user, src_conn, 1)
    now = datetime.now(timezone.utc)
    await _waiting(db_session, pipes[0], 1, need=None, created=now - timedelta(minutes=5))
    # A run that has its readers is no longer waiting.
    await _waiting(db_session, pipes[1], 1, need=8, created=now - timedelta(minutes=4),
                   status="pending", claimed=True)
    assert await waiters_ahead(db_session, src_conn.id, budget=10) == []


@pytest.mark.asyncio
async def test_a_later_run_leaves_the_source_to_an_earlier_waiter(
    db_session: AsyncSession, admin_user: User, src_conn: Connection, needs
):
    """14/12 08:51: LARGE (queued 08:49) took the source WIDE had waited
    for since 08:45. Now the later run waits and says for whom."""
    needs["n"] = 8
    await _ten_reader_source(db_session, src_conn)
    pipes = await _two_pipes_on_source(db_session, admin_user, src_conn, 8)
    now = datetime.now(timezone.utc)
    await _waiting(db_session, pipes[0], 1, need=8, created=now - timedelta(minutes=6))

    mock = _MockDagster()
    with pytest.raises(SourceConnectionBusyException) as caught:
        await _svc(db_session, mock).trigger(pipes[1].id, admin_user.id)
    assert "Nhường lượt" in caught.value.message
    assert "budget_source_a #1" in caught.value.message
    assert caught.value.detail["reader_wait"] is True
    assert caught.value.detail["reader_need"] == 8
    assert mock.launch_calls == []


@pytest.mark.asyncio
async def test_a_later_run_starts_beside_an_earlier_waiter_when_both_fit(
    db_session: AsyncSession, admin_user: User, src_conn: Connection, needs
):
    needs["n"] = 2
    await _ten_reader_source(db_session, src_conn)
    pipes = await _two_pipes_on_source(db_session, admin_user, src_conn, 1)
    now = datetime.now(timezone.utc)
    await _waiting(db_session, pipes[0], 1, need=8, created=now - timedelta(minutes=6))

    mock = _MockDagster()
    run = await _svc(db_session, mock).trigger(pipes[1].id, admin_user.id)
    assert len(mock.launch_calls) == 1
    assert run.run_metadata["source_readers"] == 2


@pytest.mark.asyncio
async def test_a_dead_waiter_holds_nobody_back(
    db_session: AsyncSession, admin_user: User, src_conn: Connection, needs
):
    needs["n"] = 8
    await _ten_reader_source(db_session, src_conn)
    pipes = await _two_pipes_on_source(db_session, admin_user, src_conn, 8)
    now = datetime.now(timezone.utc)
    await _waiting(db_session, pipes[0], 1, need=8, created=now - timedelta(minutes=40),
                   beat=now - timedelta(seconds=WAITER_FRESH_SECONDS + 60))

    mock = _MockDagster()
    await _svc(db_session, mock).trigger(pipes[1].id, admin_user.id)
    assert len(mock.launch_calls) == 1


@pytest.mark.asyncio
async def test_a_long_waiter_keeps_later_runs_from_squeezing_in(
    db_session: AsyncSession, admin_user: User, src_conn: Connection, needs
):
    """A one-reader load may use what a waiter for eight cannot use yet, until
    that waiter has waited half an hour."""
    needs["n"] = 1
    await _ten_reader_source(db_session, src_conn)
    pipes = await _two_pipes_on_source(db_session, admin_user, src_conn, 1)
    holder = await _third_pipe(db_session, admin_user, src_conn, 8)
    db_session.add(PipelineRun(
        pipeline_id=holder.id, run_number=1, status="running", triggered_by="schedule",
        dagster_run_id="still-alive", run_metadata={"source_claimed": True, "source_readers": 8},
    ))
    await db_session.commit()
    now = datetime.now(timezone.utc)
    waiter = await _waiting(db_session, pipes[0], 1, need=8, created=now - timedelta(minutes=10),
                            since=now - timedelta(minutes=10))

    mock = _MockDagster(run_status="STARTED")
    await _svc(db_session, mock).trigger(pipes[1].id, admin_user.id)
    assert len(mock.launch_calls) == 1

    # The squeezed-in run ended; the waiter has now waited 31 minutes.
    await db_session.execute(text(
        "UPDATE pipeline_runs SET status = 'success' WHERE pipeline_id = :p AND id <> :w"
    ), {"p": pipes[1].id, "w": waiter.id})
    await db_session.execute(text(
        "UPDATE pipeline_runs SET metadata = jsonb_set(metadata, '{awaiting_source,since}', "
        "to_jsonb(CAST(:s AS text))) WHERE id = :w"
    ), {"s": (now - timedelta(minutes=31)).isoformat(), "w": waiter.id})
    await db_session.commit()
    with pytest.raises(SourceConnectionBusyException) as caught:
        await _svc(db_session, mock).trigger(pipes[1].id, admin_user.id)
    assert "Nhường nguồn cho budget_source_a #1" in caught.value.message
    assert len(mock.launch_calls) == 1


# ─── The dispatch keeps the run's place ──────────────────────────────────

async def _awaiting(db_session, run_id):
    await db_session.commit()
    return (await db_session.execute(
        text("SELECT metadata->'awaiting_source' FROM pipeline_runs WHERE id = :i"), {"i": run_id},
    )).scalar_one()


@pytest.mark.asyncio
async def test_the_wait_keeps_what_the_run_needs(
    db_session: AsyncSession, admin_user: User, src_conn: Connection
):
    pipes = await _two_pipes_on_source(db_session, admin_user, src_conn, 1)
    run = PipelineRun(
        pipeline_id=pipes[0].id, run_number=1, status="queued", triggered_by="schedule",
        run_metadata={"source_claimed": True, "source_readers": 1},
    )
    db_session.add(run)
    await db_session.commit()
    rid = str(run.id)

    await trig._mark_waiting_for_source(rid, 1, "cần 8", release_reader=True,
                                        reader_wait=True, reader_need=8)
    first = await _awaiting(db_session, run.id)
    assert first["need"] == 8 and first["attempt"] == 1
    # Turned away before planning (the source was full): the need stays.
    await trig._mark_waiting_for_source(rid, 2, "Đang dùng 10/10", release_reader=True,
                                        reader_wait=True)
    second = await _awaiting(db_session, run.id)
    assert second["need"] == 8 and second["since"] == first["since"]
    # Waiting for something else (its own pipeline busy, a slow dictionary).
    await trig._mark_waiting_for_source(rid, 3, "Pipeline đang có run #4", release_reader=True)
    third = await _awaiting(db_session, run.id)
    assert third["need"] is None and waiter_need(third) is None
    assert third["since"] == first["since"]


def _dispatch_op(config):
    context = SimpleNamespace(
        run_id="dispatch-run", retry_number=0,
        log=SimpleNamespace(warning=lambda *_a, **_k: None, info=lambda *_a, **_k: None),
    )
    return trig.dispatch_pipeline_trigger.compute_fn.decorated_fn(context, config)


def test_the_dispatch_passes_on_what_the_refusal_knew(monkeypatch):
    marks = []

    async def _mark(run_id, attempt, message, max_attempts=0, **kwargs):
        marks.append((attempt, kwargs))

    async def _busy(*_a, **_k):
        raise SourceConnectionBusyException(
            "lượt này cần 8", detail={"reader_wait": True, "reader_need": 8},
        )

    monkeypatch.setattr(trig, "_mark_waiting_for_source", _mark)
    monkeypatch.setattr(trig, "_dispatch", _busy)
    config = trig.PipelineTriggerConfig(
        pipeline_id="00000000-0000-0000-0000-000000000001",
        pipeline_run_id="00000000-0000-0000-0000-000000000002",
    )
    with pytest.raises(RetryRequested):
        _dispatch_op(config)
    assert marks == [(1, {"release_reader": True, "reader_wait": True, "reader_need": 8})]


def test_a_refusal_for_another_reason_is_no_reader_wait(monkeypatch):
    marks = []

    async def _mark(run_id, attempt, message, max_attempts=0, **kwargs):
        marks.append(kwargs)

    async def _busy(*_a, **_k):
        raise SourceConnectionBusyException("Pipeline đang có run #4")

    monkeypatch.setattr(trig, "_mark_waiting_for_source", _mark)
    monkeypatch.setattr(trig, "_dispatch", _busy)
    config = trig.PipelineTriggerConfig(
        pipeline_id="00000000-0000-0000-0000-000000000001",
        pipeline_run_id="00000000-0000-0000-0000-000000000002",
    )
    with pytest.raises(RetryRequested):
        _dispatch_op(config)
    assert marks == [{"release_reader": True, "reader_wait": False, "reader_need": None}]
