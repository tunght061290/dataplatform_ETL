"""Focused safety tests for the batch cron scheduler."""

from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest

from app.services.pipeline_run_service import SourceConnectionBusyException
from app.integrations.dagster_client import DagsterClientError
from orchestration.sensors import pipeline_scheduler as scheduler


class _Rows:
    def __init__(self, rows=None, rowcount=0):
        self._rows = rows or []
        self.rowcount = rowcount

    def mappings(self):
        return self

    def all(self):
        return self._rows


class _Session:
    def __init__(self, state):
        self.state = state

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        return False

    async def execute(self, statement, _params=None):
        sql = str(statement)
        if "SELECT id, cron_expression, next_run_at" in sql:
            return _Rows(self.state["rows"])
        # Event-chain scan (Phase 1b). It runs on every tick, so recognize it
        # here instead of letting it land in `updates` and inflate the counts
        # these tests assert on.
        if "d.last_event_run_id IS DISTINCT FROM u.run_id" in sql:
            return _Rows(self.state.get("chain_rows", []))
        # Readiness hold scan (Phase 0), also on every tick.
        if "JOIN pipeline_readiness_checks c" in sql:
            return _Rows(self.state.get("readiness_rows", []))
        self.state["updates"].append((sql, _params))
        return _Rows(rowcount=1)

    async def commit(self):
        self.state["commits"] += 1

    def begin_nested(self):
        # Savepoints are a no-op for this fake; the real-database test below
        # proves their isolation.
        class _Savepoint:
            async def __aenter__(self_inner):
                return self_inner

            async def __aexit__(self_inner, *_args):
                return False

        return _Savepoint()


class _Engine:
    def __init__(self):
        self.disposed = False

    async def dispose(self):
        self.disposed = True


@pytest.mark.asyncio
async def test_busy_source_is_deferred_instead_of_losing_schedule(monkeypatch):
    now = datetime(2026, 8, 10, 8, 0, tzinfo=timezone.utc)
    pipeline_id = uuid4()
    state = {
        "rows": [
            {
                "id": pipeline_id,
                "cron_expression": "* * * * *",
                "next_run_at": now - timedelta(minutes=1),
            }
        ],
        "updates": [],
        "commits": 0,
    }
    engine = _Engine()

    monkeypatch.setattr(scheduler, "_now_app_tz", lambda: now)
    monkeypatch.setattr(scheduler, "create_async_engine", lambda *_a, **_k: engine)
    monkeypatch.setattr(
        scheduler,
        "async_sessionmaker",
        lambda *_a, **_k: lambda: _Session(state),
    )

    async def _busy(*_args, **_kwargs):
        raise SourceConnectionBusyException("source busy")

    monkeypatch.setattr(scheduler, "_trigger_one", _busy)

    summary = await scheduler._collect_due_and_fire()

    assert summary["due"] == 1
    assert summary["triggered"] == 0
    assert summary["deferred_source"] == 1
    assert summary["errors"] == 0
    assert len(state["updates"]) == 2
    defer_sql, defer_params = state["updates"][1]
    assert "next_run_at=:retry_at" in defer_sql
    assert defer_params["id"] == pipeline_id
    assert defer_params["retry_at"] == now + timedelta(minutes=5)
    assert engine.disposed is True


@pytest.mark.asyncio
async def test_transient_dagster_error_defers_cron_occurrence(monkeypatch):
    now = datetime(2026, 8, 10, 8, 0, tzinfo=timezone.utc)
    pipeline_id = uuid4()
    state = {
        "rows": [{
            "id": pipeline_id,
            "cron_expression": "* * * * *",
            "next_run_at": now - timedelta(minutes=1),
        }],
        "updates": [],
        "commits": 0,
    }
    engine = _Engine()
    monkeypatch.setattr(scheduler, "_now_app_tz", lambda: now)
    monkeypatch.setattr(scheduler, "create_async_engine", lambda *_a, **_k: engine)
    monkeypatch.setattr(
        scheduler, "async_sessionmaker", lambda *_a, **_k: lambda: _Session(state)
    )

    async def _unavailable(*_args, **_kwargs):
        raise DagsterClientError("Dagster connection refused")

    monkeypatch.setattr(scheduler, "_trigger_one", _unavailable)
    summary = await scheduler._collect_due_and_fire()

    assert summary["deferred_transient"] == 1
    assert summary["errors"] == 0
    assert "next_run_at=:retry_at" in state["updates"][-1][0]


@pytest.mark.asyncio
async def test_transient_event_error_releases_claim_with_cooldown(monkeypatch):
    now = datetime(2026, 8, 10, 8, 0, tzinfo=timezone.utc)
    pipeline_id, upstream_id, previous_id = uuid4(), uuid4(), uuid4()
    state = {
        "rows": [],
        "chain_rows": [{
            "pipeline_id": pipeline_id,
            "last_event_run_id": previous_id,
            "upstream_run_id": upstream_id,
        }],
        "updates": [],
        "commits": 0,
    }
    engine = _Engine()
    monkeypatch.setattr(scheduler, "_now_app_tz", lambda: now)
    monkeypatch.setattr(scheduler, "create_async_engine", lambda *_a, **_k: engine)
    monkeypatch.setattr(
        scheduler, "async_sessionmaker", lambda *_a, **_k: lambda: _Session(state)
    )

    async def _busy(*_args, **_kwargs):
        raise SourceConnectionBusyException("source busy")

    monkeypatch.setattr(scheduler, "_trigger_one", _busy)
    summary = await scheduler._collect_due_and_fire()

    assert summary["event_due"] == 1
    assert summary["deferred_transient"] == 1
    rollback_sql, rollback_params = state["updates"][-1]
    assert "SET last_event_run_id=:previous, next_run_at=:retry_at" in rollback_sql
    assert rollback_params["previous"] == previous_id
    assert rollback_params["upstream"] == upstream_id


@pytest.mark.asyncio
async def test_native_dispatch_persists_and_replays_request_after_lost_tick(db_session, admin_user, monkeypatch):
    from app.models.connection import Connection
    from app.models.pipeline import Pipeline
    from app.models.pipeline_run import PipelineRun
    from sqlalchemy import select
    now = datetime(2026, 8, 10, 8, 0, tzinfo=timezone.utc)
    conn = Connection(name='scheduled-source', slug='scheduled-source', db_type='postgresql', host='unreachable', port=5432, database_name='source', username='test', roles=['source'])
    db_session.add(conn)
    await db_session.flush()
    pipe = Pipeline(name='durable-schedule', source_connection_id=conn.id, source_table='A', sink_table='A', status='active', schedule_type='cron', cron_expression='* * * * *', next_run_at=now-timedelta(minutes=1), created_by=admin_user.id)
    db_session.add(pipe)
    await db_session.commit()
    monkeypatch.setattr(scheduler, '_now_app_tz', lambda: now)
    requests = []
    summary = await scheduler._collect_due_and_fire(native_requests=requests)
    assert summary['triggered'] == 1 and len(requests) == 1
    config = requests[0].run_config['ops']['dispatch_pipeline_trigger']['config']
    assert config['pipeline_id'] == str(pipe.id) and config['triggered_by'] == 'schedule'
    rows = (await db_session.scalars(select(PipelineRun).where(PipelineRun.pipeline_id == pipe.id))).all()
    assert len(rows) == 1 and config['pipeline_run_id'] == str(rows[0].id)
    # Simulate losing the returned RunRequest before Dagster accepts it.
    replay = []
    await scheduler._collect_due_and_fire(native_requests=replay)
    assert len(replay) == 1 and replay[0].run_key == requests[0].run_key
    rows[0].status = 'failed'
    await db_session.commit()
    terminal = []
    await scheduler._collect_due_and_fire(native_requests=terminal)
    assert terminal == []


def test_a_trigger_waits_out_the_load_that_holds_its_source():
    """Queueing behind a long load has to outlast it, or the day is lost.

    Runs on one source connection are serialised, and the enqueue that hits
    that guard happens in the dispatch job — after the scheduler has already
    advanced `next_run_at`. So when the dispatch gives up, nothing reschedules:
    the occurrence disappears with no failed run to show for it.

    That is what happened to BSS_QLSC_VIEWS_FULLLOAD_DAILY on 14/09. Its
    04:30 slot landed while a V_CEM retry held the same source; the dispatch
    waited eight minutes against a 35-minute load, gave up, and the pipeline
    simply did not run that day. The window has to be sized to how long a real
    load holds a source, not to a queue hiccup.
    """
    from orchestration.jobs import pipeline_trigger as trigger

    patience_minutes = (
        trigger._SOURCE_BUSY_MAX_RETRIES
        * trigger._SOURCE_BUSY_WAIT_SECONDS
    ) / 60

    # A full BSS read is 35-45 minutes; auto-retry can add another.
    assert patience_minutes >= 60
    # But not so long that a stuck source is silently absorbed all night.
    assert patience_minutes <= 180


@pytest.mark.asyncio
async def test_one_failing_pipeline_does_not_stop_the_others(db_session, admin_user, monkeypatch):
    """Every due pipeline used to share one transaction per tick: one whose
    envelope could not be written rolled back all of them, every tick."""
    from app.models.connection import Connection
    from app.models.pipeline import Pipeline
    from app.models.pipeline_run import PipelineRun
    from sqlalchemy import select

    now = datetime(2026, 8, 10, 8, 0, tzinfo=timezone.utc)
    due = now - timedelta(minutes=1)
    conn = Connection(name='iso-source', slug='iso-source', db_type='postgresql', host='unreachable', port=5432, database_name='source', username='test', roles=['source'])
    db_session.add(conn)
    await db_session.flush()
    broken = Pipeline(name='iso-broken', source_connection_id=conn.id, source_table='A', sink_table='A', status='active', schedule_type='cron', cron_expression='* * * * *', next_run_at=due, created_by=admin_user.id)
    healthy = Pipeline(name='iso-healthy', source_connection_id=conn.id, source_table='B', sink_table='B', status='active', schedule_type='cron', cron_expression='* * * * *', next_run_at=due, created_by=admin_user.id)
    db_session.add_all([broken, healthy])
    await db_session.commit()
    monkeypatch.setattr(scheduler, '_now_app_tz', lambda: now)
    real = scheduler._persist_scheduled_envelope

    async def envelope(session, pipeline_id, *args, **kwargs):
        if pipeline_id == broken.id:
            raise RuntimeError('constraint violation for this pipeline only')
        return await real(session, pipeline_id, *args, **kwargs)

    monkeypatch.setattr(scheduler, '_persist_scheduled_envelope', envelope)
    requests = []
    summary = await scheduler._collect_due_and_fire(native_requests=requests)
    assert summary['errors'] == 1
    assert [r.run_config['ops']['dispatch_pipeline_trigger']['config']['pipeline_id'] for r in requests] == [str(healthy.id)]
    await db_session.refresh(broken)
    await db_session.refresh(healthy)
    # The broken pipeline keeps its due time and is retried next tick; the
    # healthy one advanced and has its run envelope.
    assert broken.next_run_at == due
    assert healthy.next_run_at > now
    runs = (await db_session.scalars(select(PipelineRun).where(PipelineRun.pipeline_id == healthy.id))).all()
    assert len(runs) == 1


@pytest.mark.asyncio
async def test_an_occurrence_added_by_a_cron_edit_gets_its_run(db_session, admin_user, monkeypatch):
    """BSS_MONTHLY_FULLLOAD: `0 18 2,5,10` became `0 18 1,2,10` on 28/10/2026.
    The run key named the *next* time, so 01/11 18:00 (next: 02/11 18:00) had
    the key of 10/10 18:00 (next then: 02/11 18:00) and no run was created."""
    from uuid import NAMESPACE_URL, uuid5
    from zoneinfo import ZoneInfo

    from app.models.connection import Connection
    from app.models.pipeline import Pipeline
    from app.models.pipeline_run import PipelineRun
    from sqlalchemy import select

    vn = ZoneInfo('Asia/Ho_Chi_Minh')
    now = datetime(2026, 11, 1, 18, 0, 25, tzinfo=vn)
    conn = Connection(name='key-source', slug='key-source', db_type='postgresql', host='unreachable', port=5432, database_name='source', username='test', roles=['source'])
    db_session.add(conn)
    await db_session.flush()
    pipe = Pipeline(name='key-monthly', source_connection_id=conn.id, source_table='A', sink_table='A', status='active', schedule_type='cron', cron_expression='0 18 1,2,10 * *', next_run_at=datetime(2026, 11, 1, 18, 0, tzinfo=vn), created_by=admin_user.id)
    db_session.add(pipe)
    await db_session.flush()
    old_key = f'pipeline-cron-{pipe.id}-2026-11-02T11:00:00+00:00'
    db_session.add(PipelineRun(id=uuid5(NAMESPACE_URL, old_key), pipeline_id=pipe.id, run_number=33, status='success', triggered_by='schedule', run_metadata={'scheduler_run_key': old_key}))
    await db_session.commit()
    monkeypatch.setattr(scheduler, '_now_app_tz', lambda: now)

    requests = []
    await scheduler._collect_due_and_fire(native_requests=requests)

    runs = (await db_session.scalars(select(PipelineRun).where(PipelineRun.pipeline_id == pipe.id, PipelineRun.run_number != 33))).all()
    assert len(runs) == 1
    assert runs[0].run_metadata['scheduled_occurrence'] == '2026-11-01T11:00:00+00:00'
    assert runs[0].run_metadata['scheduler_run_key'] == f'pipeline-cron-at-{pipe.id}-2026-11-01T11:00:00+00:00'
    assert [r.run_config['ops']['dispatch_pipeline_trigger']['config']['pipeline_run_id'] for r in requests] == [str(runs[0].id)]


async def _false_coro() -> bool:
    return False


async def _quarter_hour_pipeline(db_session, admin_user, name, next_run_at):
    from app.models.connection import Connection
    from app.models.pipeline import Pipeline

    conn = Connection(name=f'{name}-src', slug=f'{name}-src', db_type='postgresql', host='unreachable', port=5432, database_name='source', username='test', roles=['source'])
    db_session.add(conn)
    await db_session.flush()
    pipe = Pipeline(name=name, source_connection_id=conn.id, source_table='A', sink_table='A', status='active', schedule_type='cron', cron_expression='*/15 * * * *', next_run_at=next_run_at, created_by=admin_user.id)
    db_session.add(pipe)
    await db_session.commit()
    return pipe


async def _runs_of(db_session, pipe):
    from app.models.pipeline_run import PipelineRun
    from sqlalchemy import select

    return (await db_session.scalars(
        select(PipelineRun).where(PipelineRun.pipeline_id == pipe.id)
        .order_by(PipelineRun.run_number)
        .execution_options(populate_existing=True)
    )).all()


@pytest.mark.asyncio
async def test_a_held_up_quarter_hour_schedule_keeps_one_run_waiting_not_one_per_tick(db_session, admin_user, monkeypatch):
    """11/12/2026 (sibling deployment): the sink stalled, runs on a 15-minute
    schedule were held up, and every tick added another run whose dispatch then waited
    in a Dagster slot — four of them took every slot. A run that has not
    started reading yet already brings what a later occurrence of the same day
    would, so the later occurrence joins it."""
    from zoneinfo import ZoneInfo

    vn = ZoneInfo('Asia/Ho_Chi_Minh')
    first = datetime(2026, 12, 11, 8, 30, 5, tzinfo=vn)
    pipe = await _quarter_hour_pipeline(db_session, admin_user, 'q15-coalesce', datetime(2026, 12, 11, 8, 30, tzinfo=vn))

    monkeypatch.setattr(scheduler, '_now_app_tz', lambda: first)
    requests = []
    await scheduler._collect_due_and_fire(native_requests=requests)
    runs = await _runs_of(db_session, pipe)
    assert len(runs) == 1 and runs[0].status == 'queued'

    # 08:45 and 09:00: the 08:30 run is still waiting for its turn.
    for minute in ((8, 45), (9, 0)):
        tick = datetime(2026, 12, 11, *minute, 5, tzinfo=vn)
        monkeypatch.setattr(scheduler, '_now_app_tz', lambda t=tick: t)
        requests = []
        summary = await scheduler._collect_due_and_fire(native_requests=requests)
        assert summary['coalesced'] == 1
        assert summary['triggered'] == 0
        await db_session.refresh(pipe)
        assert pipe.next_run_at > tick
        runs = await _runs_of(db_session, pipe)
        assert len(runs) == 1
        # The waiting run is still offered to Dagster (same run key: deduped).
        assert [r.run_config['ops']['dispatch_pipeline_trigger']['config']['pipeline_run_id'] for r in requests] == [str(runs[0].id)]

    # A run that has begun reading gets the next occurrence its own run: its
    # data predates that occurrence.
    runs[0].status = 'running'
    from datetime import datetime as _dt
    runs[0].data_started_at = _dt(2026, 12, 11, 9, 1, tzinfo=vn)
    await db_session.commit()
    tick = datetime(2026, 12, 11, 9, 15, 5, tzinfo=vn)
    monkeypatch.setattr(scheduler, '_now_app_tz', lambda: tick)
    summary = await scheduler._collect_due_and_fire(native_requests=[])
    assert summary['coalesced'] == 0
    runs = await _runs_of(db_session, pipe)
    assert len(runs) == 2 and runs[1].status == 'queued'
    assert runs[1].run_metadata['scheduled_occurrence'] == '2026-12-11T02:15:00+00:00'


@pytest.mark.asyncio
async def test_a_pending_run_not_yet_reading_also_takes_the_occurrence(db_session, admin_user, monkeypatch):
    """'pending' = prepared, its load job queued in Dagster; nothing read yet."""
    from zoneinfo import ZoneInfo

    vn = ZoneInfo('Asia/Ho_Chi_Minh')
    pipe = await _quarter_hour_pipeline(db_session, admin_user, 'q15-pending', datetime(2026, 12, 11, 10, 0, tzinfo=vn))
    monkeypatch.setattr(scheduler, '_now_app_tz', lambda: datetime(2026, 12, 11, 10, 0, 5, tzinfo=vn))
    await scheduler._collect_due_and_fire(native_requests=[])
    runs = await _runs_of(db_session, pipe)
    runs[0].status = 'pending'
    await db_session.commit()
    monkeypatch.setattr(scheduler, '_now_app_tz', lambda: datetime(2026, 12, 11, 10, 15, 5, tzinfo=vn))
    summary = await scheduler._collect_due_and_fire(native_requests=[])
    assert summary['coalesced'] == 1
    assert len(await _runs_of(db_session, pipe)) == 1


@pytest.mark.asyncio
async def test_an_occurrence_of_a_new_day_is_never_folded_into_yesterdays_run(db_session, admin_user, monkeypatch):
    """The run date is the occurrence's date: yesterday's run cuts yesterday's
    slice, so today's occurrence needs its own run."""
    from zoneinfo import ZoneInfo

    vn = ZoneInfo('Asia/Ho_Chi_Minh')
    pipe = await _quarter_hour_pipeline(db_session, admin_user, 'q15-midnight', datetime(2026, 12, 10, 23, 45, tzinfo=vn))
    monkeypatch.setattr(scheduler, '_now_app_tz', lambda: datetime(2026, 12, 10, 23, 45, 5, tzinfo=vn))
    await scheduler._collect_due_and_fire(native_requests=[])
    monkeypatch.setattr(scheduler, '_now_app_tz', lambda: datetime(2026, 12, 11, 0, 0, 5, tzinfo=vn))
    summary = await scheduler._collect_due_and_fire(native_requests=[])
    assert summary['coalesced'] == 0
    runs = await _runs_of(db_session, pipe)
    assert len(runs) == 2
    assert runs[1].run_metadata['scheduled_occurrence'] == '2026-12-10T17:00:00+00:00'


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['manual', 'auto_retry', 'table_subset', 'retry_flag'])
async def test_only_the_schedules_own_whole_pipeline_run_takes_an_occurrence(db_session, admin_user, monkeypatch, kind):
    """A person's run, a retry or a table subset serves something else; the
    occurrence keeps its own run."""
    from uuid import uuid4
    from zoneinfo import ZoneInfo

    from app.models.pipeline_run import PipelineRun

    vn = ZoneInfo('Asia/Ho_Chi_Minh')
    pipe = await _quarter_hour_pipeline(db_session, admin_user, f'q15-{kind}', datetime(2026, 12, 11, 11, 0, tzinfo=vn))
    meta = {
        'scheduler_run_key': f'k-{uuid4()}',
        'scheduled_occurrence': '2026-12-11T03:45:00+00:00',
        'trigger_request': {'triggered_by': 'schedule', 'reason': 'scheduled run'},
    }
    triggered_by, is_retry = 'schedule', False
    if kind in ('manual', 'auto_retry'):
        triggered_by = kind
    elif kind == 'table_subset':
        meta['trigger_request']['table_ordinals'] = [1]
    else:
        is_retry = True
    db_session.add(PipelineRun(pipeline_id=pipe.id, run_number=1, status='queued', triggered_by=triggered_by, is_retry=is_retry, run_metadata=meta))
    await db_session.commit()
    monkeypatch.setattr(scheduler, '_now_app_tz', lambda: datetime(2026, 12, 11, 11, 0, 5, tzinfo=vn))
    summary = await scheduler._collect_due_and_fire(native_requests=[])
    assert summary['coalesced'] == 0
    assert len(await _runs_of(db_session, pipe)) == 2


def test_loads_and_dispatches_have_their_own_dagster_slots():
    """11/12/2026: four dispatches waiting for their turn held all four shared
    slots and the loads they waited for could not start. A load must never
    wait behind a dispatch; the load ceiling stays four."""
    from pathlib import Path

    import yaml

    from orchestration.definitions import dataplatform_pipeline_job
    from orchestration.jobs.pipeline_trigger import pipeline_trigger_job

    assert dataplatform_pipeline_job.tags.get('dp/slot') == 'ingest'
    assert pipeline_trigger_job.tags.get('dp/slot') == 'dispatch'
    # What the sensor path reads (run_tags) and the GraphQL path reads (tags).
    assert dataplatform_pipeline_job.run_tags.get('dp/slot') == 'ingest'
    assert pipeline_trigger_job.run_tags.get('dp/slot') == 'dispatch'

    cfg = yaml.safe_load((Path(__file__).resolve().parents[1] / 'orchestration' / 'dagster.yaml').read_text())
    coord = cfg['run_coordinator']['config']
    limits = {(l['key'], l.get('value')): l['limit'] for l in coord['tag_concurrency_limits']}
    assert limits[('dp/slot', 'ingest')] == 4
    assert limits[('dp/slot', 'dispatch')] >= 1
    # Every pool can fill its own slots at once.
    assert coord['max_concurrent_runs'] >= sum(limits.values())
