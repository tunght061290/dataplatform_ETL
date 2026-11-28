"""The scheduler holds a cron pipeline until its readiness checks pass.

BI completion flags are late by hours on some days. Waiting inside the run
would keep the BI source (and a Dagster run slot) busy for those hours, so the
scheduler keeps the occurrence instead and fires once the flag is there.
"""
from datetime import datetime, timedelta, timezone

import pytest

from app.core.config import settings
from app.modules.pipeline import readiness_service
from orchestration.sensors import pipeline_scheduler as scheduler
from orchestration.sensors.readiness_schedule_gate import within_wait

SCHEDULED = datetime(2026, 8, 10, 3, 30, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def _five_minute_polls(monkeypatch):
    # The scenarios step the clock in five- and six-minute polls.
    monkeypatch.setattr(settings, "BATCH_READINESS_SCHEDULE_POLL_MINUTES", 5)


def test_the_wait_is_measured_from_the_latest_cron_time():
    assert within_wait("30 3 * * *", SCHEDULED, 540)
    assert within_wait("30 3 * * *", SCHEDULED + timedelta(minutes=1), 540)
    assert within_wait("30 3 * * *", SCHEDULED + timedelta(minutes=539), 540)
    assert not within_wait("30 3 * * *", SCHEDULED + timedelta(minutes=541), 540)
    # Just before the next day's slot, the previous one is long over.
    assert not within_wait("30 3 * * *", SCHEDULED + timedelta(hours=23, minutes=59), 540)


async def _seed(db_session, admin_user):
    from app.models.connection import Connection
    from app.models.pipeline import Pipeline, PipelineReadinessCheck

    conn = Connection(name="flag-source", slug="flag-source", db_type="oracle", host="unreachable",
                      port=1521, database_name="BI", username="test", roles=["source"])
    db_session.add(conn)
    await db_session.flush()
    flagged = Pipeline(name="flagged", source_connection_id=conn.id, source_table="A", sink_table="A",
                       status="active", schedule_type="cron", cron_expression="30 3 * * *",
                       next_run_at=SCHEDULED, created_by=admin_user.id)
    plain = Pipeline(name="plain", source_connection_id=conn.id, source_table="B", sink_table="B",
                     status="active", schedule_type="cron", cron_expression="30 3 * * *",
                     next_run_at=SCHEDULED, created_by=admin_user.id)
    db_session.add_all([flagged, plain])
    await db_session.flush()
    db_session.add(PipelineReadinessCheck(
        pipeline_id=flagged.id, name="flag", connection_id=conn.id,
        check_sql="select 1 from ocdm_stage.stg_etl_log where x = 1", timeout_seconds=600,
    ))
    await db_session.commit()
    return flagged, plain


def _fired(requests):
    return {r.run_config["ops"]["dispatch_pipeline_trigger"]["config"]["pipeline_id"] for r in requests}


def _probe(monkeypatch, rows):
    calls = []

    async def probe(conn, sql):
        calls.append(sql)
        return rows, None

    monkeypatch.setattr(readiness_service, "_probe_check", probe)
    return calls


@pytest.mark.asyncio
async def test_a_missing_flag_holds_only_its_pipeline(db_session, admin_user, monkeypatch):
    from sqlalchemy import select

    from app.models.pipeline_run import PipelineRun

    flagged, plain = await _seed(db_session, admin_user)
    now = SCHEDULED + timedelta(minutes=1)
    monkeypatch.setattr(scheduler, "_now_app_tz", lambda: now)
    _probe(monkeypatch, 0)

    requests = []
    summary = await scheduler._collect_due_and_fire(native_requests=requests)

    assert summary["held_readiness"] == 1
    assert _fired(requests) == {str(plain.id)}
    await db_session.refresh(flagged)
    assert flagged.next_run_at == now + timedelta(minutes=5)
    runs = (await db_session.scalars(select(PipelineRun).where(PipelineRun.pipeline_id == flagged.id))).all()
    assert runs == []  # nothing queued, so the source stays free


@pytest.mark.asyncio
async def test_the_pipeline_fires_once_the_flag_is_there(db_session, admin_user, monkeypatch):
    flagged, _plain = await _seed(db_session, admin_user)
    now = SCHEDULED + timedelta(hours=4)
    monkeypatch.setattr(scheduler, "_now_app_tz", lambda: now)
    _probe(monkeypatch, 1)

    requests = []
    summary = await scheduler._collect_due_and_fire(native_requests=requests)

    assert summary["held_readiness"] == 0
    assert str(flagged.id) in _fired(requests)


@pytest.mark.asyncio
async def test_after_the_wait_the_pipeline_fires_without_probing(db_session, admin_user, monkeypatch):
    flagged, _plain = await _seed(db_session, admin_user)
    now = SCHEDULED + timedelta(minutes=541)
    monkeypatch.setattr(scheduler, "_now_app_tz", lambda: now)
    calls = _probe(monkeypatch, 0)

    requests = []
    await scheduler._collect_due_and_fire(native_requests=requests)

    # The in-run readiness check then fails the run where operators see it.
    assert calls == []
    assert str(flagged.id) in _fired(requests)


@pytest.mark.asyncio
async def test_the_scheduler_asks_for_the_slice_the_run_will_load(db_session, admin_user, monkeypatch):
    from sqlalchemy import select

    from app.models.pipeline import PipelineReadinessCheck
    from app.models.pipeline_table import PipelineTable

    flagged, _plain = await _seed(db_session, admin_user)
    table = PipelineTable(pipeline_id=flagged.id, source_schema="OCDM_SYS", source_table="T", sink_table="T",
                          sync_mode="incremental", watermark_column="DAY_KEY",
                          watermark_initial="{{ to_yyyymmdd(run_date_offset(days=-2)) }}")
    db_session.add(table)
    await db_session.flush()
    check = (await db_session.execute(
        select(PipelineReadinessCheck).where(PipelineReadinessCheck.pipeline_id == flagged.id)
    )).scalar_one()
    check.pipeline_table_id = table.id
    check.check_sql = "select 1 from ocdm_stage.stg_etl_log where data_process_day = {{ slice_to }}"
    await db_session.commit()
    now = SCHEDULED + timedelta(minutes=1)
    monkeypatch.setattr(scheduler, "_now_app_tz", lambda: now)
    calls = _probe(monkeypatch, 0)

    await scheduler._collect_due_and_fire(native_requests=[])

    assert calls == ["select 1 from ocdm_stage.stg_etl_log where data_process_day = 20260808"]


async def _seed_table_checks(db_session, admin_user):
    from sqlalchemy import select
    from app.models.pipeline import PipelineReadinessCheck
    from app.models.pipeline_table import PipelineTable

    pipe, _plain = await _seed(db_session, admin_user)
    original = await db_session.scalar(select(PipelineReadinessCheck).where(
        PipelineReadinessCheck.pipeline_id == pipe.id,
    ))
    await db_session.delete(original)
    tables = []
    for ordinal in range(4):
        table = PipelineTable(
            pipeline_id=pipe.id, ordinal=ordinal, source_schema='OCDM_SYS',
            source_table=f'T{ordinal}', sink_table=f'T{ordinal}',
            sync_mode='incremental', watermark_column='DAY_KEY',
            watermark_initial='{{ to_yyyymmdd(run_date_offset(days=-1)) }}',
        )
        db_session.add(table)
        await db_session.flush()
        db_session.add(PipelineReadinessCheck(
            pipeline_id=pipe.id, pipeline_table_id=table.id,
            connection_id=pipe.source_connection_id, name=f'flag{ordinal}',
            check_sql=f'select 1 from flags where name = {ordinal} and day_key = {{{{ slice_to }}}}',
        ))
        tables.append(table)
    await db_session.commit()
    return pipe, tables


async def _table_runs(db_session, pipe):
    from sqlalchemy import select
    from app.models.pipeline_run import PipelineRun
    return (await db_session.scalars(select(PipelineRun).where(
        PipelineRun.pipeline_id == pipe.id,
    ).order_by(PipelineRun.run_number).execution_options(populate_existing=True))).all()


@pytest.mark.asyncio
async def test_ready_tables_run_once_and_late_table_runs_when_its_own_flag_arrives(
    db_session, admin_user, monkeypatch,
):
    from app.modules.pipeline.readiness_service import ReadinessService

    pipe, tables = await _seed_table_checks(db_session, admin_user)
    pipe_id = pipe.id
    now = SCHEDULED + timedelta(minutes=1)
    monkeypatch.setattr(scheduler, '_now_app_tz', lambda: now)
    late_ready = False

    async def probe(conn, sql):
        return (int(late_ready) if 'name = 3 ' in sql else 1), None

    monkeypatch.setattr(readiness_service, '_probe_check', probe)
    await scheduler._collect_due_and_fire(native_requests=[])
    runs = await _table_runs(db_session, pipe)
    assert len(runs) == 1
    first_id = runs[0].id
    assert runs[0].run_metadata['trigger_request']['table_ordinals'] == [0, 1, 2]
    assert set(runs[0].run_metadata['scheduled_readiness']['table_ids']) == {str(t.id) for t in tables[:3]}
    # The existing ingestion readiness op must also omit the late sibling.
    checks, _ = await ReadinessService(db_session).snapshot_for_poll(pipe_id, table_ordinals=[0, 1, 2])
    assert {c.name for c in checks} == {'flag0', 'flag1', 'flag2'}
    await db_session.commit()

    now += timedelta(minutes=6)
    await scheduler._collect_due_and_fire(native_requests=[])
    assert [r.id for r in await _table_runs(db_session, pipe)] == [first_id]

    # Simulate completion, then another poll with a new scheduler engine.
    runs = await _table_runs(db_session, pipe)
    runs[0].status = 'success'
    await db_session.commit()
    now += timedelta(minutes=6)
    await scheduler._collect_due_and_fire(native_requests=[])
    assert len(await _table_runs(db_session, pipe)) == 1

    late_ready = True
    now += timedelta(minutes=6)
    requests = []
    await scheduler._collect_due_and_fire(native_requests=requests)
    runs = await _table_runs(db_session, pipe)
    assert len(runs) == 2
    assert runs[1].run_metadata['trigger_request']['table_ordinals'] == [3]
    assert runs[1].run_metadata['scheduled_readiness']['occurrence'] == runs[0].run_metadata['scheduled_readiness']['occurrence']
    await db_session.refresh(pipe)
    assert pipe.next_run_at == SCHEDULED + timedelta(days=1)


@pytest.mark.asyncio
async def test_expired_wait_dispatches_only_remaining_tables(db_session, admin_user, monkeypatch):
    pipe, _tables = await _seed_table_checks(db_session, admin_user)
    now = SCHEDULED + timedelta(minutes=1)
    monkeypatch.setattr(scheduler, '_now_app_tz', lambda: now)

    async def probe(conn, sql):
        return (0 if 'name = 3 ' in sql else 1), None

    monkeypatch.setattr(readiness_service, '_probe_check', probe)
    await scheduler._collect_due_and_fire(native_requests=[])
    runs = await _table_runs(db_session, pipe)
    runs[0].status = 'success'
    await db_session.commit()
    now = SCHEDULED + timedelta(minutes=541)
    await scheduler._collect_due_and_fire(native_requests=[])
    runs = await _table_runs(db_session, pipe)
    assert [r.run_metadata['trigger_request']['table_ordinals'] for r in runs] == [[0, 1, 2], [3]]


@pytest.mark.asyncio
async def test_pipeline_wide_check_still_holds_all_tables(db_session, admin_user, monkeypatch):
    from app.models.pipeline import PipelineReadinessCheck
    pipe, _tables = await _seed_table_checks(db_session, admin_user)
    db_session.add(PipelineReadinessCheck(
        pipeline_id=pipe.id, connection_id=pipe.source_connection_id,
        name='global', check_sql='select 1 from global_flag',
    ))
    await db_session.commit()
    monkeypatch.setattr(scheduler, '_now_app_tz', lambda: SCHEDULED + timedelta(minutes=1))

    async def probe(conn, sql):
        return (0 if 'global_flag' in sql else 1), None

    monkeypatch.setattr(readiness_service, '_probe_check', probe)
    await scheduler._collect_due_and_fire(native_requests=[])
    assert await _table_runs(db_session, pipe) == []


@pytest.mark.asyncio
async def test_table_without_a_check_is_not_blocked_by_a_sibling(db_session, admin_user, monkeypatch):
    from sqlalchemy import delete
    from app.models.pipeline import PipelineReadinessCheck
    pipe, tables = await _seed_table_checks(db_session, admin_user)
    await db_session.execute(delete(PipelineReadinessCheck).where(
        PipelineReadinessCheck.pipeline_table_id == tables[0].id,
    ))
    await db_session.commit()
    monkeypatch.setattr(scheduler, '_now_app_tz', lambda: SCHEDULED + timedelta(minutes=1))
    _probe(monkeypatch, 0)
    await scheduler._collect_due_and_fire(native_requests=[])
    runs = await _table_runs(db_session, pipe)
    assert len(runs) == 1
    assert runs[0].run_metadata['trigger_request']['table_ordinals'] == [0]


@pytest.mark.asyncio
async def test_subset_persistence_failure_never_falls_back_to_whole_pipeline(
    db_session, admin_user, monkeypatch,
):
    pipe, _tables = await _seed_table_checks(db_session, admin_user)
    monkeypatch.setattr(scheduler, '_now_app_tz', lambda: SCHEDULED + timedelta(minutes=1))

    async def probe(conn, sql):
        return (0 if 'name = 3 ' in sql else 1), None

    monkeypatch.setattr(readiness_service, '_probe_check', probe)
    persist = scheduler._persist_scheduled_envelope

    async def fail_subset(*args, **kwargs):
        if kwargs.get('table_ordinals') is not None:
            raise RuntimeError('cannot persist subset')
        return await persist(*args, **kwargs)

    monkeypatch.setattr(scheduler, '_persist_scheduled_envelope', fail_subset)
    await scheduler._collect_due_and_fire(native_requests=[])
    assert await _table_runs(db_session, pipe) == []
    await db_session.refresh(pipe)
    assert pipe.next_run_at == SCHEDULED + timedelta(minutes=6)


@pytest.mark.asyncio
async def test_newly_ready_sibling_waits_for_inflight_subset_without_reloading_it(
    db_session, admin_user, monkeypatch,
):
    pipe, _tables = await _seed_table_checks(db_session, admin_user)
    now = SCHEDULED + timedelta(minutes=1)
    monkeypatch.setattr(scheduler, '_now_app_tz', lambda: now)

    async def probe(conn, sql):
        return (0 if 'name = 3 ' in sql else 1), None

    monkeypatch.setattr(readiness_service, '_probe_check', probe)
    await scheduler._collect_due_and_fire(native_requests=[])
    _probe(monkeypatch, 1)
    now += timedelta(minutes=6)
    await scheduler._collect_due_and_fire(native_requests=[])
    runs = await _table_runs(db_session, pipe)
    assert len(runs) == 1  # the first subset is still queued
    runs[0].status = 'success'
    await db_session.commit()
    now += timedelta(minutes=6)
    await scheduler._collect_due_and_fire(native_requests=[])
    runs = await _table_runs(db_session, pipe)
    assert [r.run_metadata['trigger_request']['table_ordinals'] for r in runs] == [[0, 1, 2], [3]]


@pytest.mark.asyncio
async def test_deferred_checks_keep_original_slice_across_midnight(db_session, admin_user, monkeypatch):
    from zoneinfo import ZoneInfo
    from app.core.config import settings

    pipe, _tables = await _seed_table_checks(db_session, admin_user)
    tz = ZoneInfo(settings.APP_TIMEZONE)
    pipe.cron_expression = '30 23 * * *'
    pipe.next_run_at = datetime(2026, 8, 9, 23, 30, tzinfo=tz)
    await db_session.commit()
    monkeypatch.setattr(scheduler, '_now_app_tz', lambda: datetime(2026, 8, 10, 0, 1, tzinfo=tz))
    calls = _probe(monkeypatch, 0)
    await scheduler._collect_due_and_fire(native_requests=[])
    assert len(calls) == 4
    assert all('day_key = 20260808' in sql for sql in calls)


@pytest.mark.asyncio
async def test_a_run_the_flag_releases_after_midnight_keeps_its_occurrence(
    db_session, admin_user, monkeypatch,
):
    # 26/10/2026: the 17:30 ACCS run was held until its flag came at 23:54 and
    # ran with 27/10 as its date, so it waited for a flag a day too new.
    from zoneinfo import ZoneInfo
    from sqlalchemy import select
    from app.core.config import settings
    from app.models.pipeline_run import PipelineRun

    flagged, _plain = await _seed(db_session, admin_user)
    tz = ZoneInfo(settings.APP_TIMEZONE)
    flagged.cron_expression = '30 17 * * *'
    flagged.next_run_at = datetime(2026, 10, 26, 23, 59, tzinfo=tz)
    await db_session.commit()
    monkeypatch.setattr(scheduler, '_now_app_tz', lambda: datetime(2026, 10, 27, 0, 0, 30, tzinfo=tz))
    _probe(monkeypatch, 1)

    await scheduler._collect_due_and_fire(native_requests=[])

    run = (await db_session.scalars(
        select(PipelineRun).where(PipelineRun.pipeline_id == flagged.id)
    )).one()
    assert datetime.fromisoformat(run.run_metadata['scheduled_occurrence']) == datetime(
        2026, 10, 26, 17, 30, tzinfo=tz
    )


@pytest.mark.asyncio
async def test_table_readiness_is_independent_across_multiple_batch_pipelines(
    db_session, admin_user, monkeypatch,
):
    from app.models.pipeline import Pipeline, PipelineReadinessCheck
    from app.models.pipeline_table import PipelineTable

    first, tables = await _seed_table_checks(db_session, admin_user)
    second = Pipeline(
        name='another-batch', source_connection_id=first.source_connection_id,
        status='active', schedule_type='cron', cron_expression='30 3 * * *',
        next_run_at=SCHEDULED, created_by=admin_user.id,
    )
    db_session.add(second)
    await db_session.flush()
    second_table = PipelineTable(
        pipeline_id=second.id, ordinal=0, source_schema='OTHER', source_table='ANOTHER_TABLE',
        sink_table='ANOTHER_TABLE', sync_mode='full_load',
    )
    db_session.add(second_table)
    await db_session.flush()
    db_session.add(PipelineReadinessCheck(
        pipeline_id=second.id, pipeline_table_id=second_table.id,
        connection_id=second.source_connection_id, name='another-flag',
        check_sql='select 1 from another_flag',
    ))
    await db_session.commit()
    monkeypatch.setattr(scheduler, '_now_app_tz', lambda: SCHEDULED + timedelta(minutes=1))

    async def probe(conn, sql):
        return (1 if 'name = 0 ' in sql else 0), None

    monkeypatch.setattr(readiness_service, '_probe_check', probe)
    requests = []
    await scheduler._collect_due_and_fire(native_requests=requests)
    assert str(first.id) in _fired(requests)
    assert str(second.id) not in _fired(requests)
    first_runs = await _table_runs(db_session, first)
    assert first_runs[0].run_metadata['scheduled_readiness']['table_ids'] == [str(tables[0].id)]
    assert await _table_runs(db_session, second) == []


# ─── A slice the schedule loads on several evenings (06/11/2026) ─────────
# BI_MONTHLY_INCREMENTAL runs 19:00 on the 9th-15th and each evening loads last
# month. A flag missing on the 10th is asked once and left to the 11th; only the
# 15th waits, and if that wait ends with no flag the slice is reported missed
# instead of firing a run that can only time out.

MONTHLY = "0 19 9-15 * *"
LAST_MONTH = "{{ to_yyyymm(run_date_offset(months=-1)) }}"


def _evening(day: int, minutes: int = 1) -> datetime:
    return datetime(2026, 11, day, 19, 0, tzinfo=timezone.utc) + timedelta(minutes=minutes)


async def _seed_monthly(db_session, admin_user, *, day: int):
    from app.models.connection import Connection
    from app.models.pipeline import Pipeline, PipelineReadinessCheck
    from app.models.pipeline_table import PipelineTable

    conn = Connection(name="bi-flags", slug="bi-flags", db_type="oracle", host="unreachable",
                      port=1521, database_name="BI", username="test", roles=["source"])
    db_session.add(conn)
    await db_session.flush()
    pipe = Pipeline(name="BI_MONTHLY", source_connection_id=conn.id, source_table="A", sink_table="A",
                    status="active", schedule_type="cron", cron_expression=MONTHLY,
                    next_run_at=_evening(day, 0), created_by=admin_user.id)
    db_session.add(pipe)
    await db_session.flush()
    flagged = PipelineTable(pipeline_id=pipe.id, ordinal=0, source_schema="OCDM_STAGE",
                            source_table="KO_GOI", sink_table="BI_KO_GOI", sync_mode="incremental",
                            watermark_column="MO_KEY", watermark_initial=LAST_MONTH)
    plain = PipelineTable(pipeline_id=pipe.id, ordinal=1, source_schema="OCDM_STAGE",
                          source_table="SUMMARY", sink_table="BI_SUMMARY", sync_mode="full_load")
    db_session.add_all([flagged, plain])
    await db_session.flush()
    db_session.add(PipelineReadinessCheck(
        pipeline_id=pipe.id, pipeline_table_id=flagged.id, connection_id=conn.id, name="Cờ BI #50",
        check_sql="select 1 from stg_etl_log where name = 'KOGOI' and kỳ = {{ slice_to }}",
    ))
    await db_session.commit()
    return pipe, flagged, plain


def _told(monkeypatch):
    from app.modules.notifications import emit

    events = []

    async def capture(session, event):
        events.append(event)

    monkeypatch.setattr(emit, "emit_event", capture)
    return events


def test_a_monthly_slice_is_shared_by_the_evenings_of_its_window():
    from types import SimpleNamespace

    from app.modules.pipeline.readiness_template import shared_period

    table = SimpleNamespace(sync_mode="incremental", watermark_initial=LAST_MONTH)
    assert shared_period(table, MONTHLY, _evening(9, 0)) == (False, True)
    assert shared_period(table, MONTHLY, _evening(10, 0)) == (True, True)
    assert shared_period(table, MONTHLY, _evening(15, 0)) == (True, False)
    # A daily T-1 load moves on every evening; a full load has no slice.
    daily = SimpleNamespace(sync_mode="incremental",
                            watermark_initial="{{ to_yyyymmdd(run_date_offset(days=-1)) }}")
    assert shared_period(daily, "30 3 * * *", SCHEDULED) == (False, False)
    assert shared_period(SimpleNamespace(sync_mode="full_load", watermark_initial=None),
                         MONTHLY, _evening(10, 0)) == (False, False)
    assert shared_period(table, "not a cron", _evening(10, 0)) == (False, False)


@pytest.mark.asyncio
async def test_a_slice_a_later_evening_loads_again_is_left_to_it(db_session, admin_user, monkeypatch):
    pipe, flagged, plain = await _seed_monthly(db_session, admin_user, day=10)
    now = _evening(10)
    monkeypatch.setattr(scheduler, "_now_app_tz", lambda: now)
    calls = _probe(monkeypatch, 0)
    told = _told(monkeypatch)

    summary = await scheduler._collect_due_and_fire(native_requests=[])

    # Asked once, for the slice the run would load; nothing holds the evening.
    assert calls == ["select 1 from stg_etl_log where name = 'KOGOI' and kỳ = 202610"]
    assert summary["held_readiness"] == 0
    runs = await _table_runs(db_session, pipe)
    assert [r.run_metadata["trigger_request"]["table_ordinals"] for r in runs] == [[1]]
    await db_session.refresh(pipe)
    assert pipe.next_run_at == _evening(11, 0)
    assert told == []


@pytest.mark.asyncio
async def test_a_deferred_table_alone_queues_nothing(db_session, admin_user, monkeypatch):
    pipe, _flagged, plain = await _seed_monthly(db_session, admin_user, day=10)
    await db_session.delete(plain)
    await db_session.commit()
    now = _evening(10)
    monkeypatch.setattr(scheduler, "_now_app_tz", lambda: now)
    _probe(monkeypatch, 0)

    requests = []
    await scheduler._collect_due_and_fire(native_requests=requests)

    assert requests == []
    assert await _table_runs(db_session, pipe) == []
    await db_session.refresh(pipe)
    assert pipe.next_run_at == _evening(11, 0)


@pytest.mark.asyncio
async def test_the_last_evening_of_the_slice_still_waits_for_its_flag(db_session, admin_user, monkeypatch):
    pipe, _flagged, _plain = await _seed_monthly(db_session, admin_user, day=15)
    now = _evening(15)
    monkeypatch.setattr(scheduler, "_now_app_tz", lambda: now)
    _probe(monkeypatch, 0)

    summary = await scheduler._collect_due_and_fire(native_requests=[])

    assert summary["held_readiness"] == 1
    runs = await _table_runs(db_session, pipe)
    assert [r.run_metadata["trigger_request"]["table_ordinals"] for r in runs] == [[1]]
    await db_session.refresh(pipe)
    assert pipe.next_run_at == now + timedelta(minutes=5)


@pytest.mark.asyncio
async def test_a_missed_slice_is_told_once_and_fires_no_run(db_session, admin_user, monkeypatch):
    pipe, flagged, _plain = await _seed_monthly(db_session, admin_user, day=15)
    now = _evening(15)
    monkeypatch.setattr(scheduler, "_now_app_tz", lambda: now)
    _probe(monkeypatch, 0)
    told = _told(monkeypatch)
    await scheduler._collect_due_and_fire(native_requests=[])
    runs = await _table_runs(db_session, pipe)
    runs[0].status = "success"
    await db_session.commit()

    now = _evening(15, 541)
    await scheduler._collect_due_and_fire(native_requests=[])

    runs = await _table_runs(db_session, pipe)
    assert [r.run_metadata["trigger_request"]["table_ordinals"] for r in runs] == [[1]]
    await db_session.refresh(pipe)
    assert pipe.next_run_at == datetime(2026, 12, 9, 19, 0, tzinfo=timezone.utc)
    assert len(told) == 1
    event = told[0]
    assert event.title.startswith("HẾT LỊCH CHỜ NGUỒN · 1 bảng")
    assert "BI_MONTHLY: BI_KO_GOI — kỳ 202610 (chờ: Cờ BI #50)" in event.body
    assert "Nạp bù (=)" in event.body
    assert event.event_metadata["tables"] == [str(flagged.id)]

    # The occurrence is closed: a later tick neither asks nor tells again.
    now = _evening(15, 560)
    calls = _probe(monkeypatch, 0)
    await scheduler._collect_due_and_fire(native_requests=[])
    assert calls == [] and len(told) == 1


@pytest.mark.asyncio
async def test_a_flag_there_when_the_last_wait_ends_still_loads(db_session, admin_user, monkeypatch):
    pipe, _flagged, plain = await _seed_monthly(db_session, admin_user, day=15)
    await db_session.delete(plain)
    await db_session.commit()
    now = _evening(15, 541)
    monkeypatch.setattr(scheduler, "_now_app_tz", lambda: now)
    calls = _probe(monkeypatch, 1)
    told = _told(monkeypatch)

    requests = []
    await scheduler._collect_due_and_fire(native_requests=requests)

    assert calls  # asked once more at the end of the wait
    assert str(pipe.id) in _fired(requests)
    assert told == []
