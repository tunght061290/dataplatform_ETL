"""Period ledger (OpenSpec 013): a period the schedule could not load waits for its source.

ACCS 31/10/2026: the source finished days late; the scheduled run and the
reconciler's reruns timed out on the start condition, and the next day's
success hid the missed period for good.
"""
import uuid
from datetime import datetime, timedelta, timezone

import pytest
import pytest_asyncio
from sqlalchemy import select, text

from app.core.config import settings
from app.modules.period_audit import ledger
from app.modules.period_audit import service as svc
from app.modules.pipeline import readiness_service
from orchestration.sensors import batch_freshness_reconciler as rec
from orchestration.sensors import pipeline_scheduler as scheduler

SCHEDULED = datetime(2026, 8, 10, 3, 30, tzinfo=timezone.utc)
FLAG = ("SELECT 1 FROM DUAL WHERE EXISTS (SELECT 1 FROM OCDM_STAGE.STG_ETL_LOG WHERE DATA_PROCESS_DAY = "
        "{{ slice_to }} AND ETL_PROCESSOR_NAME = 'DWB_X_SP' AND ETL_ENDTIME IS NOT NULL)")

_DDL = """
CREATE TABLE IF NOT EXISTS batch_period_audits (
    id uuid PRIMARY KEY DEFAULT uuid_generate_v4(),
    pipeline_table_id uuid NOT NULL, period varchar(32) NOT NULL,
    loaded_at timestamptz, loaded_run_id uuid, source_version timestamptz,
    source_running boolean NOT NULL DEFAULT false, source_checked_at timestamptz,
    state varchar(16) NOT NULL DEFAULT 'pending', validations integer NOT NULL DEFAULT 0,
    validated_at timestamptz, rows_source bigint, rows_target bigint, sample jsonb, diff jsonb,
    error text, errors integer NOT NULL DEFAULT 0, unresolved boolean NOT NULL DEFAULT false,
    repair_reason varchar(24), repair_requested_at timestamptz, repair_run_id uuid,
    repair_count integer NOT NULL DEFAULT 0,
    expected_since timestamptz, expected_until timestamptz, expected_run_id uuid,
    created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT uq_batch_period_audits_table_period UNIQUE (pipeline_table_id, period)
)"""


@pytest_asyncio.fixture
async def audits(db_session, monkeypatch):
    monkeypatch.setattr(settings, "PERIOD_AUDIT_MODE", "repair")
    monkeypatch.setattr(settings, "PERIOD_AUDIT_SOURCES", "ledger-src")
    await db_session.execute(text(_DDL))
    await db_session.commit()
    yield
    await db_session.execute(text("DROP TABLE batch_period_audits"))
    await db_session.commit()


async def _seed(db_session, admin_user):
    """One pipeline: T0 waits on the source's ETL log (a ledger table), T1 on another flag."""
    from app.models.connection import Connection
    from app.models.pipeline import Pipeline, PipelineReadinessCheck
    from app.models.pipeline_table import PipelineTable

    conn = Connection(name="ledger-src", slug="ledger-src", db_type="oracle", host="unreachable",
                      port=1521, database_name="BI", username="test", roles=["source"])
    db_session.add(conn)
    await db_session.flush()
    pipe = Pipeline(name="ledger-pipe", source_connection_id=conn.id, source_table="T0", sink_table="T0",
                    status="active", schedule_type="cron", cron_expression="30 3 * * *",
                    next_run_at=SCHEDULED, sync_mode="incremental", created_by=admin_user.id)
    db_session.add(pipe)
    await db_session.flush()
    tables = []
    for ordinal, sql in enumerate([FLAG, "select 1 from flags where day_key = {{ slice_to }}"]):
        table = PipelineTable(
            pipeline_id=pipe.id, ordinal=ordinal, source_schema="OCDM_SYS", source_table=f"T{ordinal}",
            sink_table=f"T{ordinal}", field_mappings=[], sync_mode="incremental", watermark_column="DAY_KEY",
            watermark_value_kind="yyyymmdd", watermark_initial="{{ to_yyyymmdd(run_date_offset(days=-1)) }}",
        )
        db_session.add(table)
        await db_session.flush()
        db_session.add(PipelineReadinessCheck(
            pipeline_id=pipe.id, pipeline_table_id=table.id, connection_id=conn.id,
            name=f"flag{ordinal}", check_sql=sql,
        ))
        tables.append(table)
    await db_session.commit()
    return pipe, tables


async def _ledger(session, table_id):
    rows = (await session.execute(text(
        "SELECT period, state, expected_since, expected_until, expected_run_id, errors, error "
        "FROM batch_period_audits WHERE pipeline_table_id = :t ORDER BY period"
    ), {"t": table_id})).mappings().all()
    return {r["period"]: dict(r) for r in rows}


def _not_ready(monkeypatch):
    async def probe(conn, sql):
        return 0, None

    monkeypatch.setattr(readiness_service, "_probe_check", probe)


@pytest.mark.asyncio
async def test_when_the_wait_ends_a_ledger_table_is_owed_not_fired(db_session, admin_user, audits, monkeypatch):
    from app.models.pipeline_run import PipelineRun

    pipe, (t0, t1) = await _seed(db_session, admin_user)
    now = SCHEDULED + timedelta(minutes=541)
    monkeypatch.setattr(scheduler, "_now_app_tz", lambda: now)
    _not_ready(monkeypatch)

    await scheduler._collect_due_and_fire(native_requests=[])

    runs = (await db_session.scalars(select(PipelineRun).where(PipelineRun.pipeline_id == pipe.id)
                                     .execution_options(populate_existing=True))).all()
    # T1 is not a ledger table: it fires as before and its in-run check reports.
    assert [r.run_metadata["scheduled_readiness"]["table_ids"] for r in runs] == [[str(t1.id)]]
    owed = await _ledger(db_session, t0.id)
    assert list(owed) == ["20260809"]
    assert owed["20260809"]["state"] == "expected"
    assert owed["20260809"]["expected_since"] == SCHEDULED
    assert owed["20260809"]["expected_until"] == SCHEDULED + timedelta(days=ledger.LEDGER_DAYS)
    await db_session.refresh(pipe)
    assert pipe.next_run_at == SCHEDULED + timedelta(days=1)  # the occurrence is done


@pytest.mark.asyncio
async def test_without_repair_mode_the_wait_ends_as_before(db_session, admin_user, audits, monkeypatch):
    from app.models.pipeline_run import PipelineRun

    monkeypatch.setattr(settings, "PERIOD_AUDIT_MODE", "report")
    pipe, (t0, _t1) = await _seed(db_session, admin_user)
    monkeypatch.setattr(scheduler, "_now_app_tz", lambda: SCHEDULED + timedelta(minutes=541))
    _not_ready(monkeypatch)

    requests = []
    await scheduler._collect_due_and_fire(native_requests=requests)

    assert await _ledger(db_session, t0.id) == {}
    runs = (await db_session.scalars(select(PipelineRun).where(PipelineRun.pipeline_id == pipe.id))).all()
    assert len(requests) + len(runs) >= 1


@pytest.mark.asyncio
async def test_only_never_loaded_periods_are_owed(db_session, admin_user, audits):
    _pipe, (t0, _t1) = await _seed(db_session, admin_user)
    await db_session.execute(text(
        "INSERT INTO batch_period_audits (pipeline_table_id, period, loaded_at, state) "
        "VALUES (:t, '20260808', now(), 'match')"), {"t": t0.id})
    await db_session.commit()

    first = await ledger.record_expected(db_session, t0.id, ["20260808", "20260809"], SCHEDULED)
    later = await ledger.record_expected(db_session, t0.id, ["20260809"], SCHEDULED + timedelta(days=1))
    await db_session.commit()

    assert first == ["20260809"]
    assert later == []  # still owed by the first occurrence
    rows = await _ledger(db_session, t0.id)
    assert rows["20260808"]["state"] == "match"
    assert rows["20260809"]["expected_since"] == SCHEDULED


async def _audited(session):
    return [t for t in await svc.audited_tables(session) if not t.full and t.steps is not None]


@pytest.mark.asyncio
async def test_the_tick_loads_the_occurrence_once_the_source_is_ready(db_session, admin_user, audits, monkeypatch):
    pipe, (t0, _t1) = await _seed(db_session, admin_user)
    pipe.next_run_at = datetime.now(timezone.utc) + timedelta(days=1)
    await db_session.commit()
    now = datetime.now(timezone.utc).replace(minute=0)
    since = now - timedelta(hours=10)
    await ledger.record_expected(db_session, t0.id, ["20260809"], since)
    await db_session.commit()
    tables = await _audited(db_session)
    assert [t.id for t in tables] == [t0.id]

    monkeypatch.setattr(svc, "_host_free_gb", lambda: 99.0)
    ready = {"value": False}
    asked = []

    async def source_ready(session, checks, occurrence):
        asked.append((occurrence, [c["name"] for c in checks]))
        return ready["value"], None

    queued = []

    async def enqueue(table, occurrence, periods):
        queued.append((table.id, occurrence, periods))
        return uuid.uuid4()

    monkeypatch.setattr(ledger, "_source_ready", source_ready)
    monkeypatch.setattr(ledger, "_enqueue_occurrence", enqueue)

    out = await ledger.tick(db_session, tables, __import__("time").monotonic(), now=now)
    assert out["queued"] is None and queued == []
    assert asked == [(since, ["flag0"])]

    ready["value"] = True
    out = await ledger.tick(db_session, tables, __import__("time").monotonic(), now=now)
    assert queued == [(t0.id, since, ["20260809"])]
    row = (await _ledger(db_session, t0.id))["20260809"]
    assert row["state"] == "expected" and row["expected_run_id"] is not None and row["errors"] == 1


@pytest.mark.asyncio
async def test_a_period_owed_past_its_term_is_given_up(db_session, admin_user, audits, monkeypatch):
    _pipe, (t0, _t1) = await _seed(db_session, admin_user)
    since = datetime.now(timezone.utc) - timedelta(days=ledger.LEDGER_DAYS, minutes=1)
    await ledger.record_expected(db_session, t0.id, ["20260809"], since)
    await db_session.commit()

    out = await ledger.tick(db_session, await _audited(db_session), __import__("time").monotonic())

    assert [a["periods"] for a in out["abandoned"]] == [["20260809"]]
    row = (await _ledger(db_session, t0.id))["20260809"]
    assert row["state"] == "abandoned" and "7 ngày" in row["error"]


@pytest.mark.asyncio
async def test_after_the_first_day_the_source_is_asked_every_third_tick(db_session, admin_user, audits, monkeypatch):
    pipe, (t0, _t1) = await _seed(db_session, admin_user)
    pipe.next_run_at = datetime.now(timezone.utc) + timedelta(days=1)
    await db_session.commit()
    since = datetime.now(timezone.utc) - timedelta(days=2)
    await ledger.record_expected(db_session, t0.id, ["20260809"], since)
    await db_session.commit()
    monkeypatch.setattr(svc, "_host_free_gb", lambda: 99.0)
    asked = []

    async def source_ready(session, checks, occurrence):
        asked.append(occurrence)
        return False, None

    monkeypatch.setattr(ledger, "_source_ready", source_ready)
    tables = await _audited(db_session)
    base = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    for minute in (3, 13, 23, 33):
        await ledger.tick(db_session, tables, __import__("time").monotonic(), now=base.replace(minute=minute))

    assert len(asked) == 2  # :03 and :33


@pytest.mark.asyncio
async def test_loading_the_period_takes_it_off_the_ledger(db_session, admin_user, audits):
    from app.models.pipeline_run import PipelineRun
    from app.models.pipeline_table import PipelineTableRun

    pipe, (t0, _t1) = await _seed(db_session, admin_user)
    await ledger.record_expected(db_session, t0.id, ["20260809"], SCHEDULED)
    now = datetime.now(timezone.utc)
    run = PipelineRun(pipeline_id=pipe.id, run_number=1, status="success", triggered_by="reconcile",
                      run_metadata={"ingest_windows": {t0.sink_table: {
                          "mode": "incremental", "lo": "20260809", "hi": "20260809",
                          "completed_at": now.isoformat()}}})
    db_session.add(run)
    await db_session.flush()
    db_session.add(PipelineTableRun(run_id=run.id, pipeline_table_id=t0.id, source_table=t0.source_table,
                                    sink_table=t0.sink_table, status="success", finished_at=now))
    await db_session.commit()

    await svc.record_loads(db_session, await _audited(db_session))

    assert (await _ledger(db_session, t0.id))["20260809"]["state"] == "pending"


def test_the_reconciler_leaves_owed_tables_to_the_ledger():
    tz = rec.ZoneInfo(settings.APP_TIMEZONE) if hasattr(rec, "ZoneInfo") else timezone.utc
    now = datetime(2026, 9, 15, 9, 0, tzinfo=tz)
    rows = [{
        "pipeline_id": "p1", "name": "ACCS", "cron": "30 3 * * *", "created_by": None,
        "table_id": "t1", "ordinal": 0, "source_table": "A", "in_flight": 0,
        "last_success_at": now - timedelta(days=1), "automatic_success_at": now - timedelta(days=1),
        "ledger_owed": owed,
    } for owed in (False,)]
    assert rec._behind(rows, now) != []
    rows[0]["ledger_owed"] = True
    assert rec._behind(rows, now) == []


class _FakeRedis:
    def __init__(self):
        self.store = {}

    async def mget(self, keys):
        return [self.store.get(k) for k in keys]

    async def set(self, key, value, ex=None):
        self.store[key] = value

    async def delete(self, key):
        self.store.pop(key, None)

    async def aclose(self):
        pass


@pytest.mark.asyncio
async def test_a_late_source_is_one_message_not_one_per_table(db_session, admin_user, audits, monkeypatch):
    import redis.asyncio as aioredis

    from app.modules.notifications import emit
    from app.modules.notifications.operational import format_message

    _pipe, (t0, t1) = await _seed(db_session, admin_user)
    t1_check = FLAG.replace("DWB_X_SP", "DWB_Y_SP")
    await db_session.execute(text("UPDATE pipeline_readiness_checks SET check_sql = :s WHERE pipeline_table_id = :t"),
                             {"s": t1_check, "t": t1.id})
    await db_session.commit()
    for table in (t0, t1):
        await ledger.record_expected(db_session, table.id, ["20260809"], SCHEDULED)
    await db_session.commit()
    redis = _FakeRedis()
    monkeypatch.setattr(aioredis, "from_url", lambda *a, **k: redis)
    sent = []

    async def capture(event):
        sent.append(event)

    monkeypatch.setattr(emit, "emit_event_standalone", capture)
    tables = await _audited(db_session)
    assert len(tables) == 2

    await ledger.notify(db_session, tables, [])
    await ledger.notify(db_session, tables, [])  # told: nothing new

    assert len(sent) == 1
    text_ = format_message(sent[0], "failure")
    assert "KỲ CHỜ NGUỒN · 2 bảng" in text_ and "T0 — kỳ 20260809" in text_ and "T1 — kỳ 20260809" in text_

    await db_session.execute(text("UPDATE batch_period_audits SET state = 'pending', loaded_at = now()"))
    await db_session.commit()
    await ledger.notify(db_session, tables, [])
    assert [e.event_metadata["phase"] for e in sent] == ["open", "closed"]


@pytest.mark.asyncio
async def test_a_tables_later_owed_load_waits_for_the_earlier(db_session, admin_user, audits, monkeypatch):
    pipe, (t0, _t1) = await _seed(db_session, admin_user)
    pipe.next_run_at = datetime.now(timezone.utc) + timedelta(days=1)
    await db_session.commit()
    now = datetime.now(timezone.utc).replace(minute=0)
    first, second = now - timedelta(hours=20), now - timedelta(hours=10)
    await ledger.record_expected(db_session, t0.id, ["20260808"], first)
    await ledger.record_expected(db_session, t0.id, ["20260809"], second)
    await db_session.commit()
    monkeypatch.setattr(svc, "_host_free_gb", lambda: 99.0)

    async def source_ready(session, checks, occurrence):
        return True, None

    queued = []

    async def enqueue(table, occurrence, periods):
        queued.append((occurrence, periods))
        return uuid.uuid4()

    monkeypatch.setattr(ledger, "_source_ready", source_ready)
    monkeypatch.setattr(ledger, "_enqueue_occurrence", enqueue)

    await ledger.tick(db_session, await _audited(db_session), __import__("time").monotonic(), now=now)

    assert queued == [(first, ["20260808"])]
