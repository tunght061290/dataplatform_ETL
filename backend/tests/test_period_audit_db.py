"""Period audit against Postgres: which periods are compared again and which are reloaded.

Audit 27/10/2026: compare only when a load or the source brings something new, choose
periods by their own date rather than by when they were loaded, and never reload a
period while the source is writing it.
"""
import time
from datetime import date, datetime, timedelta, timezone
from uuid import uuid4
from zoneinfo import ZoneInfo

import pytest
import pytest_asyncio
from sqlalchemy import text

from app.core.config import settings
from app.modules.period_audit import service as svc
from app.modules.period_audit.service import AuditedTable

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
    created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT uq_batch_period_audits_table_period UNIQUE (pipeline_table_id, period)
)"""


@pytest_asyncio.fixture
async def audits(db_session):
    await db_session.execute(text(_DDL))
    await db_session.commit()
    yield
    await db_session.execute(text("DROP TABLE batch_period_audits"))
    await db_session.commit()


@pytest_asyncio.fixture
async def accs(db_session, admin_user):
    from app.models.connection import Connection
    from app.models.pipeline import Pipeline
    from app.models.pipeline_table import PipelineTable

    conn = Connection(name="bi-audit", slug="bi-audit", db_type="oracle", host="unreachable", port=1521,
                      database_name="PDB", username="test", roles=["source"])
    db_session.add(conn)
    await db_session.flush()
    pipe = Pipeline(name="accs-audit", source_connection_id=conn.id, source_table="DWB_ACCS_MTHD_HIST",
                    sink_table="ACCS", status="active", schedule_type="cron", cron_expression="30 10 * * *",
                    sync_mode="incremental", created_by=admin_user.id)
    db_session.add(pipe)
    await db_session.flush()
    table = PipelineTable(pipeline_id=pipe.id, source_schema="OCDM_SYS", source_table="DWB_ACCS_MTHD_HIST",
                          sink_table="ACCS", field_mappings=[], ordinal=0, sync_mode="incremental",
                          watermark_column="DAY_KEY")
    db_session.add(table)
    await db_session.commit()
    audited = AuditedTable(
        id=table.id, pipeline_id=pipe.id, pipeline_name=pipe.name, ordinal=0, source_schema="OCDM_SYS",
        source_table="DWB_ACCS_MTHD_HIST", sink_table="ACCS", sync_mode="incremental",
        period_column="DAY_KEY", period_kind="yyyymmdd", numeric_profile=None,
        next_run_at=datetime.now(timezone.utc) + timedelta(days=1), source_connection_id=conn.id,
        steps=None, check_connection_id=None,
    )
    return pipe, table, audited


def _day(days_ago: int) -> str:
    return (date.today() - timedelta(days=days_ago)).strftime("%Y%m%d")


async def _audit_row(session, table_id, period, **cols):
    cols = {"loaded_at": datetime.now(timezone.utc) - timedelta(days=1), "state": "pending", **cols}
    names = ", ".join(cols)
    await session.execute(
        text(f"INSERT INTO batch_period_audits (pipeline_table_id, period, {names}) "
             f"VALUES (:t, :p, {', '.join(':' + n for n in cols)})"),
        {"t": table_id, "p": period, **cols},
    )
    await session.commit()


async def _rows(session, table_id):
    rows = (await session.execute(text(
        "SELECT period, state, validations, error FROM batch_period_audits WHERE pipeline_table_id = :t"
    ), {"t": table_id})).all()
    return {r[0]: (r[1], r[2], r[3]) for r in rows}


async def _load(session, pipe, table, lo, hi, triggered_by, number):
    from app.models.pipeline_run import PipelineRun
    from app.models.pipeline_table import PipelineTableRun

    now = datetime.now(timezone.utc)
    run = PipelineRun(pipeline_id=pipe.id, run_number=number, status="success", triggered_by=triggered_by,
                      run_metadata={"ingest_windows": {table.sink_table: {
                          "mode": "incremental", "lo": lo, "hi": hi, "completed_at": now.isoformat()}}})
    session.add(run)
    await session.flush()
    session.add(PipelineTableRun(run_id=run.id, pipeline_table_id=table.id, source_table=table.source_table,
                                 sink_table=table.sink_table, status="success", finished_at=now))
    await session.commit()


@pytest.mark.asyncio
async def test_a_routine_reload_keeps_a_match_the_source_has_not_changed(db_session, audits, accs):
    pipe, table, audited = accs
    now = datetime.now(timezone.utc)
    p1, p2, p3, p4 = _day(5), _day(4), _day(3), _day(2)
    # Compared and matching; the source has not finished the period since.
    await _audit_row(db_session, table.id, p1, state="match", validations=1, validated_at=now - timedelta(hours=1),
                     source_version=now - timedelta(hours=2))
    # Matching, but the source finished the period again after the comparison.
    await _audit_row(db_session, table.id, p2, state="match", validations=1, validated_at=now - timedelta(hours=1),
                     source_version=now - timedelta(minutes=30))
    await _audit_row(db_session, table.id, p3, state="mismatch", validations=1, validated_at=now - timedelta(hours=1))

    await _load(db_session, pipe, table, p1, p4, "schedule", 1)
    assert await svc.record_loads(db_session, [audited]) == 4
    got = await _rows(db_session, table.id)
    assert got[p1] == ("match", 1, None)
    assert got[p2][:2] == ("pending", 0)
    assert got[p3][:2] == ("pending", 0)
    assert got[p4][:2] == ("pending", 0)

    # A person's reload of the same day is compared.
    await _load(db_session, pipe, table, p1, p1, "manual", 2)
    await svc.record_loads(db_session, [audited])
    assert (await _rows(db_session, table.id))[p1][:2] == ("pending", 0)


@pytest.mark.asyncio
async def test_periods_are_chosen_by_their_own_date_and_new_information(db_session, audits, accs, monkeypatch):
    _pipe, table, audited = accs
    now = datetime.now(timezone.utc)
    old = _day(int(settings.PERIOD_AUDIT_LOOKBACK_DAYS) + 30)
    fresh, rerun, writing, matched = _day(2), _day(3), _day(4), _day(6)
    await _audit_row(db_session, table.id, old)  # history reloaded yesterday
    await _audit_row(db_session, table.id, fresh)
    await _audit_row(db_session, table.id, rerun, state="match", validations=1,
                     validated_at=now - timedelta(hours=3), source_version=now - timedelta(hours=1))
    await _audit_row(db_session, table.id, writing, state="match", validations=1,
                     validated_at=now - timedelta(hours=3), source_version=now - timedelta(hours=1),
                     source_running=True)
    # Matched two days ago and nothing changed: no second look just because time passed.
    await _audit_row(db_session, table.id, matched, state="match", validations=1,
                     loaded_at=now - timedelta(days=2), validated_at=now - timedelta(days=2))

    compared = []

    async def compare(_oracle, _target, _table, period, _attempt, _cache):
        compared.append(period)
        return {"match": True, "rows_source": 5, "rows_target": 5, "diff": [], "sample": {}}

    async def free(_session, ids):
        return {i: 10 for i in ids}

    class _Oracle:
        def close(self):
            pass

    async def oracle_for(_session, _cid):
        return _Oracle()

    monkeypatch.setattr(svc, "compare_period", compare)
    monkeypatch.setattr(svc, "_free_readers", free)
    monkeypatch.setattr(svc, "_oracle_for", oracle_for)

    await svc.validate_due(db_session, [audited], time.monotonic())

    assert sorted(compared) == sorted([fresh, rerun])
    got = await _rows(db_session, table.id)
    assert got[old][0] == "skipped" and "không đối chiếu định kỳ" in got[old][2]
    assert got[rerun][:2] == ("match", 2)
    assert got[writing][:2] == ("match", 1)


@pytest.mark.asyncio
async def test_no_reload_while_the_source_writes_and_only_one_per_period(db_session, audits, accs, monkeypatch):
    _pipe, table, audited = accs
    now = datetime.now(timezone.utc)
    writing, once, ready = _day(2), _day(3), _day(4)
    await _audit_row(db_session, table.id, writing, state="mismatch", validations=1, source_running=True,
                     loaded_at=now - timedelta(hours=1))
    await _audit_row(db_session, table.id, once, state="mismatch", validations=1, repair_count=1,
                     repair_requested_at=now - timedelta(days=2), loaded_at=now - timedelta(hours=1))
    await _audit_row(db_session, table.id, ready, state="mismatch", validations=1,
                     loaded_at=now - timedelta(hours=2))
    queued = []

    async def enqueue(_table, period, reason):
        queued.append((period, reason))
        return uuid4()

    monkeypatch.setattr(svc, "_enqueue_reload", enqueue)
    monkeypatch.setattr(svc, "_host_free_gb", lambda: 100.0)
    monkeypatch.setattr(settings, "PERIOD_AUDIT_REPAIR_HOURS", "")

    repair = await svc.repair_one(db_session, [audited])

    assert queued == [(ready, "mismatch")]
    assert repair["period"] == ready
    assert await svc.repair_one(db_session, [audited]) is None  # the only candidate is now spent


@pytest.mark.asyncio
async def test_no_reload_outside_the_repair_hours(db_session, audits, accs, monkeypatch):
    _pipe, table, audited = accs
    await _audit_row(db_session, table.id, _day(4), state="mismatch", validations=1,
                     loaded_at=datetime.now(timezone.utc) - timedelta(hours=2))
    queued = []

    async def enqueue(_table, period, reason):
        queued.append(period)
        return uuid4()

    monkeypatch.setattr(svc, "_enqueue_reload", enqueue)
    monkeypatch.setattr(svc, "_host_free_gb", lambda: 100.0)
    hour = datetime.now(ZoneInfo(settings.APP_TIMEZONE)).hour
    monkeypatch.setattr(settings, "PERIOD_AUDIT_REPAIR_HOURS", f"{(hour + 1) % 24}-{(hour + 2) % 24}")

    assert await svc.repair_one(db_session, [audited]) is None
    assert queued == []
