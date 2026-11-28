"""A catch-up that finds nothing to load must count, and source sets are not caught up.

SS 03-04/11/2026: BILLING_MONTHLY_TONGHOP and CCBS_MONTHLY_TONGHOP (source
sets, OpenSpec 011) loaded nothing on the evening of 03/11 by design. The
reconciler read that as late and queued a catch-up every tick; the dispatch
found nothing owed and deleted the run, so no attempt was ever counted:
about 360 dispatches a day, each planning the source over the BI_BILLING link.
"""
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import asyncpg
import pytest
from sqlalchemy import select

from app.core.config import settings
from orchestration.assets import _pipeline_run_db as run_db
from orchestration.jobs import pipeline_trigger
from orchestration.sensors import batch_freshness_reconciler as rec

TZ = ZoneInfo(settings.APP_TIMEZONE)


def _rows(source_set: bool):
    now = datetime(2026, 11, 4, 9, 0, tzinfo=TZ)
    return now, [{
        "pipeline_id": "p1", "name": "BILLING_MONTHLY_TONGHOP", "cron": "0 20 2-8 * *", "created_by": None,
        "table_id": "t1", "ordinal": 0, "source_table": "HOADON", "in_flight": 0, "source_set": source_set,
        "last_success_at": datetime(2026, 11, 2, 20, 30, tzinfo=TZ),
        "automatic_success_at": datetime(2026, 11, 2, 20, 30, tzinfo=TZ),
    }]


def test_the_reconciler_leaves_source_set_tables_to_their_schedule():
    now, rows = _rows(source_set=False)
    assert rec._behind(rows, now) != []  # an ordinary table not loaded since 03/11 20:00 is late
    now, rows = _rows(source_set=True)
    assert rec._behind(rows, now) == []


@pytest.mark.asyncio
async def test_the_reconciler_reads_which_tables_are_source_sets(db_session, admin_user):
    from app.models.connection import Connection
    from app.models.pipeline import Pipeline
    from app.models.pipeline_table import PipelineTable

    conn = Connection(name="ss-src", slug="ss-src", db_type="oracle", host="unreachable", port=1521,
                      database_name="BI", username="test", roles=["source"])
    db_session.add(conn)
    await db_session.flush()
    pipe = Pipeline(name="tonghop", source_connection_id=conn.id, source_table="A", sink_table="A",
                    status="active", schedule_type="cron", cron_expression="0 20 2-8 * *",
                    pipeline_type="batch", created_by=admin_user.id)
    db_session.add(pipe)
    await db_session.flush()
    db_session.add_all([
        PipelineTable(pipeline_id=pipe.id, ordinal=0, source_schema="CCS", source_table="HOADON",
                      sink_table="HOADON", field_mappings=[], source_set={"mode": "union"}),
        PipelineTable(pipeline_id=pipe.id, ordinal=1, source_schema="CCS", source_table="PLAIN",
                      sink_table="PLAIN", field_mappings=[]),
    ])
    await db_session.commit()

    rows = [r for r in await rec._fetch_schedules() if r["pipeline_id"] == str(pipe.id)]

    assert {r["source_table"]: r["source_set"] for r in rows} == {"HOADON": True, "PLAIN": False}


async def _envelope(db_session, admin_user, triggered_by: str):
    from app.models.connection import Connection
    from app.models.pipeline import Pipeline
    from app.models.pipeline_run import PipelineRun

    conn = Connection(name=f"src-{triggered_by}", slug=f"src-{triggered_by}", db_type="oracle",
                      host="unreachable", port=1521, database_name="BI", username="test", roles=["source"])
    db_session.add(conn)
    await db_session.flush()
    pipe = Pipeline(name=f"tonghop-{triggered_by}", source_connection_id=conn.id, source_table="A",
                    sink_table="A", status="active", created_by=admin_user.id)
    db_session.add(pipe)
    await db_session.flush()
    run = PipelineRun(pipeline_id=pipe.id, run_number=1, status="queued", triggered_by=triggered_by)
    db_session.add(run)
    await db_session.commit()
    return run.id


async def _row(run_id):
    conn = await asyncpg.connect(run_db.asyncpg_dsn())
    try:
        return await conn.fetchrow("SELECT status, error_message, finished_at FROM pipeline_runs WHERE id=$1", run_id)
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_a_scheduled_evening_with_nothing_owed_leaves_no_run(db_session, admin_user):
    run_id = await _envelope(db_session, admin_user, "schedule")

    await pipeline_trigger._drop_envelope(str(run_id), "Không có bảng gộp nào cần nạp.")

    assert await _row(run_id) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("triggered_by", ["reconcile", "auto_retry", "manual"])
async def test_a_requested_run_with_nothing_owed_is_closed_with_its_reason(db_session, admin_user, triggered_by):
    run_id = await _envelope(db_session, admin_user, triggered_by)

    await pipeline_trigger._drop_envelope(str(run_id), "HOADON: chưa tới kỳ cần nạp")

    row = await _row(run_id)
    assert row["status"] == "canceled"
    assert row["error_message"] == "HOADON: chưa tới kỳ cần nạp"
    assert row["finished_at"] is not None


@pytest.mark.asyncio
async def test_a_closed_catch_up_counts_as_an_attempt(db_session, admin_user):
    from app.models.pipeline_run import PipelineRun

    run_id = await _envelope(db_session, admin_user, "reconcile")
    run = (await db_session.execute(select(PipelineRun).where(PipelineRun.id == run_id))).scalar_one()
    pipeline_id, created = str(run.pipeline_id), run.created_at

    await pipeline_trigger._drop_envelope(str(run_id), "nothing owed")

    assert await rec._attempts_since(pipeline_id, created - timedelta(minutes=1)) == 1
