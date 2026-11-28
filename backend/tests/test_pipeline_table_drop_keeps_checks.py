"""Removing a table must not silently take its source-readiness check with it.

A table-bound check is deleted with the table row (FK CASCADE), and adding the
table back creates a new row without it. On 28/10/2026 that is how DNA_MTD
lost its BI completion flag and loaded the next morning unguarded. A save that
would drop such a table is refused, naming the check; once the check is
removed on purpose, the same save goes through.
"""
import pytest
from sqlalchemy import select

from app.core.exceptions import ConflictException
from app.repositories.connection_repository import ConnectionRepository
from app.repositories.pipeline_repository import PipelineRepository
from app.services.pipeline_service import PipelineService


async def _seed(db_session, admin_user):
    from app.models.connection import Connection
    from app.models.pipeline import Pipeline, PipelineReadinessCheck
    from app.models.pipeline_table import PipelineTable

    conn = Connection(name="bi-src", slug="bi-src", db_type="oracle", host="unreachable", port=1521,
                      database_name="BI", username="test", roles=["source"])
    db_session.add(conn)
    await db_session.flush()
    pipe = Pipeline(name="large", source_connection_id=conn.id, source_table="DAY", sink_table="BI_DAY",
                    status="inactive", schedule_type="cron", cron_expression="0 8 * * *",
                    created_by=admin_user.id)
    db_session.add(pipe)
    await db_session.flush()
    tables = {}
    for ordinal, name in enumerate(("DAY", "MTD", "GEO")):
        tables[name] = PipelineTable(pipeline_id=pipe.id, ordinal=ordinal, source_schema="OCDM_SYS",
                                     source_table=name, sink_table=f"BI_{name}", sync_mode="incremental",
                                     watermark_column="DAY_KEY")
        db_session.add(tables[name])
    await db_session.flush()
    for name in ("DAY", "MTD"):
        db_session.add(PipelineReadinessCheck(
            pipeline_id=pipe.id, pipeline_table_id=tables[name].id, connection_id=conn.id,
            name=f"flag {name}", check_sql="select 1 from flags where day_key = {{ slice_to }}"))
    await db_session.commit()
    return pipe, tables


def _svc(db_session):
    return PipelineService(PipelineRepository(db_session), ConnectionRepository(db_session))


def _like(tables, *names):
    from app.models.pipeline_table import PipelineTable

    return [PipelineTable(source_schema=tables[n].source_schema, source_table=tables[n].source_table,
                          sink_table=tables[n].sink_table) for n in names]


@pytest.mark.asyncio
async def test_dropping_a_flagged_table_is_refused_and_names_the_check(db_session, admin_user):
    pipe, tables = await _seed(db_session, admin_user)

    with pytest.raises(ConflictException) as exc:
        await _svc(db_session)._refuse_dropping_flagged_tables(
            pipe.id, _like(tables, "DAY", "GEO"), preserve_identity=True)

    message = exc.value.message
    assert "BI_MTD: 'flag MTD'" in message
    assert "flag DAY" not in message
    # The wizard pauses and retries only on the codegen lock; this refusal must not look like it.
    assert "codegen" not in message.lower() and "inactive" not in message.lower()


@pytest.mark.asyncio
async def test_unflagged_and_kept_tables_save_normally(db_session, admin_user):
    pipe, tables = await _seed(db_session, admin_user)

    await _svc(db_session)._refuse_dropping_flagged_tables(
        pipe.id, _like(tables, "DAY", "MTD"), preserve_identity=True)


@pytest.mark.asyncio
async def test_a_new_source_connection_drops_every_row_so_flags_count(db_session, admin_user):
    pipe, tables = await _seed(db_session, admin_user)

    with pytest.raises(ConflictException):
        await _svc(db_session)._refuse_dropping_flagged_tables(
            pipe.id, _like(tables, "DAY", "MTD", "GEO"), preserve_identity=False)


@pytest.mark.asyncio
async def test_after_removing_the_check_the_same_save_goes_through(db_session, admin_user):
    from app.models.pipeline import PipelineReadinessCheck

    pipe, tables = await _seed(db_session, admin_user)
    check = await db_session.scalar(select(PipelineReadinessCheck).where(
        PipelineReadinessCheck.pipeline_table_id == tables["MTD"].id))
    await db_session.delete(check)
    await db_session.commit()

    await _svc(db_session)._refuse_dropping_flagged_tables(
        pipe.id, _like(tables, "DAY", "GEO"), preserve_identity=True)
