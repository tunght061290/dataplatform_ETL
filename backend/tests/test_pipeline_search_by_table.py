"""Pipeline search finds a pipeline by the tables it loads.

Operators ask "which pipeline loads BI_OCDM_SYS_DWB_PROD_SBRP?"; the list and
the command palette used to match the pipeline name only, so a table name
found nothing even when a pipeline loaded it.
"""

import uuid

from app.repositories.pipeline_repository import PipelineRepository


async def _seed(session):
    from app.models.connection import Connection
    from app.models.pipeline import Pipeline
    from app.models.pipeline_table import PipelineTable

    tag = uuid.uuid4().hex[:8].upper()
    connection = Connection(
        id=uuid.uuid4(), name=f"CONN_{tag}", db_type="oracle", database_name="db",
        slug=f"conn_{tag.lower()}", sink_table_prefix="BI",
    )
    session.add(connection)
    await session.flush()
    pipeline = Pipeline(
        id=uuid.uuid4(), name=f"BI_DAILY_{tag}", source_connection_id=connection.id,
        sync_mode="incremental", status="active", pipeline_type="batch", schedule_type="manual",
    )
    session.add(pipeline)
    await session.flush()
    session.add(PipelineTable(
        pipeline_id=pipeline.id, source_schema="OCDM_SYS", source_table=f"DWB_PROD_{tag}",
        sink_table=f"BI_OCDM_SYS_DWB_PROD_{tag}", sync_mode="incremental", watermark_column="DAY_KEY",
    ))
    await session.flush()
    return tag, pipeline.id


async def test_search_matches_the_sink_table(db_session):
    tag, pid = await _seed(db_session)
    rows, total = await PipelineRepository(db_session).list(search=f"bi_ocdm_sys_dwb_prod_{tag}")
    assert [p.id for p in rows] == [pid] and total == 1


async def test_search_matches_the_source_table_and_schema_qualified_name(db_session):
    tag, pid = await _seed(db_session)
    repo = PipelineRepository(db_session)
    assert [p.id for p in (await repo.list(search=f"DWB_PROD_{tag}"))[0]] == [pid]
    assert [p.id for p in (await repo.list(search=f"OCDM_SYS.DWB_PROD_{tag}"))[0]] == [pid]


async def test_pipeline_name_still_matches_and_unrelated_text_does_not(db_session):
    tag, pid = await _seed(db_session)
    repo = PipelineRepository(db_session)
    assert [p.id for p in (await repo.list(search=f"BI_DAILY_{tag}"))[0]] == [pid]
    assert (await repo.list(search=f"NOT_A_TABLE_{tag}"))[1] == 0
