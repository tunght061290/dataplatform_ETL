"""A save that does not send the table list must not change the table's load mode.

01/10: a pipeline built to reload one billing period (KY_CUOC = 20250801,
incremental) was flipped to full_load seconds after creation by an edit of its
post-load settings. The wizard leaves the pipeline-level `sync_mode` at its
full_load default while the table is incremental, and the save without
`tables` copied that stale value onto the only table. The next run would have
replaced the whole target with every period in the source.
"""

import uuid

import pytest
from sqlalchemy import select

from app.models.pipeline_table import PipelineTable
from app.repositories.connection_repository import ConnectionRepository
from app.repositories.pipeline_repository import PipelineRepository
from app.schemas.pipeline import PipelineUpdate
from app.services.pipeline_service import PipelineService


async def _seed(session, status="active"):
    from app.models.connection import Connection
    from app.models.pipeline import Pipeline

    tag = uuid.uuid4().hex[:8]
    connection = Connection(
        id=uuid.uuid4(),
        name=f"CONN_{tag}",
        db_type="oracle",
        database_name="db",
        slug=f"conn-{tag}",
        sink_table_prefix="T_",
    )
    session.add(connection)
    await session.flush()

    pipeline = Pipeline(
        id=uuid.uuid4(),
        name=f"PIPE_{tag}",
        source_connection_id=connection.id,
        source_schema="DHSX",
        source_table="QT_CONGNO_CONPHAITHU",
        sink_table=f"SINK_{tag}",
        sync_mode="full_load",
        watermark_column="KY_CUOC",
        status=status,
        pipeline_type="batch",
        schedule_type="manual",
    )
    session.add(pipeline)
    await session.flush()
    session.add(
        PipelineTable(
            pipeline_id=pipeline.id,
            source_schema="DHSX",
            source_table="QT_CONGNO_CONPHAITHU",
            sink_table=f"SINK_{tag}",
            ordinal=0,
            sync_mode="incremental",
            watermark_column="KY_CUOC",
            watermark_initial="{{ '20250801' }}",
            watermark_value_kind="yyyymmdd",
        )
    )
    await session.commit()
    session.expunge_all()
    return pipeline.id


def _svc(session):
    return PipelineService(PipelineRepository(session), ConnectionRepository(session))


async def _table(session, pipeline_id):
    session.expunge_all()
    return (
        await session.execute(
            select(PipelineTable).where(PipelineTable.pipeline_id == pipeline_id)
        )
    ).scalar_one()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change",
    [
        {"description": "nạp lại kỳ 20250801"},
        {"schedule_type": "cron", "cron_expression": "0 2 * * *"},
        {"status": "active"},
    ],
)
async def test_a_save_without_tables_keeps_the_table_incremental(db_session, change):
    pipeline_id = await _seed(db_session)

    await _svc(db_session).update(pipeline_id, PipelineUpdate(**change))

    row = await _table(db_session, pipeline_id)
    assert row.sync_mode == "incremental"
    assert row.watermark_initial == "{{ '20250801' }}"


@pytest.mark.asyncio
async def test_an_explicit_mode_in_the_request_still_applies(db_session):
    """Legacy single-table editors send `sync_mode` without `tables`."""
    pipeline_id = await _seed(db_session)

    await _svc(db_session).update(pipeline_id, PipelineUpdate(sync_mode="full_load"))

    assert (await _table(db_session, pipeline_id)).sync_mode == "full_load"


# ─── Saves that resend the table list ─────────────────────────────────────


@pytest.fixture
def _no_source_codegen(monkeypatch):
    """A table-list save regenerates the job config, which reads the source."""
    import app.services.pipeline_service as svc

    async def _empty(*_a, **_k):
        return {}

    async def _none(*_a, **_k):
        return None

    monkeypatch.setattr(svc, "fetch_columns_by_table", _empty)
    monkeypatch.setattr(svc, "fetch_row_count_by_table", _empty)
    monkeypatch.setattr(svc, "resolve_partition_values", _empty)
    monkeypatch.setattr(svc, "_store_partition_costs", _none)
    monkeypatch.setattr(svc, "_first_wave_or_dispatch", lambda *_a, **_k: "env {}")
    monkeypatch.setattr(svc, "write_dbt_staging_for_tables", lambda *_a, **_k: None)


async def _sink(session, pipeline_id):
    return (await _table(session, pipeline_id)).sink_table


def _resent(sink, **fields):
    from app.schemas.pipeline import PipelineTableCreate

    return PipelineTableCreate(
        source_schema="DHSX", source_table="QT_CONGNO_CONPHAITHU", sink_table=sink, **fields,
    )


@pytest.mark.asyncio
async def test_a_table_resent_without_its_start_value_keeps_it(db_session, _no_source_codegen):
    """The add-tables dialog resends existing tables with mode and column only."""
    pipeline_id = await _seed(db_session, status="inactive")
    sink = await _sink(db_session, pipeline_id)

    await _svc(db_session).update(
        pipeline_id,
        PipelineUpdate(tables=[_resent(sink, sync_mode="incremental", watermark_column="KY_CUOC")]),
    )

    row = await _table(db_session, pipeline_id)
    assert row.sync_mode == "incremental"
    assert row.watermark_initial == "{{ '20250801' }}"
    assert row.watermark_value_kind == "yyyymmdd"


@pytest.mark.asyncio
async def test_a_table_resent_without_a_mode_keeps_its_own(db_session, _no_source_codegen):
    pipeline_id = await _seed(db_session, status="inactive")
    sink = await _sink(db_session, pipeline_id)

    await _svc(db_session).update(
        pipeline_id, PipelineUpdate(tables=[_resent(sink, watermark_column="KY_CUOC")]),
    )

    row = await _table(db_session, pipeline_id)
    assert row.sync_mode == "incremental"
    assert row.watermark_initial == "{{ '20250801' }}"


@pytest.mark.asyncio
async def test_settings_sent_explicitly_still_change(db_session, _no_source_codegen):
    pipeline_id = await _seed(db_session, status="inactive")
    sink = await _sink(db_session, pipeline_id)

    await _svc(db_session).update(
        pipeline_id,
        PipelineUpdate(tables=[_resent(
            sink, sync_mode="incremental", watermark_column="KY_CUOC",
            watermark_initial="{{ '20250601' }}", watermark_value_kind="yyyymmdd",
        )]),
    )
    assert (await _table(db_session, pipeline_id)).watermark_initial == "{{ '20250601' }}"

    await _svc(db_session).update(
        pipeline_id, PipelineUpdate(tables=[_resent(sink, sync_mode="full_load")]),
    )
    row = await _table(db_session, pipeline_id)
    assert row.sync_mode == "full_load"
    assert row.watermark_initial is None and row.watermark_value_kind is None


@pytest.mark.asyncio
async def test_a_one_table_save_aligns_the_pipeline_mode(db_session, _no_source_codegen):
    """With the pipeline-level mode matching the table there is nothing stale
    left for a later save to copy back."""
    from app.models.pipeline import Pipeline

    pipeline_id = await _seed(db_session, status="inactive")
    sink = await _sink(db_session, pipeline_id)

    await _svc(db_session).update(
        pipeline_id,
        PipelineUpdate(tables=[_resent(sink, sync_mode="incremental", watermark_column="KY_CUOC")]),
    )

    db_session.expunge_all()
    pipe = (await db_session.execute(select(Pipeline).where(Pipeline.id == pipeline_id))).scalar_one()
    assert pipe.sync_mode == "incremental"


# ─── Column mappings (13/10 audit F01) ────────────────────────────────────

_MAPPED = [{"source": "ID", "sink": "CUSTOMER_ID", "transform": "NONE"}]


async def _with_mapping(session, pipeline_id):
    row = await _table(session, pipeline_id)
    row.field_mappings = list(_MAPPED)
    row.where_filter = "KY_CUOC >= 20250101"
    session.add(row)
    await session.commit()
    session.expunge_all()


@pytest.mark.asyncio
async def test_a_table_resent_without_its_mappings_keeps_them(db_session, _no_source_codegen):
    """A wizard or dialog save that has no mapping editor must not drop the
    renames a table loads with."""
    from app.models.pipeline import Pipeline

    pipeline_id = await _seed(db_session, status="inactive")
    await _with_mapping(db_session, pipeline_id)
    sink = await _sink(db_session, pipeline_id)

    await _svc(db_session).update(
        pipeline_id,
        PipelineUpdate(tables=[_resent(sink, sync_mode="incremental", watermark_column="KY_CUOC")]),
    )

    row = await _table(db_session, pipeline_id)
    assert row.field_mappings == _MAPPED
    assert row.where_filter == "KY_CUOC >= 20250101"
    pipe = (await db_session.execute(select(Pipeline).where(Pipeline.id == pipeline_id))).scalar_one()
    assert pipe.field_mappings == _MAPPED
    assert pipe.where_filter == "KY_CUOC >= 20250101"

    # The legacy copy is what a table-less save writes back onto the table.
    await _svc(db_session).update(pipeline_id, PipelineUpdate(description="đổi mô tả"))
    row = await _table(db_session, pipeline_id)
    assert row.field_mappings == _MAPPED
    assert row.where_filter == "KY_CUOC >= 20250101"


@pytest.mark.asyncio
async def test_mappings_sent_back_unchanged_stay(db_session, _no_source_codegen):
    pipeline_id = await _seed(db_session, status="inactive")
    await _with_mapping(db_session, pipeline_id)
    sink = await _sink(db_session, pipeline_id)

    await _svc(db_session).update(
        pipeline_id,
        PipelineUpdate(tables=[_resent(
            sink, sync_mode="incremental", watermark_column="KY_CUOC", field_mappings=_MAPPED,
        )]),
    )

    kept = (await _table(db_session, pipeline_id)).field_mappings
    assert [{k: m[k] for k in ("source", "sink", "transform")} for m in kept] == _MAPPED


@pytest.mark.asyncio
async def test_an_explicit_empty_mapping_list_still_clears_them(db_session, _no_source_codegen):
    pipeline_id = await _seed(db_session, status="inactive")
    await _with_mapping(db_session, pipeline_id)
    sink = await _sink(db_session, pipeline_id)

    await _svc(db_session).update(
        pipeline_id,
        PipelineUpdate(tables=[_resent(
            sink, sync_mode="incremental", watermark_column="KY_CUOC", field_mappings=[],
        )]),
    )

    assert (await _table(db_session, pipeline_id)).field_mappings == []
