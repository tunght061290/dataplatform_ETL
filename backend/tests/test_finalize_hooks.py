"""Integration tests for FINAL_BATCH finalize-time planner sample feed."""
from __future__ import annotations

import uuid

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.security import encrypt_password
from app.models.connection import Connection
from app.models.ingest_throughput import BatchIngestState
from app.models.pipeline import Pipeline
from app.models.pipeline_table import PipelineTableRun
from app.services.batch.finalize_hooks import record_run_samples


@pytest.mark.asyncio
async def test_record_run_samples_upserts_ewma_and_dop(
    engine, db_session, admin_user,
):
    factory = async_sessionmaker(engine, expire_on_commit=False)
    # Set up: 1 connection, 1 pipeline, 1 successful PipelineTableRun.
    ct, iv = encrypt_password("pwd")
    conn = Connection(
        name="hook_src",
        slug="hook_src",
        db_type="postgresql",
        host="h", port=5432, database_name="db", username="u",
        encrypted_password=ct, password_iv=iv,
        ssl_enabled=False, conn_timeout=10, max_pool_size=5,
        roles=["source"], last_test_status="untested",
        created_by=admin_user.id,
    )
    db_session.add(conn)
    await db_session.commit()
    await db_session.refresh(conn)

    pipe = Pipeline(
        name="hook_pipe",
        description=None,
        source_connection_id=conn.id,
        source_schema="public",
        source_table="orders",
        sink_database="datalake",
        sink_schema="raw",
        sink_table="orders",
        sync_mode="full_load",
        field_mappings=[],
        batch_size=1000,
        parallelism=2,
        error_handling="abort_job",
        schedule_type="manual",
        retry_count=3,
        retry_interval_minutes=5,
        status="active",
        version=1,
    )
    db_session.add(pipe)
    await db_session.commit()
    await db_session.refresh(pipe)

    # Simulate a completed run row without going through PipelineRun
    # (foreign key allows any UUID for run_id in tests; conftest doesn't
    # enforce cross-table order here because we set the FK cascade to
    # NULL for pipeline_table_id).
    run_id = uuid.uuid4()
    from app.models.pipeline_run import PipelineRun
    run = PipelineRun(
        id=run_id,
        pipeline_id=pipe.id,
        run_number=1,
        status="success",
        triggered_by="manual",
    )
    db_session.add(run)

    row = PipelineTableRun(
        run_id=run_id,
        pipeline_table_id=None,
        source_schema="public",
        source_table="orders",
        sink_table="orders",
        ordinal=0,
        status="success",
        rows_read=10_000,
        rows_written=10_000,
        bytes_read=500_000,
        bytes_written=500_000,
        duration_seconds=5,
    )
    db_session.add(row)
    await db_session.commit()

    landed = await record_run_samples(
        pipeline_id=str(pipe.id),
        run_id=str(run_id),
        session_factory=factory,
    )
    assert landed == 1

    state = (
        await db_session.execute(
            select(BatchIngestState).where(
                BatchIngestState.source_slug == "hook_src",
                BatchIngestState.source_table == "orders",
            )
        )
    ).scalar_one()
    # First sample seeds EWMA to observed rate = 500_000 / 5 = 100_000
    assert state.ewma_bytes_per_sec == pytest.approx(100_000.0)
    assert state.lifetime_bytes == 500_000
    assert state.lifetime_rows == 10_000
    assert state.sample_count == 1


@pytest.mark.asyncio
async def test_record_run_samples_skips_zero_duration_rows(
    engine, db_session, admin_user,
):
    """A success row with duration_seconds=0 (empty extract) must not
    corrupt EWMA — chunk_sizer.observed_bytes_per_sec raises otherwise."""
    factory = async_sessionmaker(engine, expire_on_commit=False)
    ct, iv = encrypt_password("pwd")
    conn = Connection(
        name="zero_src", slug="zero_src",
        db_type="postgresql", host="h", port=5432, database_name="db",
        username="u", encrypted_password=ct, password_iv=iv,
        ssl_enabled=False, conn_timeout=10, max_pool_size=5,
        roles=["source"], last_test_status="untested",
        created_by=admin_user.id,
    )
    db_session.add(conn)
    await db_session.commit()
    await db_session.refresh(conn)

    pipe = Pipeline(
        name="zero_pipe", source_connection_id=conn.id,
        source_schema="public", source_table="t", sink_database="d",
        sink_schema="raw", sink_table="t", sync_mode="full_load",
        field_mappings=[], batch_size=1000, parallelism=1,
        error_handling="abort_job", schedule_type="manual",
        retry_count=3, retry_interval_minutes=5, status="active",
        version=1,
    )
    db_session.add(pipe)
    await db_session.commit()
    await db_session.refresh(pipe)

    from app.models.pipeline_run import PipelineRun
    run_id = uuid.uuid4()
    db_session.add(PipelineRun(
        id=run_id, pipeline_id=pipe.id, run_number=1,
        status="success", triggered_by="manual",
    ))
    db_session.add(PipelineTableRun(
        run_id=run_id, source_schema="public", source_table="t",
        sink_table="t", ordinal=0, status="success",
        rows_read=0, rows_written=0,
        bytes_read=0, bytes_written=0, duration_seconds=0,
    ))
    await db_session.commit()

    landed = await record_run_samples(
        pipeline_id=str(pipe.id),
        run_id=str(run_id),
        session_factory=factory,
    )
    assert landed == 0
    state = (
        await db_session.execute(
            select(BatchIngestState).where(
                BatchIngestState.source_slug == "zero_src",
            )
        )
    ).scalar_one_or_none()
    assert state is None  # never created


@pytest.mark.asyncio
async def test_record_run_samples_swallows_missing_pipeline(engine):
    """Diagnostic hook must never raise into the finalize path."""
    factory = async_sessionmaker(engine, expire_on_commit=False)
    landed = await record_run_samples(
        pipeline_id=str(uuid.uuid4()),  # doesn't exist
        run_id=str(uuid.uuid4()),
        session_factory=factory,
    )
    assert landed == 0
