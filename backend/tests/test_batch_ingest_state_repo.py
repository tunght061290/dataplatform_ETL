"""Integration test for BatchIngestStateRepository.

Exercises the on-conflict upsert path — critical because two concurrent
finalisers can race on the same source table row when a pipeline runs
parallel table jobs.
"""
from __future__ import annotations

import pytest

from app.models.ingest_throughput import BatchIngestState
from app.repositories.batch_ingest_state_repository import (
    BatchIngestStateRepository,
)


@pytest.mark.asyncio
async def test_upsert_creates_row_on_first_call(db_session):
    repo = BatchIngestStateRepository(db_session)
    await repo.upsert_throughput(
        source_slug="src_pg",
        source_schema="public",
        source_table="orders",
        new_ewma_bytes_per_sec=1_500_000.0,
        new_ewma_avg_row_width=210.0,
        observed_bytes=15_000_000,
        observed_rows=100_000,
    )
    await db_session.commit()

    row = await repo.get(
        source_slug="src_pg",
        source_schema="public",
        source_table="orders",
    )
    assert row is not None
    assert row.ewma_bytes_per_sec == pytest.approx(1_500_000.0)
    assert row.ewma_avg_row_width == pytest.approx(210.0)
    assert row.lifetime_bytes == 15_000_000
    assert row.lifetime_rows == 100_000
    assert row.sample_count == 1
    # DOP defaults
    assert row.current_dop == 1
    assert row.healthy_samples == 0


@pytest.mark.asyncio
async def test_upsert_updates_ewma_and_increments_lifetime(db_session):
    repo = BatchIngestStateRepository(db_session)
    # First sample.
    await repo.upsert_throughput(
        source_slug="src_pg",
        source_schema="public",
        source_table="events",
        new_ewma_bytes_per_sec=1_000_000.0,
        new_ewma_avg_row_width=100.0,
        observed_bytes=1_000_000,
        observed_rows=10_000,
    )
    await db_session.commit()

    # Second sample — planner already re-computed EWMA and passes the
    # new value in.
    await repo.upsert_throughput(
        source_slug="src_pg",
        source_schema="public",
        source_table="events",
        new_ewma_bytes_per_sec=1_300_000.0,
        new_ewma_avg_row_width=110.0,
        observed_bytes=2_000_000,
        observed_rows=20_000,
    )
    await db_session.commit()

    row = await repo.get(
        source_slug="src_pg",
        source_schema="public",
        source_table="events",
    )
    assert row.ewma_bytes_per_sec == pytest.approx(1_300_000.0)
    assert row.ewma_avg_row_width == pytest.approx(110.0)
    assert row.lifetime_bytes == 3_000_000
    assert row.lifetime_rows == 30_000
    assert row.sample_count == 2


@pytest.mark.asyncio
async def test_update_dop_raises_when_row_missing(db_session):
    repo = BatchIngestStateRepository(db_session)
    with pytest.raises(ValueError, match="row missing"):
        await repo.update_dop(
            source_slug="nope",
            source_schema="nope",
            source_table="nope",
            new_dop=2,
            healthy_samples=0,
            last_gain_pct=None,
        )


@pytest.mark.asyncio
async def test_update_dop_persists_controller_fields(db_session):
    repo = BatchIngestStateRepository(db_session)
    await repo.upsert_throughput(
        source_slug="src_pg",
        source_schema="public",
        source_table="ledger",
        new_ewma_bytes_per_sec=800_000.0,
        new_ewma_avg_row_width=180.0,
        observed_bytes=800_000,
        observed_rows=4_000,
    )
    await db_session.commit()

    await repo.update_dop(
        source_slug="src_pg",
        source_schema="public",
        source_table="ledger",
        new_dop=2,
        healthy_samples=1,
        last_gain_pct=25.0,
    )
    await db_session.commit()

    row = await repo.get(
        source_slug="src_pg",
        source_schema="public",
        source_table="ledger",
    )
    assert row.current_dop == 2
    assert row.healthy_samples == 1
    assert row.last_gain_pct == pytest.approx(25.0)


@pytest.mark.asyncio
async def test_get_returns_none_for_missing_row(db_session):
    repo = BatchIngestStateRepository(db_session)
    row = await repo.get(
        source_slug="missing",
        source_schema="s",
        source_table="t",
    )
    assert row is None


@pytest.mark.asyncio
async def test_distinct_source_tables_get_distinct_rows(db_session):
    """Composite uniqueness key — two tables on the same source must
    NOT collide even if slug + schema match."""
    repo = BatchIngestStateRepository(db_session)
    await repo.upsert_throughput(
        source_slug="src_pg", source_schema="public", source_table="a",
        new_ewma_bytes_per_sec=100.0, new_ewma_avg_row_width=10.0,
        observed_bytes=100, observed_rows=10,
    )
    await repo.upsert_throughput(
        source_slug="src_pg", source_schema="public", source_table="b",
        new_ewma_bytes_per_sec=200.0, new_ewma_avg_row_width=20.0,
        observed_bytes=200, observed_rows=20,
    )
    await db_session.commit()

    a = await repo.get(source_slug="src_pg", source_schema="public", source_table="a")
    b = await repo.get(source_slug="src_pg", source_schema="public", source_table="b")
    assert a.ewma_bytes_per_sec == 100.0
    assert b.ewma_bytes_per_sec == 200.0
    assert a.id != b.id
