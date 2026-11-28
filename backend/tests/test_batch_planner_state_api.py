"""HTTP tests for /api/v1/batch/planner-state observability endpoints."""
from __future__ import annotations

import pytest
from httpx import AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import hash_password
from app.models.ingest_throughput import BatchIngestState
from app.models.user import User


async def _login(client: AsyncClient, username: str, password: str) -> str:
    res = await client.post(
        "/api/v1/auth/login", json={"username": username, "password": password}
    )
    assert res.status_code == 200, res.text
    return res.json()["access_token"]


@pytest.fixture
async def planner_admin(db_session: AsyncSession):
    u = User(
        username="planner_admin",
        email="planner_admin@example.com",
        full_name="Planner Admin",
        hashed_password=hash_password("Admin@123456"),
        roles=["admin"],
        is_active=True,
    )
    db_session.add(u)
    await db_session.commit()
    return u


@pytest.mark.asyncio
async def test_list_planner_state_empty_when_no_samples(
    client: AsyncClient, planner_admin: User,
):
    token = await _login(client, "planner_admin", "Admin@123456")
    res = await client.get(
        "/api/v1/batch/planner-state",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res.status_code == 200
    assert isinstance(res.json(), list)


@pytest.mark.asyncio
async def test_list_planner_state_returns_rows_after_seed(
    client: AsyncClient, planner_admin: User, db_session: AsyncSession,
):
    # Filter to a slug unique to this test so residual rows from prior
    # tests can't inflate the count.
    from sqlalchemy import delete
    await db_session.execute(
        delete(BatchIngestState).where(
            BatchIngestState.source_slug == "seed_test_slug",
        )
    )
    await db_session.commit()

    db_session.add_all([
        BatchIngestState(
            source_slug="seed_test_slug", source_schema="public", source_table="a",
            ewma_bytes_per_sec=100_000.0, current_dop=2, sample_count=5,
            lifetime_bytes=500_000, lifetime_rows=1_000,
        ),
        BatchIngestState(
            source_slug="seed_test_slug", source_schema="public", source_table="b",
            ewma_bytes_per_sec=200_000.0, current_dop=4, sample_count=10,
            lifetime_bytes=2_000_000, lifetime_rows=5_000,
        ),
    ])
    await db_session.commit()

    token = await _login(client, "planner_admin", "Admin@123456")
    res = await client.get(
        "/api/v1/batch/planner-state?source_slug=seed_test_slug",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res.status_code == 200
    rows = res.json()
    assert len(rows) == 2
    tables = {r["source_table"] for r in rows}
    assert tables == {"a", "b"}


@pytest.mark.asyncio
async def test_planner_state_filters_by_source_slug(
    client: AsyncClient, planner_admin: User, db_session: AsyncSession,
):
    db_session.add_all([
        BatchIngestState(
            source_slug="pg1", source_schema="s", source_table="x",
            ewma_bytes_per_sec=1.0, current_dop=1, sample_count=1,
        ),
        BatchIngestState(
            source_slug="oracle_bidata", source_schema="s", source_table="y",
            ewma_bytes_per_sec=2.0, current_dop=2, sample_count=1,
        ),
    ])
    await db_session.commit()

    token = await _login(client, "planner_admin", "Admin@123456")
    res = await client.get(
        "/api/v1/batch/planner-state?source_slug=oracle_bidata",
        headers={"Authorization": f"Bearer {token}"},
    )
    rows = res.json()
    assert len(rows) == 1
    assert rows[0]["source_slug"] == "oracle_bidata"


@pytest.mark.asyncio
async def test_planner_summary_aggregates_correctly(
    client: AsyncClient, planner_admin: User, db_session: AsyncSession,
):
    # Purge any state from prior tests — conftest doesn't truncate
    # batch_ingest_state, and the summary aggregates across rows so a
    # residual row from another test would poison our expectations.
    from sqlalchemy import delete
    await db_session.execute(delete(BatchIngestState))
    await db_session.commit()

    db_session.add_all([
        BatchIngestState(
            source_slug="pg1", source_schema="s", source_table="a",
            ewma_bytes_per_sec=1.0, current_dop=2, sample_count=5,
            lifetime_bytes=500,
        ),
        BatchIngestState(
            source_slug="pg1", source_schema="s", source_table="b",
            ewma_bytes_per_sec=1.0, current_dop=2, sample_count=7,
            lifetime_bytes=700,
        ),
        BatchIngestState(
            source_slug="pg1", source_schema="s", source_table="c",
            ewma_bytes_per_sec=1.0, current_dop=4, sample_count=3,
            lifetime_bytes=300,
        ),
    ])
    await db_session.commit()

    token = await _login(client, "planner_admin", "Admin@123456")
    res = await client.get(
        "/api/v1/batch/planner-state/summary",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res.status_code == 200
    body = res.json()
    assert body["total_tables"] == 3
    assert body["total_samples"] == 15
    assert body["total_bytes_observed"] == 1500
    assert body["dop_histogram"] == {"2": 2, "4": 1}


@pytest.mark.asyncio
async def test_planner_state_requires_admin_role(client: AsyncClient, db_session: AsyncSession):
    non_admin = User(
        username="viewer_only",
        email="viewer@example.com",
        full_name="Viewer",
        hashed_password=hash_password("Admin@123456"),
        roles=["viewer"],
        is_active=True,
    )
    db_session.add(non_admin)
    await db_session.commit()

    token = await _login(client, "viewer_only", "Admin@123456")
    res = await client.get(
        "/api/v1/batch/planner-state",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert res.status_code == 403
