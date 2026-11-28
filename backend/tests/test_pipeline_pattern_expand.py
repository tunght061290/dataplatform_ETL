"""Pipeline pattern/schema_all expand at trigger (D-033, Phase 3.6.1).

Scope:
- HTTP create lazy pipeline (source_selector mode='pattern'/'schema_all')
  KHÔNG cần root source_table / tables[]
- Trigger với cache rows match → expand đúng N + per-table pipeline_table_runs
- Trigger với cache rỗng → ValidationException
- Excludes loại trừ bảng đúng

KHÔNG hit source DB ở bất kỳ điểm nào — tất cả qua source_table_cache.
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Optional
from uuid import UUID

import pytest
import pytest_asyncio
from httpx import AsyncClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.exceptions import ValidationException
from app.core.security import encrypt_password
from app.integrations.dagster_client import DagsterClient
from app.models.catalog import SourceTableCache
from app.models.connection import Connection
from app.models.pipeline import Pipeline
from app.models.pipeline_table import PipelineTableRun
from app.models.user import User
from app.repositories.catalog_repository import SourceTableCacheRepository
from app.repositories.connection_repository import ConnectionRepository
from app.repositories.pipeline_repository import PipelineRepository
from app.repositories.pipeline_run_repository import PipelineRunRepository
from app.repositories.pipeline_table_repository import (
    PipelineTableRepository,
    PipelineTableRunRepository,
)
from app.services.pipeline_run_service import PipelineRunService


@pytest.fixture(autouse=True)
def _patch_dbt_root(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "DBT_PROJECT_DIR", str(tmp_path))
    # Trigger runs the physical-target ownership guard, which reads the
    # lakehouse catalog. Without this stub it read the live one, so the
    # outcome of these tests depended on what production held that day.
    from app.services import singlestore_target_guard

    async def empty_target_catalog(_names):
        return []

    monkeypatch.setattr(
        singlestore_target_guard, "existing_managed_tables", empty_target_catalog
    )


async def _admin_token(client: AsyncClient) -> str:
    res = await client.post(
        "/api/v1/auth/login",
        json={"username": "admin", "password": "Admin@123456"},
    )
    assert res.status_code == 200, res.text
    return res.json()["access_token"]


@pytest_asyncio.fixture
async def src_conn(db_session: AsyncSession, admin_user: User) -> Connection:
    ct, iv = encrypt_password("pattern_src_pwd")
    c = Connection(
        name="pattern_src_pg",
        slug="pattern_src_pg",
        db_type="postgresql",
        host="src",
        port=5432,
        database_name="sales",
        username="src_user",
        encrypted_password=ct,
        password_iv=iv,
        ssl_enabled=False,
        conn_timeout=10,
        max_pool_size=5,
        roles=["source"],
        created_by=admin_user.id,
        last_test_status="untested",
    )
    db_session.add(c)
    await db_session.commit()
    await db_session.refresh(c)
    return c


async def _seed_cache(
    db_session: AsyncSession,
    connection_id: UUID,
    *,
    schema: str,
    tables: list[str],
) -> None:
    now = datetime.now(timezone.utc)
    for t in tables:
        db_session.add(
            SourceTableCache(
                connection_id=connection_id,
                schema_name=schema,
                table_name=t,
                row_count_est=100,
                size_bytes_est=10_000,
                columns=[{"name": "id", "data_type": "int4", "nullable": False}],
                last_crawled_at=now,
            )
        )
    await db_session.commit()


class _MockDagster:
    def __init__(self) -> None:
        self.launch_calls: list[dict[str, Any]] = []

    async def launch_run(
        self, job_name: str, run_config: dict[str, Any], tags=None
    ) -> str:
        self.launch_calls.append(
            {"job_name": job_name, "run_config": run_config, "tags": tags}
        )
        return "dagster-pattern-001"

    async def get_run_logs(self, run_id: str, cursor: Optional[str] = None):
        return {"cursor": None, "events": []}

    async def aclose(self) -> None:
        return None


# ─── HTTP: create lazy pipeline ─────────────────────────────────────────
@pytest.mark.asyncio
async def test_create_pattern_pipeline_without_root_table(
    client: AsyncClient, admin_user: User, src_conn: Connection
):
    """Pipeline create với source_selector pattern → KHÔNG cần source_table/tables[]."""
    token = await _admin_token(client)
    payload = {
        "name": "fact_pattern_sync",
        "source_connection_id": str(src_conn.id),
        "sink_database": "datalake",
        "sink_schema": "raw",
        "sync_mode": "full_load",
        "batch_size": 5000,
        "parallelism": 2,
        "error_handling": "abort_job",
        "schedule_type": "manual",
        "retry_count": 3,
        "retry_interval_minutes": 5,
        "source_selector": {
            "mode": "pattern",
            "schema_name": "sales",
            "pattern": "fact_*",
        },
    }
    res = await client.post(
        "/api/v1/pipelines",
        headers={"Authorization": f"Bearer {token}"},
        json=payload,
    )
    assert res.status_code == 201, res.text
    body = res.json()
    assert body["status"] == "active"
    assert body["source_selector"]["mode"] == "pattern"
    assert body["source_selector"]["pattern"] == "fact_*"
    # Lazy → không persist tables; sink_table/source_table NULL trong response
    assert body["tables"] == []
    assert body.get("source_table") is None
    assert body.get("sink_table") is None


@pytest.mark.asyncio
async def test_create_pattern_pipeline_rejects_incremental(
    client: AsyncClient, admin_user: User, src_conn: Connection
):
    token = await _admin_token(client)
    payload = {
        "name": "incr_pattern_invalid",
        "source_connection_id": str(src_conn.id),
        "sink_database": "datalake",
        "sink_schema": "raw",
        "sync_mode": "incremental",
        "schedule_type": "manual",
        "source_selector": {
            "mode": "pattern",
            "schema_name": "sales",
            "pattern": "fact_*",
        },
    }
    res = await client.post(
        "/api/v1/pipelines",
        headers={"Authorization": f"Bearer {token}"},
        json=payload,
    )
    # Pydantic model_validator → 422
    assert res.status_code == 422, res.text


# ─── Service: pattern expand at trigger ─────────────────────────────────
@pytest.mark.asyncio
async def test_trigger_pattern_expands_from_cache(
    db_session: AsyncSession, admin_user: User, src_conn: Connection
):
    """Seed 5 bảng cache (3 match 'fact_*' + 2 dim) → trigger lazy pipeline →
    pipeline_table_runs có đúng 3 rows từ expansion."""
    await _seed_cache(
        db_session,
        src_conn.id,
        schema="sales",
        tables=["fact_orders", "fact_payments", "fact_returns", "dim_customer", "dim_product"],
    )

    pipe = Pipeline(
        name="pattern_active_pipe",
        source_connection_id=src_conn.id,
        sink_database="datalake",
        sink_schema="raw",
        sync_mode="full_load",
        status="active",
        source_table=None,
        sink_table=None,
        seatunnel_job_config=None,
        source_selector={
            "mode": "pattern",
            "schema_name": "sales",
            "pattern": "fact_*",
        },
        created_by=admin_user.id,
    )
    db_session.add(pipe)
    await db_session.commit()
    await db_session.refresh(pipe)

    mock = _MockDagster()
    svc = PipelineRunService(
        PipelineRunRepository(db_session),
        PipelineRepository(db_session),
        ConnectionRepository(db_session),
        dagster=mock,
        table_repo=PipelineTableRepository(db_session),
        table_run_repo=PipelineTableRunRepository(db_session),
        cache_repo=SourceTableCacheRepository(db_session),
    )

    run = await svc.trigger(pipe.id, admin_user.id, reason="pattern-smoke")
    assert run.dagster_run_id == "dagster-pattern-001"
    assert run.total_tables == 3
    assert run.tables_succeeded == 0
    assert run.tables_failed == 0

    # Pipeline_table_runs có 3 rows, đúng fact_* tables
    rows = (
        await db_session.execute(
            select(PipelineTableRun).where(PipelineTableRun.run_id == run.id)
        )
    ).scalars().all()
    assert len(rows) == 3
    names = sorted([r.source_table for r in rows])
    assert names == ["fact_orders", "fact_payments", "fact_returns"]
    # Lazy → pipeline_table_id NULL (không có pipeline_tables persisted)
    assert all(r.pipeline_table_id is None for r in rows)
    # Pattern expansion must name tables the same way `PipelineService.create`
    # does, or the same deployment produces two naming schemes depending on
    # how the operator selected the tables. Since 2026-09-26 both deployments
    # use `<PREFIX>_<SCHEMA>_<TABLE>` UPPERCASE.
    assert all(
        r.sink_table == f"PATTERN_SRC_PG_SALES_{r.source_table.upper()}" for r in rows
    )

    # The run config Dagster stores keeps the password placeholder: the op
    # resolves it in memory at submit time (pipeline_secrets).
    rc = mock.launch_calls[0]["run_config"]
    cfg = rc["ops"]["ingest_pipeline"]["config"]["seatunnel_config"]
    assert "${SOURCE_PASSWORD}" in cfg
    # Có 3 source/sink elements trong HOCON
    assert cfg.count('"src_t0"') >= 1
    assert cfg.count('"src_t2"') >= 1


@pytest.mark.asyncio
async def test_trigger_pattern_empty_cache_raises(
    db_session: AsyncSession, admin_user: User, src_conn: Connection
):
    """Cache không có bảng match → ValidationException, KHÔNG launch Dagster."""
    pipe = Pipeline(
        name="pattern_empty_pipe",
        source_connection_id=src_conn.id,
        sink_database="datalake",
        sink_schema="raw",
        sync_mode="full_load",
        status="active",
        source_selector={
            "mode": "pattern",
            "schema_name": "sales",
            "pattern": "fact_*",
        },
        created_by=admin_user.id,
    )
    db_session.add(pipe)
    await db_session.commit()

    mock = _MockDagster()
    svc = PipelineRunService(
        PipelineRunRepository(db_session),
        PipelineRepository(db_session),
        ConnectionRepository(db_session),
        dagster=mock,
        table_repo=PipelineTableRepository(db_session),
        table_run_repo=PipelineTableRunRepository(db_session),
        cache_repo=SourceTableCacheRepository(db_session),
    )

    with pytest.raises(ValidationException):
        await svc.trigger(pipe.id, admin_user.id)
    assert mock.launch_calls == []


@pytest.mark.asyncio
async def test_trigger_schema_all_expands_all_tables(
    db_session: AsyncSession, admin_user: User, src_conn: Connection
):
    await _seed_cache(
        db_session,
        src_conn.id,
        schema="dwh",
        tables=["a", "b", "c", "d"],
    )

    pipe = Pipeline(
        name="schema_all_pipe",
        source_connection_id=src_conn.id,
        sink_database="datalake",
        sink_schema="raw",
        sync_mode="full_load",
        status="active",
        source_selector={"mode": "schema_all", "schema_name": "dwh"},
        created_by=admin_user.id,
    )
    db_session.add(pipe)
    await db_session.commit()
    await db_session.refresh(pipe)

    mock = _MockDagster()
    svc = PipelineRunService(
        PipelineRunRepository(db_session),
        PipelineRepository(db_session),
        ConnectionRepository(db_session),
        dagster=mock,
        table_repo=PipelineTableRepository(db_session),
        table_run_repo=PipelineTableRunRepository(db_session),
        cache_repo=SourceTableCacheRepository(db_session),
    )

    run = await svc.trigger(pipe.id, admin_user.id)
    assert run.total_tables == 4


@pytest.mark.asyncio
async def test_trigger_pattern_with_exclude(
    db_session: AsyncSession, admin_user: User, src_conn: Connection
):
    await _seed_cache(
        db_session,
        src_conn.id,
        schema="rpt",
        tables=["fact_a", "fact_b", "fact_tmp", "fact_staging"],
    )

    pipe = Pipeline(
        name="pattern_exclude_pipe",
        source_connection_id=src_conn.id,
        sink_database="datalake",
        sink_schema="raw",
        sync_mode="full_load",
        status="active",
        source_selector={
            "mode": "pattern",
            "schema_name": "rpt",
            "pattern": "fact_*",
            "exclude": ["fact_tmp", "fact_staging"],
        },
        created_by=admin_user.id,
    )
    db_session.add(pipe)
    await db_session.commit()
    await db_session.refresh(pipe)

    mock = _MockDagster()
    svc = PipelineRunService(
        PipelineRunRepository(db_session),
        PipelineRepository(db_session),
        ConnectionRepository(db_session),
        dagster=mock,
        table_repo=PipelineTableRepository(db_session),
        table_run_repo=PipelineTableRunRepository(db_session),
        cache_repo=SourceTableCacheRepository(db_session),
    )

    run = await svc.trigger(pipe.id, admin_user.id)
    assert run.total_tables == 2

    rows = (
        await db_session.execute(
            select(PipelineTableRun).where(PipelineTableRun.run_id == run.id)
        )
    ).scalars().all()
    names = sorted([r.source_table for r in rows])
    assert names == ["fact_a", "fact_b"]


@pytest.mark.asyncio
async def test_pattern_expansion_applies_the_native_convention_on_singlestore(
    db_session: AsyncSession, admin_user: User, src_conn: Connection, monkeypatch
):
    """Both deployments expand a pattern to `<PREFIX>_<SCHEMA>_<TABLE>` UPPERCASE.

    Pinned on both sides so the two paths cannot diverge again: the Lake used
    to keep the lower-case source name, which a user typing the Oracle name
    could not find on a case-sensitive StarRocks catalog.
    """
    from app.core.config import settings

    await _seed_cache(
        db_session,
        src_conn.id,
        schema="sales",
        tables=["fact_orders", "fact_payments"],
    )
    pipe = Pipeline(
        name="pattern_native_pipe",
        source_connection_id=src_conn.id,
        sink_database="raw",
        sink_schema="raw",
        sync_mode="full_load",
        status="active",
        source_table=None,
        sink_table=None,
        source_selector={
            "mode": "pattern",
            "schema_name": "sales",
            "pattern": "fact_*",
        },
        created_by=admin_user.id,
    )
    db_session.add(pipe)
    await db_session.commit()
    await db_session.refresh(pipe)

    svc = PipelineRunService(
        PipelineRunRepository(db_session),
        PipelineRepository(db_session),
        ConnectionRepository(db_session),
        dagster=_MockDagster(),
        table_repo=PipelineTableRepository(db_session),
        table_run_repo=PipelineTableRunRepository(db_session),
        cache_repo=SourceTableCacheRepository(db_session),
    )

    prefix = (src_conn.sink_table_prefix or src_conn.slug).upper()
    lake_tables = await svc._expand_selector(pipe, pipe.source_selector)
    assert sorted(t.sink_table for t in lake_tables) == [
        f"{prefix}_SALES_FACT_ORDERS",
        f"{prefix}_SALES_FACT_PAYMENTS",
    ]

    monkeypatch.setattr(settings, "DATALAKE_DIALECT", "singlestore")
    native_tables = await svc._expand_selector(pipe, pipe.source_selector)
    assert sorted(t.sink_table for t in native_tables) == [
        f"{prefix}_SALES_FACT_ORDERS",
        f"{prefix}_SALES_FACT_PAYMENTS",
    ]
