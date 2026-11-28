"""Oracle views in the source catalog (13/10/2026) — cache + crawl job.

The cache must say which rows are views (picker label, CDC filter), keep
looked-up views when the crawl does not list views, and the first crawl that
lists a source's views (BSS 9,083) must not announce them as new tables.
"""
from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone

import pytest
import pytest_asyncio
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.catalog import CatalogCrawlRun, SourceTableCache
from app.models.connection import Connection
from app.repositories.catalog_repository import SourceTableCacheRepository

DDL = datetime(2026, 10, 12, 22, 29, 19, tzinfo=timezone.utc)


@pytest_asyncio.fixture
async def ora_conn(db_session: AsyncSession) -> Connection:
    c = Connection(
        id=uuid.uuid4(),
        name=f"ora-views-{uuid.uuid4().hex[:8]}", slug=f"ora-views-{uuid.uuid4().hex[:8]}",
        db_type="oracle", host="h", port=1521, database_name="PDB", username="u",
        encrypted_password=b"\x00", password_iv=b"\x00", ssl_enabled=False,
        conn_timeout=30, max_pool_size=10,
        crawl_filter={"schema_includes": ["QLSC"], "include_views": True},
    )
    conn_id = c.id
    db_session.add(c)
    await db_session.commit()
    await db_session.refresh(c)
    yield c
    await db_session.rollback()
    await db_session.execute(text("DELETE FROM connections WHERE id = :id"), {"id": str(conn_id)})
    await db_session.commit()


def _view(name: str, oid: int = 7) -> dict:
    return {
        "schema_name": "QLSC", "table_name": name, "object_type": "VIEW",
        "row_count_est": None, "size_bytes_est": None, "last_ddl_at": DDL,
        "source_object_id": oid, "source_object_status": "VALID",
        "columns": [{"name": "MA_SC", "data_type": "VARCHAR2(20)", "nullable": False}],
        "oracle_partition_metadata_loaded": True, "partition_strategy": "", "partition_count": 0,
    }


def _table(name: str) -> dict:
    return {
        "schema_name": "QLSC", "table_name": name, "row_count_est": 10,
        "size_bytes_est": 8192, "last_ddl_at": DDL,
        "columns": [{"name": "ID", "data_type": "NUMBER(10,0)", "nullable": False}],
    }


async def _row(db: AsyncSession, conn_id, name: str) -> SourceTableCache:
    return (await db.execute(select(SourceTableCache).where(
        SourceTableCache.connection_id == conn_id, SourceTableCache.table_name == name,
    ).execution_options(populate_existing=True))).scalar_one()


@pytest.mark.asyncio
async def test_cache_records_views_and_filters_by_type(db_session, ora_conn):
    repo = SourceTableCacheRepository(db_session)
    await repo.upsert_batch(ora_conn.id, [_view("V_BC_SUCO_CSHT"), _table("SUCO")])
    await db_session.commit()

    view = await _row(db_session, ora_conn.id, "V_BC_SUCO_CSHT")
    assert (view.object_type, view.source_object_id, view.row_count_est) == ("VIEW", 7, None)
    assert (await _row(db_session, ora_conn.id, "SUCO")).object_type == "TABLE"
    tables, total = await repo.list_paginated(ora_conn.id, object_type="TABLE")
    assert [t.table_name for t in tables] == ["SUCO"] and total == 1
    assert await repo.count_views(ora_conn.id) == 1


@pytest.mark.asyncio
async def test_a_table_crawl_keeps_the_object_token_the_drift_guard_wrote(db_session, ora_conn):
    repo = SourceTableCacheRepository(db_session)
    await repo.upsert_batch(ora_conn.id, [{**_table("SUCO"), "source_object_id": 99,
                                          "source_object_status": "VALID"}])
    changed = _table("SUCO")
    changed["columns"] = changed["columns"] + [{"name": "NEW", "data_type": "DATE"}]
    await repo.upsert_batch(ora_conn.id, [changed])
    await repo.touch_pairs_with_stats(ora_conn.id, [_table("SUCO")])
    await db_session.commit()

    row = await _row(db_session, ora_conn.id, "SUCO")
    assert (row.source_object_id, row.source_object_status) == (99, "VALID")


@pytest.mark.asyncio
async def test_touch_marks_a_cached_view_and_its_status(db_session, ora_conn):
    repo = SourceTableCacheRepository(db_session)
    # Rows the drift guard cached before migration 116 say TABLE.
    await repo.upsert_batch(ora_conn.id, [{**_view("V_OLD"), "object_type": "TABLE"}])
    await repo.touch_pairs_with_stats(ora_conn.id, [{
        **_view("V_OLD"), "source_object_status": "INVALID", "last_ddl_at": None,
    }])
    await db_session.commit()

    row = await _row(db_session, ora_conn.id, "V_OLD")
    assert (row.object_type, row.source_object_status, row.last_ddl_at) == ("VIEW", "INVALID", None)
    assert row.columns[0]["name"] == "MA_SC"


@pytest.mark.asyncio
async def test_delete_stale_keeps_views_when_the_crawl_did_not_list_views(db_session, ora_conn):
    repo = SourceTableCacheRepository(db_session)
    await repo.upsert_batch(ora_conn.id, [_view("V_LOOKED_UP"), _table("DROPPED")])
    await db_session.commit()
    later = datetime.now(timezone.utc) + timedelta(seconds=5)

    removed = await repo.delete_stale(ora_conn.id, before=later, only_schemas=["QLSC"],
                                      keep_views=True)
    await db_session.commit()

    assert removed == 1
    assert await repo.count_views(ora_conn.id) == 1
    assert await repo.delete_stale(ora_conn.id, before=later, only_schemas=["QLSC"]) == 1


async def _run_crawl(db_session, conn, monkeypatch, batches, notified):
    from app.services import catalog_service as cs_mod

    async def fake_crawl(_conn, *, existing_ddl_map=None, index_scope=None):
        for item in batches:
            yield item

    async def spy(*_a, **kw):
        notified.append(kw)

    monkeypatch.setattr(cs_mod, "crawl_source", fake_crawl)
    monkeypatch.setattr(cs_mod, "_emit_new_tables_notification", spy)
    run = CatalogCrawlRun(connection_id=conn.id, status="pending", trigger_source="manual")
    db_session.add(run)
    await db_session.commit()
    await db_session.refresh(run)
    return await cs_mod.run_crawl_job(session=db_session, connection_id=conn.id,
                                      crawl_run_id=run.id)


@pytest.mark.asyncio
async def test_first_view_crawl_is_a_baseline_then_new_views_are_announced(
    db_session, ora_conn, monkeypatch,
):
    notified: list = []
    await SourceTableCacheRepository(db_session).upsert_batch(ora_conn.id, [_table("SUCO")])
    await db_session.commit()
    views = [_view(f"V_{i}", i) for i in range(30)]

    result = await _run_crawl(db_session, ora_conn, monkeypatch,
                              [(views + [_table("SUCO")], 0, [], ["QLSC"])], notified)

    assert result["new_tables"] == [] and notified == []

    result = await _run_crawl(
        db_session, ora_conn, monkeypatch,
        [(views + [_view("V_BC_SUCO_CSHT", 99), _table("SUCO")], 0, [], ["QLSC"])], notified,
    )

    assert result["new_tables"] == ["QLSC.V_BC_SUCO_CSHT"]
    assert ("QLSC", "V_BC_SUCO_CSHT") in notified[0]["view_pairs"]
