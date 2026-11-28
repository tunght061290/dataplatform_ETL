"""Integration tests cho SourceTableCacheRepository.upsert_batch — Mức 1.

Mục tiêu: kiểm tra contract mới của upsert_batch:
1. Lần đầu thấy bảng → upsert, KHÔNG ghi vào `changes` (là first capture).
2. Lần 2 cùng fingerprint → chỉ bump last_crawled_at, KHÔNG ghi vào changes.
3. Lần 2 fingerprint khác → ghi đè columns + fingerprint mới + ghi diff.
4. Legacy row (fingerprint NULL trước upgrade) → `is_first_capture=True` để
   service suppress notification.

KHÔNG test wire-up notification — đó là responsibility của catalog_service
(integration nặng hơn, cần Dagster setup).
"""
from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone

import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.catalog import SourceTableCache
from app.models.connection import Connection
from app.repositories.catalog_repository import (
    SourceTableCacheRepository,
)


# ───────────────────────── Fixtures ───────────────────────────────────────


@pytest_asyncio.fixture
async def conn_row(db_session: AsyncSession) -> Connection:
    """Tạo 1 connection tối thiểu để gắn FK. Dùng tên unique để không clash
    nếu test khác cũng tạo connection."""
    c = Connection(
        name=f"test-cat-{uuid.uuid4().hex[:8]}",
        slug=f"test-cat-{uuid.uuid4().hex[:8]}",
        db_type="postgresql",
        host="localhost",
        port=5432,
        database_name="x",
        username="x",
        encrypted_password=b"\x00",
        password_iv=b"\x00",
        ssl_enabled=False,
        conn_timeout=30,
        max_pool_size=10,
    )
    db_session.add(c)
    await db_session.commit()
    await db_session.refresh(c)
    yield c
    # Cleanup — CASCADE sẽ wipe source_table_cache liên quan.
    await db_session.execute(
        text("DELETE FROM connections WHERE id = :id"), {"id": str(c.id)}
    )
    await db_session.commit()


# ───────────────────────── Tests ──────────────────────────────────────────


@pytest.mark.asyncio
async def test_first_insert_no_change_record(
    db_session: AsyncSession, conn_row: Connection
) -> None:
    repo = SourceTableCacheRepository(db_session)
    res = await repo.upsert_batch(
        conn_row.id,
        [
            {
                "schema_name": "public",
                "table_name": "orders",
                "row_count_est": 100,
                "size_bytes_est": 1024,
                "columns": [
                    {"name": "id", "data_type": "INT", "nullable": False,
                     "is_primary_key": True},
                ],
            }
        ],
    )
    await db_session.commit()
    assert res.upserted == 1
    # Lần đầu thấy bảng → KHÔNG có change record (đã có notification new_tables)
    assert res.changes == []

    # Verify fingerprint đã được ghi.
    row = (
        await db_session.execute(
            text(
                "SELECT schema_fingerprint FROM source_table_cache "
                "WHERE connection_id = :cid AND table_name = 'orders'"
            ),
            {"cid": str(conn_row.id)},
        )
    ).first()
    assert row is not None and row[0] is not None and len(row[0]) == 64


@pytest.mark.asyncio
async def test_same_fingerprint_skips_change_record(
    db_session: AsyncSession, conn_row: Connection
) -> None:
    repo = SourceTableCacheRepository(db_session)
    payload = [
        {
            "schema_name": "public",
            "table_name": "orders",
            "row_count_est": 100,
            "size_bytes_est": 1024,
            "columns": [
                {"name": "id", "data_type": "INT", "nullable": False,
                 "is_primary_key": True},
            ],
        }
    ]
    await repo.upsert_batch(conn_row.id, payload)
    await db_session.commit()

    # Crawl lại — fingerprint vẫn khớp, không có change.
    res2 = await repo.upsert_batch(conn_row.id, payload)
    await db_session.commit()
    assert res2.upserted == 1  # vẫn đếm vào upserted (touch_only path)
    assert res2.changes == []


@pytest.mark.asyncio
async def test_type_change_emits_change_record(
    db_session: AsyncSession, conn_row: Connection
) -> None:
    repo = SourceTableCacheRepository(db_session)
    # Lần 1.
    await repo.upsert_batch(
        conn_row.id,
        [
            {
                "schema_name": "public",
                "table_name": "users",
                "columns": [
                    {"name": "phone", "data_type": "VARCHAR(50)",
                     "nullable": True, "is_primary_key": False},
                ],
            }
        ],
    )
    await db_session.commit()

    # Lần 2: narrow type.
    res = await repo.upsert_batch(
        conn_row.id,
        [
            {
                "schema_name": "public",
                "table_name": "users",
                "columns": [
                    {"name": "phone", "data_type": "VARCHAR(20)",
                     "nullable": True, "is_primary_key": False},
                ],
            }
        ],
    )
    await db_session.commit()
    assert len(res.changes) == 1
    ch = res.changes[0]
    assert ch.schema_name == "public" and ch.table_name == "users"
    assert ch.is_first_capture is False
    assert len(ch.diff["modified"]) == 1
    assert ch.diff["modified"][0]["new"]["data_type"] == "VARCHAR(20)"


@pytest.mark.asyncio
async def test_add_and_remove_columns_in_one_diff(
    db_session: AsyncSession, conn_row: Connection
) -> None:
    repo = SourceTableCacheRepository(db_session)
    await repo.upsert_batch(
        conn_row.id,
        [
            {
                "schema_name": "public",
                "table_name": "accounts",
                "columns": [
                    {"name": "id", "data_type": "INT"},
                    {"name": "legacy_flag", "data_type": "CHAR(1)"},
                ],
            }
        ],
    )
    await db_session.commit()

    res = await repo.upsert_batch(
        conn_row.id,
        [
            {
                "schema_name": "public",
                "table_name": "accounts",
                "columns": [
                    {"name": "id", "data_type": "INT"},
                    {"name": "email", "data_type": "VARCHAR(255)"},
                ],
            }
        ],
    )
    await db_session.commit()
    assert len(res.changes) == 1
    ch = res.changes[0]
    assert [c["name"] for c in ch.diff["added"]] == ["email"]
    assert [c["name"] for c in ch.diff["removed"]] == ["legacy_flag"]


@pytest.mark.asyncio
async def test_legacy_row_first_capture_flag(
    db_session: AsyncSession, conn_row: Connection
) -> None:
    """Row có sẵn trước migration (schema_fingerprint = NULL) → lần crawl
    đầu sau khi upgrade phải đánh `is_first_capture=True` để service KHÔNG
    emit notification (chưa có baseline để so)."""
    # Insert row "legacy" tay — fingerprint NULL, columns đã có sẵn.
    now = datetime.now(timezone.utc) - timedelta(days=1)
    await db_session.execute(
        text(
            """
            INSERT INTO source_table_cache
                (id, connection_id, schema_name, table_name,
                 row_count_est, size_bytes_est, columns,
                 schema_fingerprint, last_crawled_at, created_at)
            VALUES
                (gen_random_uuid(), :cid, 'public', 'legacy_tbl',
                 0, 0, CAST(:cols AS jsonb), NULL, :t, :t)
            """
        ),
        {
            "cid": str(conn_row.id),
            "cols": '[{"name":"a","data_type":"INT","nullable":false,"is_primary_key":false}]',
            "t": now,
        },
    )
    await db_session.commit()

    repo = SourceTableCacheRepository(db_session)
    # Lần crawl mới với columns KHÁC → diff sẽ KHÔNG rỗng, nhưng phải đánh
    # is_first_capture=True nên service suppress notification.
    res = await repo.upsert_batch(
        conn_row.id,
        [
            {
                "schema_name": "public",
                "table_name": "legacy_tbl",
                "columns": [
                    {"name": "a", "data_type": "INT", "nullable": False,
                     "is_primary_key": False},
                    {"name": "b", "data_type": "TEXT"},
                ],
            }
        ],
    )
    await db_session.commit()
    assert len(res.changes) == 1
    assert res.changes[0].is_first_capture is True


@pytest.mark.asyncio
async def test_duplicate_keys_in_batch_dont_crash(
    db_session: AsyncSession, conn_row: Connection
) -> None:
    """[AUDIT 2026-06-04] Crawler hiện tại không emit trùng, nhưng defensive
    dedup phải đảm bảo pg_insert ON CONFLICT DO UPDATE không raise 'cannot
    affect row a second time' nếu lỡ có. Giữ occurrence cuối."""
    repo = SourceTableCacheRepository(db_session)
    res = await repo.upsert_batch(
        conn_row.id,
        [
            {
                "schema_name": "public",
                "table_name": "dup_tbl",
                "columns": [{"name": "v1", "data_type": "INT"}],
            },
            {
                "schema_name": "public",
                "table_name": "dup_tbl",
                "columns": [{"name": "v2", "data_type": "INT"}],
            },
        ],
    )
    await db_session.commit()
    assert res.upserted == 1
    row = (
        await db_session.execute(
            text(
                "SELECT columns FROM source_table_cache "
                "WHERE connection_id = :cid AND table_name = 'dup_tbl'"
            ),
            {"cid": str(conn_row.id)},
        )
    ).scalar_one()
    # Phải giữ occurrence cuối — column 'v2'.
    assert row[0]["name"] == "v2"


@pytest.mark.asyncio
async def test_touch_only_updates_last_crawled_at(
    db_session: AsyncSession, conn_row: Connection
) -> None:
    """Quan trọng: fingerprint khớp vẫn phải bump last_crawled_at, nếu không
    delete_stale (run.started_at) sẽ xóa nhầm bảng vẫn tồn tại ở nguồn."""
    repo = SourceTableCacheRepository(db_session)
    payload = [
        {
            "schema_name": "public",
            "table_name": "stable_tbl",
            "columns": [{"name": "id", "data_type": "INT"}],
        }
    ]
    await repo.upsert_batch(conn_row.id, payload)
    await db_session.commit()

    t1 = (
        await db_session.execute(
            text(
                "SELECT last_crawled_at FROM source_table_cache "
                "WHERE connection_id = :cid AND table_name = 'stable_tbl'"
            ),
            {"cid": str(conn_row.id)},
        )
    ).scalar_one()

    # Crawl lại với cùng fingerprint sau 1ms — last_crawled_at phải tăng.
    import asyncio
    await asyncio.sleep(0.01)
    await repo.upsert_batch(conn_row.id, payload)
    await db_session.commit()

    t2 = (
        await db_session.execute(
            text(
                "SELECT last_crawled_at FROM source_table_cache "
                "WHERE connection_id = :cid AND table_name = 'stable_tbl'"
            ),
            {"cid": str(conn_row.id)},
        )
    ).scalar_one()
    assert t2 > t1


# ───── Incremental crawl (085 — last_ddl_at) ──────────────────────────────


@pytest.mark.asyncio
async def test_upsert_writes_last_ddl_baseline_on_touch(
    db_session: AsyncSession, conn_row: Connection
) -> None:
    """First crawl sau migration: cache có row (legacy last_ddl_at=NULL),
    columns không đổi → đi touch path. PHẢI ghi last_ddl_at để lập baseline,
    nếu không probe lần sau luôn mismatch → full-fetch loop vô hạn."""
    repo = SourceTableCacheRepository(db_session)
    ddl = datetime(2026, 6, 1, 8, 0, 0, tzinfo=timezone.utc)
    payload = [
        {
            "schema_name": "SALES",
            "table_name": "INVOICE",
            "row_count_est": 50,
            "size_bytes_est": 2048,
            "columns": [{"name": "id", "data_type": "NUMBER(10)"}],
            "last_ddl_at": ddl,
        }
    ]
    await repo.upsert_batch(conn_row.id, payload)
    await db_session.commit()

    # Crawl lại cùng columns + cùng ddl → touch path, last_ddl_at giữ baseline.
    await repo.upsert_batch(conn_row.id, payload)
    await db_session.commit()

    row = (
        await db_session.execute(
            text(
                "SELECT last_ddl_at FROM source_table_cache "
                "WHERE connection_id = :cid AND table_name = 'INVOICE'"
            ),
            {"cid": str(conn_row.id)},
        )
    ).scalar_one()
    assert row is not None
    assert row == ddl


@pytest.mark.asyncio
async def test_get_ddl_map_returns_pairs(
    db_session: AsyncSession, conn_row: Connection
) -> None:
    repo = SourceTableCacheRepository(db_session)
    ddl = datetime(2026, 5, 20, 3, 0, 0, tzinfo=timezone.utc)
    await repo.upsert_batch(
        conn_row.id,
        [
            {
                "schema_name": "S1", "table_name": "T1",
                "columns": [{"name": "a", "data_type": "INT"}],
                "last_ddl_at": ddl,
                "partition_strategy": "none",
            },
            {
                "schema_name": "S1", "table_name": "T2",
                "columns": [{"name": "b", "data_type": "INT"}],
                "last_ddl_at": None,
                "partition_strategy": "none",
            },
            {
                # No read strategy recorded yet (6363ce4, 2026-09-16): the map
                # withholds the DDL time so the crawler re-reads the columns
                # and the strategy gets computed, instead of skipping the
                # table forever because its DDL never changed.
                "schema_name": "S1", "table_name": "T3",
                "columns": [{"name": "c", "data_type": "INT"}],
                "last_ddl_at": ddl,
            },
        ],
    )
    await db_session.commit()

    # The DDL fast path is only usable when the cached row is complete enough
    # to skip a re-read: partition metadata already loaded, and crawled inside
    # the last 24 hours. Without that, `None` is returned so the crawler reads
    # the table again instead of trusting a stamp that may predate partition
    # discovery. T1 has both; T2 has no DDL stamp; T3 has no strategy yet.
    m = await repo.get_ddl_map(conn_row.id)
    assert m[("S1", "T1")] == ddl
    assert m[("S1", "T2")] is None

    await repo.upsert_batch(
        conn_row.id,
        [
            {
                "schema_name": "S1", "table_name": "T1",
                "columns": [{"name": "a", "data_type": "INT"}],
                "last_ddl_at": ddl,
                "partition_strategy": "RANGE",
                "partition_count": 12,
                "oracle_partition_metadata_loaded": True,
            },
        ],
    )
    await db_session.commit()

    m = await repo.get_ddl_map(conn_row.id)
    assert m[("S1", "T1")] == ddl
    assert m[("S1", "T2")] is None
    assert m[("S1", "T3")] is None


@pytest.mark.asyncio
async def test_touch_pairs_updates_ddl_and_stats(
    db_session: AsyncSession, conn_row: Connection
) -> None:
    repo = SourceTableCacheRepository(db_session)
    await repo.upsert_batch(
        conn_row.id,
        [{
            "schema_name": "S", "table_name": "T",
            "row_count_est": 1, "size_bytes_est": 10,
            "columns": [{"name": "a", "data_type": "INT"}],
            "last_ddl_at": None,
        }],
    )
    await db_session.commit()

    new_ddl = datetime(2026, 6, 11, 9, 0, 0, tzinfo=timezone.utc)
    n = await repo.touch_pairs_with_stats(
        conn_row.id,
        [{
            "schema_name": "S", "table_name": "T",
            "row_count_est": 999, "size_bytes_est": 8888,
            "last_ddl_at": new_ddl,
        }],
    )
    await db_session.commit()
    assert n == 1

    row = (
        await db_session.execute(
            text(
                "SELECT row_count_est, size_bytes_est, last_ddl_at "
                "FROM source_table_cache "
                "WHERE connection_id = :cid AND table_name = 'T'"
            ),
            {"cid": str(conn_row.id)},
        )
    ).one()
    assert row[0] == 999
    assert row[1] == 8888
    assert row[2] == new_ddl


@pytest.mark.asyncio
async def test_delete_stale_scoped_to_schemas(
    db_session: AsyncSession, conn_row: Connection
) -> None:
    """delete_stale(only_schemas=[...]) chỉ xóa bảng cũ TRONG các schema đó —
    schema bị skip (không nằm trong list) giữ nguyên cache, không bị wipe."""
    repo = SourceTableCacheRepository(db_session)
    old = datetime(2020, 1, 1, tzinfo=timezone.utc)
    # Seed 2 schema, last_crawled_at quá khứ (stale so với `before`).
    await repo.upsert_batch(
        conn_row.id,
        [
            {"schema_name": "KEEP", "table_name": "K1",
             "columns": [{"name": "a", "data_type": "INT"}]},
            {"schema_name": "WIPE", "table_name": "W1",
             "columns": [{"name": "a", "data_type": "INT"}]},
        ],
    )
    await db_session.commit()
    # Đẩy last_crawled_at về quá khứ để cả 2 đều "stale".
    await db_session.execute(
        text(
            "UPDATE source_table_cache SET last_crawled_at = :old "
            "WHERE connection_id = :cid"
        ),
        {"old": old, "cid": str(conn_row.id)},
    )
    await db_session.commit()

    before = datetime(2025, 1, 1, tzinfo=timezone.utc)
    # Chỉ scope WIPE → KEEP giữ nguyên dù cũng stale.
    deleted = await repo.delete_stale(
        conn_row.id, before=before, only_schemas=["WIPE"],
    )
    await db_session.commit()
    assert deleted == 1

    remaining = (
        await db_session.execute(
            text(
                "SELECT schema_name FROM source_table_cache "
                "WHERE connection_id = :cid"
            ),
            {"cid": str(conn_row.id)},
        )
    ).scalars().all()
    assert remaining == ["KEEP"]


@pytest.mark.asyncio
async def test_delete_stale_empty_scope_deletes_nothing(
    db_session: AsyncSession, conn_row: Connection
) -> None:
    """only_schemas=[] (mọi schema bị skip) → KHÔNG xóa gì, giữ toàn bộ cache."""
    repo = SourceTableCacheRepository(db_session)
    await repo.upsert_batch(
        conn_row.id,
        [{"schema_name": "S", "table_name": "T",
          "columns": [{"name": "a", "data_type": "INT"}]}],
    )
    await db_session.commit()
    await db_session.execute(
        text(
            "UPDATE source_table_cache SET last_crawled_at = :old "
            "WHERE connection_id = :cid"
        ),
        {"old": datetime(2020, 1, 1, tzinfo=timezone.utc), "cid": str(conn_row.id)},
    )
    await db_session.commit()

    deleted = await repo.delete_stale(
        conn_row.id,
        before=datetime(2025, 1, 1, tzinfo=timezone.utc),
        only_schemas=[],
    )
    assert deleted == 0


@pytest.mark.asyncio
async def test_a_nul_character_in_column_metadata_does_not_fail_the_crawl(
    db_session: AsyncSession, conn_row: Connection
) -> None:
    """One Oracle VARCHAR2 LOW_VALUE carrying chr(0) failed the whole db60
    crawl every 6 hours (29–30/09): Postgres JSONB cannot hold \\u0000."""
    repo = SourceTableCacheRepository(db_session)
    res = await repo.upsert_batch(
        conn_row.id,
        [{
            "schema_name": "S", "table_name": "T", "row_count_est": 1, "size_bytes_est": 1,
            "columns": [{"name": "CODE", "data_type": "VARCHAR2(10)",
                         "low_value": "A\x00B", "high_value": "\x00"}],
        }],
    )
    await db_session.commit()
    assert res.upserted == 1
    row = (await db_session.execute(
        text("SELECT columns::text FROM source_table_cache WHERE connection_id = :c"),
        {"c": str(conn_row.id)},
    )).scalar_one()
    assert "\\u0000" not in row and '"AB"' in row
