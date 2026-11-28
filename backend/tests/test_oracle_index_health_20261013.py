"""Index health for the tables pipelines read (13/10/2026).

SS BSS crawls took 36 min–4 h, 16–24 min of it one database-wide scan of
UNUSABLE index (sub)partitions done for 47,000 tables while pipelines read 34.
The crawl now verifies only pipeline tables; a table that joins a pipeline is
verified when the pipeline is saved or run, and any failure keeps the old
safe answer — no index split.
"""
from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone

import pytest
import pytest_asyncio
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.catalog import SourceTableCache
from app.models.connection import Connection
from app.models.pipeline import Pipeline
from app.models.pipeline_table import PipelineTable
from app.repositories.catalog_repository import SourceTableCacheRepository
from app.repositories.pipeline_table_repository import PipelineTableRepository
from app.services import catalog_crawler as crawler
from app.services import oracle_index_health as ih


class _Cursor:
    """Answers the index-column query from `indexes` and the per-index
    UNUSABLE probe from `unusable`; records every statement."""

    def __init__(self, indexes, unusable):
        self.indexes, self.unusable, self.sql = indexes, unusable, []

    def execute(self, sql, binds=None):
        binds = binds or {}
        self.sql.append((sql, binds))
        if "FROM all_ind_columns" in sql:
            tables = {v for k, v in binds.items() if k.startswith("t")}
            self._rows = [r for r in self.indexes if r[0] == binds["s"] and r[1] in tables]
        elif "UNUSABLE" in sql:
            self._rows = [(1,)] if (binds["o"], binds["n"]) in self.unusable else []
        else:
            self._rows = []

    def fetchall(self):
        return self._rows

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def close(self):
        pass


class _Db:
    def __init__(self, cur):
        self.cur, self.call_timeout = cur, 0

    def cursor(self):
        return self.cur

    def close(self):
        pass


INDEXES = [
    # owner, table, column, idx_owner, idx_name, partitioned, subpartitioning
    ("BCSS", "DB_KH", "KHACHHANG_ID", "BCSS", "PK_DBKH", "YES", "LIST"),
    ("BCSS", "DB_KH", "MA_KH", "BCSS", "IDX_MA_KH", "NO", "NONE"),
    ("BCSS", "DB_TB", "THUEBAO_ID", "BCSS", "IDX_TB", "YES", "NONE"),
    ("BCSS", "DB_TB", "THUEBAO_ID", "BCSS", "IDX_TB_2", "YES", "LIST"),
]


def test_probe_reports_usable_first_columns_for_every_table_asked():
    cur = _Cursor(INDEXES, unusable={("BCSS", "PK_DBKH")})

    result = ih.probe_usable_indexes(_Db(cur), [("BCSS", "DB_KH"), ("BCSS", "DB_TB"), ("BCSS", "NO_IDX")])

    assert result == {
        ("BCSS", "DB_KH"): ["MA_KH"],          # the PK index has a broken subpartition
        ("BCSS", "DB_TB"): ["THUEBAO_ID"],
        ("BCSS", "NO_IDX"): [],                # verified: nothing usable
    }
    probes = [(sql, b["n"]) for sql, b in cur.sql if "UNUSABLE" in sql]
    # One early-exit query per partitioned index, in the view that holds its
    # status: subpartitions for a composite index, partitions otherwise.
    assert {n for _, n in probes} == {"PK_DBKH", "IDX_TB", "IDX_TB_2"}
    assert all("ROWNUM = 1" in sql for sql, _ in probes)
    assert "all_ind_subpartitions" in dict((n, s) for s, n in probes)["PK_DBKH"]
    assert "all_ind_partitions" in dict((n, s) for s, n in probes)["IDX_TB"]


class _SchemaCursor:
    def execute(self, sql, binds=None):
        if "FROM all_tables" in sql:
            self._rows = [("DB_KH", 10, 8192), ("DB_TB", 5, 8192), ("LOG_X", 1, 8192)]
        else:
            self._rows = [(n, datetime(2026, 10, 1)) for n in ("DB_KH", "DB_TB", "LOG_X")]

    def fetchall(self):
        return self._rows

    def close(self):
        pass


def test_crawl_verifies_only_pipeline_tables_and_never_scans_the_database(monkeypatch):
    db = _Db(_SchemaCursor())
    monkeypatch.setattr(crawler, "_oracle_schema_indexes",
                        lambda *_a: pytest.fail("database-wide index scan"))
    asked = []

    def fake_rows(_db, schema, tables):
        asked.append(sorted(tables))
        return [(schema, "DB_KH", "MA_KH")]

    monkeypatch.setattr(crawler, "index_rows_for_schema", fake_rows)
    seen_index_rows = []

    def fake_columns(_db, schema, _g, _s, names, *, index_rows=None):
        seen_index_rows.append(index_rows)
        cols = [(schema, n, "ID", "NUMBER", 22, 10, 0, "N", 1) for n in names]
        return cols, [], [r for r in index_rows or [] if r[1] in names], [], [], []

    monkeypatch.setattr(crawler, "_oracle_fetch_columns_for_tables", fake_columns)
    ddl = datetime(2026, 10, 1, tzinfo=timezone.utc)

    full, touch = crawler._fetch_oracle_one_schema_incremental(
        db, "BCSS", False, "'SYS'", {"DB_TB": ddl, "LOG_X": ddl},
        index_tables={"DB_KH", "DB_TB", "GONE"},
    )

    assert asked == [["DB_KH", "DB_TB"]]           # present pipeline tables only
    assert [r["table_name"] for r in full] == ["DB_KH"]
    assert full[0]["columns"][0]["index_health"] == "verified"
    by_name = {r["table_name"]: r for r in touch}
    assert by_name["DB_TB"]["index_health"] == "verified"
    assert by_name["DB_TB"]["index_columns"] == []
    # Not read by a pipeline: its cached flags are left as they are.
    assert "index_health" not in by_name["LOG_X"]


def test_an_index_probe_failure_marks_scope_unknown_not_verified(monkeypatch):
    db = _Db(_SchemaCursor())

    def boom(*_a):
        raise RuntimeError("ORA-01013")

    monkeypatch.setattr(crawler, "index_rows_for_schema", boom)
    ddl = datetime(2026, 10, 1, tzinfo=timezone.utc)

    _full, touch = crawler._fetch_oracle_one_schema_incremental(
        db, "BCSS", False, "'SYS'", {n: ddl for n in ("DB_KH", "DB_TB", "LOG_X")},
        index_tables={"DB_KH"},
    )

    assert {r["table_name"]: r.get("index_health") for r in touch} == {
        "DB_KH": "unknown", "DB_TB": None, "LOG_X": None,
    }


# ── on demand + scope, against the test database ─────────────────────────

@pytest_asyncio.fixture
async def ora(db_session: AsyncSession):
    conn = Connection(
        id=uuid.uuid4(), name=f"ih-{uuid.uuid4().hex[:8]}", slug=f"ih-{uuid.uuid4().hex[:8]}",
        db_type="oracle", host="h", port=1521, database_name="PDB", username="u",
        encrypted_password=b"\x00", password_iv=b"\x00", ssl_enabled=False,
        conn_timeout=30, max_pool_size=10,
    )
    conn_id = conn.id
    db_session.add(conn)
    await db_session.commit()
    yield conn
    await db_session.rollback()
    await db_session.execute(text("DELETE FROM pipelines WHERE source_connection_id = :c"), {"c": str(conn_id)})
    await db_session.execute(text("DELETE FROM connections WHERE id = :c"), {"c": str(conn_id)})
    await db_session.commit()


def _cols(health: str, checked: datetime | None) -> list[dict]:
    extra = {"index_checked_at": checked.isoformat()} if checked else {}
    return [{"name": "ID", "data_type": "NUMBER(10,0)", "is_indexed": False,
             "index_health": health, **extra}]


async def _seed(db_session, conn, rows):
    await SourceTableCacheRepository(db_session).upsert_batch(conn.id, [
        {"schema_name": "BCSS", "table_name": n, "columns": cols, "object_type": ot,
         "row_count_est": 1, "size_bytes_est": 1}
        for n, cols, ot in rows
    ])
    await db_session.commit()


@pytest.mark.asyncio
async def test_run_time_check_fills_stale_tables_and_skips_fresh_and_views(db_session, ora, monkeypatch):
    now = datetime.now(timezone.utc)
    await _seed(db_session, ora, [
        ("STALE", _cols("verified", now - timedelta(days=3)), "TABLE"),
        ("FRESH", _cols("verified", now), "TABLE"),
        ("V_X", _cols("unknown", None), "VIEW"),
    ])
    asked = []
    monkeypatch.setattr(crawler, "_oracle_open_db", lambda _c: _Db(None))

    def fake_probe(_db, pairs):
        asked.append(sorted(pairs))
        return {p: ["ID"] for p in pairs}

    monkeypatch.setattr(ih, "probe_usable_indexes", fake_probe)
    cols_map = {  # as fetch_columns_by_table hands it over after the 24 h check
        ("BCSS", "STALE"): _cols("unknown", None),
        ("BCSS", "FRESH"): _cols("verified", now),
        ("BCSS", "V_X"): _cols("unknown", None),
    }

    done = await ih.ensure_index_health(
        db_session, ora, [("BCSS", "STALE"), ("BCSS", "FRESH"), ("BCSS", "V_X")], cols_map,
    )
    await db_session.commit()

    assert done == 1 and asked == [[("BCSS", "STALE")]]
    assert cols_map[("BCSS", "STALE")][0]["is_indexed"] is True
    assert cols_map[("BCSS", "STALE")][0]["index_health"] == "verified"
    row = (await db_session.execute(select(SourceTableCache).where(
        SourceTableCache.connection_id == ora.id, SourceTableCache.table_name == "STALE",
    ).execution_options(populate_existing=True))).scalar_one()
    assert row.columns[0]["is_indexed"] is True and row.columns[0]["index_health"] == "verified"


@pytest.mark.asyncio
async def test_a_failed_check_leaves_the_safe_fallback(db_session, ora, monkeypatch):
    await _seed(db_session, ora, [("STALE", _cols("unknown", None), "TABLE")])

    def down(_c):
        raise RuntimeError("ORA-12170: TNS connect timeout")

    monkeypatch.setattr(crawler, "_oracle_open_db", down)
    cols_map = {("BCSS", "STALE"): _cols("unknown", None)}

    assert await ih.ensure_index_health(db_session, ora, [("BCSS", "STALE")], cols_map) == 0
    assert cols_map[("BCSS", "STALE")][0]["index_health"] == "unknown"


@pytest.mark.asyncio
async def test_wizard_probes_only_tables_never_verified(db_session, ora, monkeypatch):
    old = datetime.now(timezone.utc) - timedelta(days=30)
    await _seed(db_session, ora, [
        ("NEW", _cols("unknown", None), "TABLE"),
        ("OLD_BUT_VERIFIED", _cols("verified", old), "TABLE"),
    ])
    asked = []
    monkeypatch.setattr(crawler, "_oracle_open_db", lambda _c: _Db(None))
    monkeypatch.setattr(ih, "probe_usable_indexes",
                        lambda _db, pairs: asked.append(sorted(pairs)) or {p: [] for p in pairs})

    await ih.ensure_index_health(
        db_session, ora, [("BCSS", "NEW"), ("BCSS", "OLD_BUT_VERIFIED")], never_verified_only=True,
    )

    assert asked == [[("BCSS", "NEW")]]


@pytest.mark.asyncio
async def test_crawl_scope_is_the_batch_pipeline_tables(db_session, ora):
    for ptype, table in (("batch", "db_kh"), ("cdc", "CDC_ONLY")):
        pipe = Pipeline(
            name=f"p-{uuid.uuid4().hex[:8]}", source_connection_id=ora.id,
            source_schema="bcss", source_table=table, sink_database="raw", sink_schema="raw",
            sink_table=table, sync_mode="full_load", field_mappings=[], status="active",
            pipeline_type=ptype,
        )
        db_session.add(pipe)
        await db_session.flush()
        db_session.add(PipelineTable(
            pipeline_id=pipe.id, source_schema="bcss", source_table=table,
            sink_table=table, field_mappings=[], ordinal=0, sink_version=1,
        ))
    await db_session.commit()

    pairs = await PipelineTableRepository(db_session).list_batch_source_pairs(ora.id)

    assert pairs == {("bcss", "db_kh"), ("BCSS", "DB_KH")}
