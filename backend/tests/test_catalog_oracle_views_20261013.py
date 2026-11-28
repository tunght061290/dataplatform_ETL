"""Oracle views in the source catalog (13/10/2026) — crawler units.

BSS `QLSC.V_BC_SUCO_CSHT` could be SELECTed but never reached the table
picker: the crawler listed TABLE objects only. These tests pin the view
crawl's contract — incremental like tables, INVALID views never added, and a
view failure never letting the crawl delete what it could not confirm.
"""
from __future__ import annotations

import uuid
from datetime import datetime, timezone

import pytest

from app.models.connection import Connection
from app.services import catalog_crawler as crawler
from app.services.catalog_oracle_views import (
    VIEW,
    VIEW_CALL_TIMEOUT_MS,
    assemble_view_records,
    fetch_oracle_schema_views,
    plan_views,
)

DDL_A = datetime(2026, 10, 12, 22, 29, 19, tzinfo=timezone.utc)
DDL_B = datetime(2026, 10, 13, 8, 0, 0, tzinfo=timezone.utc)


def _conn(**crawl_filter) -> Connection:
    return Connection(
        id=uuid.uuid4(), name="BSS", slug="bss", db_type="oracle",
        host="h", port=1521, database_name="PDB", username="REPORT_TD",
        encrypted_password=b"x", password_iv=b"x", crawl_filter=crawl_filter,
    )


def test_plan_views_is_incremental_and_never_adds_an_invalid_view():
    rows = [
        ("V_NEW", DDL_A, 1, "VALID"),
        ("V_SAME", DDL_A, 2, "VALID"),
        ("V_CHANGED", DDL_B, 3, "VALID"),
        ("V_BROKEN_CACHED", DDL_B, 4, "INVALID"),
        ("V_BROKEN_NEW", DDL_B, 5, "INVALID"),
    ]
    cache = {"V_SAME": DDL_A, "V_CHANGED": DDL_A, "V_BROKEN_CACHED": DDL_A}

    fetch, touch = plan_views("QLSC", rows, cache)

    assert [r["table_name"] for r in fetch] == ["V_NEW", "V_CHANGED"]
    assert [r["table_name"] for r in touch] == ["V_SAME", "V_BROKEN_CACHED"]
    broken = touch[1]
    # Kept, flagged, and re-read once Oracle recompiles it.
    assert broken["source_object_status"] == "INVALID"
    assert broken["last_ddl_at"] is None
    assert all(r["object_type"] == VIEW for r in fetch + touch)
    # A view has no optimizer row count: unknown, not "empty".
    assert all(r["row_count_est"] is None for r in fetch + touch)


def test_assemble_view_records_leaves_out_a_view_without_columns():
    fetch, _ = plan_views(
        "QLSC", [("V_A", DDL_A, 1, "VALID"), ("V_EMPTY", DDL_A, 2, "VALID")], {},
    )
    cols = [
        ("QLSC", "V_A", "MA_SC", "VARCHAR2", 20, None, None, "N", 1),
        ("QLSC", "V_A", "TTSC_ID", "NUMBER", 22, 3, 0, "N", 2),
    ]

    out = assemble_view_records(fetch, cols)

    assert [r["table_name"] for r in out] == ["V_A"]
    rec = out[0]
    assert [c["data_type"] for c in rec["columns"]] == ["VARCHAR2(20)", "NUMBER(3,0)"]
    assert rec["columns"][0]["nullable"] is False
    assert not any(c["is_primary_key"] for c in rec["columns"])
    # "Probed, not partitioned" keeps the DDL baseline usable next crawl.
    assert rec["partition_strategy"] == ""
    assert rec["oracle_partition_metadata_loaded"] is True


class _Cursor:
    def __init__(self, db):
        self.db = db

    def execute(self, sql, binds=None):
        self.db.calls.append((sql, dict(binds or {}), self.db.call_timeout))
        if "FROM all_objects" in sql:
            self._rows = [("QLSC", n, DDL_A, i, "VALID") for i, n in enumerate(self.db.views)]
        else:
            names = [v for k, v in (binds or {}).items() if k.startswith("v")]
            self._rows = [("QLSC", n, "C1", "DATE", 7, None, None, "Y", 1) for n in names]

    def fetchall(self):
        return self._rows

    def close(self):
        pass


class _Db:
    def __init__(self, views, healthy=True):
        self.views = views
        self.calls: list = []
        self.call_timeout = 1_800_000
        self.healthy = healthy
        self.closed = False

    def cursor(self):
        return _Cursor(self)

    def is_healthy(self):
        return self.healthy

    def close(self):
        self.closed = True


def test_fetch_schema_views_bounds_the_call_and_chunks_the_in_list():
    db = _Db([f"V_{i}" for i in range(1000)])

    full, touch = fetch_oracle_schema_views(db, "QLSC", True, "'SYS'", {})

    assert len(full) == 1000 and touch == []
    list_sql, _, timeout = db.calls[0]
    assert timeout == VIEW_CALL_TIMEOUT_MS
    assert "object_type = 'VIEW'" in list_sql and "all_tab_privs" in list_sql
    # 1,000 views → two IN-lists under Oracle's 1,000 limit.
    assert len(db.calls) == 3
    # The schema's table crawl gets its own (30 min) budget back.
    assert db.call_timeout == 1_800_000


async def _drain(gen):
    return [item async for item in gen]


def _patch_thick(monkeypatch, db, views_fn):
    monkeypatch.setattr(crawler, "_oracle_open_db", lambda _c: db)
    monkeypatch.setattr(crawler, "_oracle_has_system_select_priv", lambda _db: True)

    def tables(_db, schema, *_a):
        return ([{"schema_name": schema, "table_name": "T1", "columns": []}], [])

    monkeypatch.setattr(crawler, "_fetch_oracle_one_schema_incremental", tables)
    monkeypatch.setattr(crawler, "fetch_oracle_schema_views", views_fn)


@pytest.mark.asyncio
async def test_a_view_failure_keeps_tables_but_completes_no_schema(monkeypatch):
    db = _Db([], healthy=False)
    fresh = _Db([])

    def views(_db, schema, *_a):
        if schema == "QLSC":
            raise RuntimeError("DPY-4024: call timeout")
        return ([{"schema_name": schema, "table_name": "V1", "object_type": VIEW,
                  "columns": [{"name": "C"}]}], [])

    _patch_thick(monkeypatch, db, views)
    reopened = []

    async def _reopen(old, conn):
        reopened.append(old)
        return fresh

    monkeypatch.setattr(crawler, "_oracle_reopen_if_broken", _reopen)
    conn = _conn(schema_includes=["QLSC", "CSS"], include_views=True)

    items = await _drain(crawler.crawl_oracle(conn, existing_ddl_map={}))

    by_schema = {i[0][0]["schema_name"]: i for i in items if i[0]}
    # QLSC: its table still lands, but nothing of QLSC may be deleted.
    assert [r["table_name"] for r in by_schema["QLSC"][0]] == ["T1"]
    assert by_schema["QLSC"][3] == []
    assert [r["table_name"] for r in by_schema["CSS"][0]] == ["T1", "V1"]
    assert by_schema["CSS"][3] == ["CSS"]
    # The failing session is replaced before the next schema runs.
    assert reopened == [db] and fresh.closed


@pytest.mark.asyncio
async def test_views_are_not_read_unless_the_connection_opts_in(monkeypatch):
    called = []
    _patch_thick(monkeypatch, _Db([]), lambda *a: called.append(a) or ([], []))

    items = await _drain(
        crawler.crawl_oracle(_conn(schema_includes=["QLSC"]), existing_ddl_map={})
    )

    assert called == []
    assert items[0][3] == ["QLSC"]


@pytest.mark.asyncio
async def test_reopen_keeps_a_healthy_session(monkeypatch):
    db = _Db([])
    monkeypatch.setattr(crawler, "_oracle_open_db", lambda _c: pytest.fail("reopened"))

    assert await crawler._oracle_reopen_if_broken(db, _conn()) is db


@pytest.mark.asyncio
async def test_jdbc_path_lists_views_and_a_failed_listing_completes_nothing(monkeypatch):
    responses: list[dict] = []

    async def fake_multi(_conn, _pwd, queries, **_kw):
        keys = [q["key"] for q in queries]
        if "tables" in keys:
            return responses.pop(0)
        return {"columns": {"rows": [["QLSC", "V_ONLY", "C1", "DATE", 7, None, None, "Y", 1]]}}

    monkeypatch.setattr(crawler, "_jdbc_query_multi", fake_multi)
    monkeypatch.setattr(crawler, "decrypt_password", lambda *_a: "pw")
    conn = _conn(schema_includes=["QLSC"], include_views=True)
    ok_probe = {
        "tables": {"rows": []}, "ddl": {"rows": []},
        "index_health_bad": {"rows": []}, "index_health_columns": {"rows": []},
        "views": {"rows": [["QLSC", "V_ONLY", "2026-10-12 22:29:19", 7, "VALID"]]},
    }
    responses.append(ok_probe)

    items = await _drain(crawler._crawl_oracle_jdbc_incremental(conn, {}))

    # A schema holding only views is still crawled and completed.
    assert [r["table_name"] for r in items[0][0]] == ["V_ONLY"]
    assert items[0][0][0]["object_type"] == VIEW
    assert items[0][3] == ["QLSC"]

    failed = {**ok_probe, "tables": {"rows": [["QLSC", "T1", 5, 8192]]},
              "views": {"error": "ORA-01013"}}
    responses.append(failed)
    monkeypatch.setattr(
        crawler, "_jdbc_fetch_columns_for_schema",
        lambda *_a: _async(([("QLSC", "T1", "C", "DATE", 7, None, None, "Y", 1)], [], [])),
    )

    items = await _drain(crawler._crawl_oracle_jdbc_incremental(conn, {}))

    assert [r["table_name"] for r in items[0][0]] == ["T1"]
    assert all(i[3] == [] for i in items)


async def _async(value):
    return value
