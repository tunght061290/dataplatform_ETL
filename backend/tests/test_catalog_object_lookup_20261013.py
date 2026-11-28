"""Single-object catalog lookup (13/10/2026).

An operator names an Oracle table or view created after the nightly crawl;
the lookup reads that one object from the dictionary, refuses what a pipeline
could not read, and never runs the database-wide index-health scan.
"""
from __future__ import annotations

import uuid
from datetime import datetime

import pytest

from app.core.exceptions import ValidationException
from app.models.connection import Connection
from app.services import catalog_crawler as crawler
from app.services import catalog_object_lookup as lookup

DDL = datetime(2026, 10, 12, 22, 29, 19)


def _conn(db_type="oracle", **crawl_filter) -> Connection:
    return Connection(
        id=uuid.uuid4(), name="BSS", slug="bss", db_type=db_type, host="h",
        port=1521, database_name="PDB", username="REPORT_TD",
        encrypted_password=b"x", password_iv=b"x", crawl_filter=crawl_filter,
    )


class _Cursor:
    def __init__(self, script):
        self.script = script
        self.sql: list[str] = []

    def execute(self, sql, binds=None):
        self.sql.append(sql)
        for marker, rows in self.script:
            if marker in sql:
                self._rows = list(rows)
                return
        self._rows = []

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return self._rows

    def close(self):
        pass


class _Db:
    def __init__(self, script):
        self.cur = _Cursor(script)
        self.call_timeout = 0

    def cursor(self):
        return self.cur

    def close(self):
        pass


def _install(monkeypatch, script, *, any_select=True):
    db = _Db(script)
    monkeypatch.setattr(crawler, "_oracle_open_db", lambda _c: db)
    monkeypatch.setattr(crawler, "_oracle_has_system_select_priv", lambda _db: any_select)
    monkeypatch.setattr(
        crawler, "_oracle_schema_indexes",
        lambda *_a: pytest.fail("index-health scan must not run on a lookup"),
    )
    return db


VIEW_COLS = [("QLSC", "V_BC_SUCO_CSHT", "MA_SC", "VARCHAR2", 20, None, None, "N", 1)]


def test_identifiers_fold_to_upper_case_unless_quoted():
    assert lookup.normalize_identifier(" qlsc ") == "QLSC"
    assert lookup.normalize_identifier('"MixedCase"') == "MixedCase"


def test_reads_a_valid_view_with_a_bounded_call(monkeypatch):
    db = _install(monkeypatch, [
        ("FROM all_objects", [("VIEW", 85824448, "VALID", DDL)]),
        ("FROM all_tab_columns", VIEW_COLS),
    ])

    rec = lookup._read_object(_conn(), "QLSC", "V_BC_SUCO_CSHT")

    assert (rec["object_type"], rec["source_object_id"]) == ("VIEW", 85824448)
    assert [c["name"] for c in rec["columns"]] == ["MA_SC"]
    assert db.call_timeout == lookup._CALL_TIMEOUT_MS


def test_reads_a_table_with_its_own_index_check_only(monkeypatch):
    db = _install(monkeypatch, [
        ("FROM all_objects", [("TABLE", 5, "VALID", DDL)]),
        ("FROM all_tables", [(1200, 8192)]),
        ("FROM all_ind_columns", [("QLSC", "SUCO", "ID", "QLSC", "PK_SUCO", "NO", "NONE")]),
        ("FROM all_tab_columns", [("QLSC", "SUCO", "ID", "NUMBER", 22, 10, 0, "N", 1)]),
    ])

    rec = lookup._read_object(_conn(), "QLSC", "SUCO")

    assert (rec["object_type"], rec["row_count_est"]) == ("TABLE", 1200)
    # Verified for this table alone (the database-wide scan is patched to fail).
    assert rec["columns"][0]["is_indexed"] is True
    assert rec["columns"][0]["index_health"] == "verified"
    index_sql = [sql for sql in db.cur.sql if "FROM all_ind_columns" in sql]
    assert len(index_sql) == 1 and "ic.table_owner = :s" in index_sql[0]


def test_refuses_an_invalid_view(monkeypatch):
    _install(monkeypatch, [("FROM all_objects", [("VIEW", 1, "INVALID", DDL)])])

    with pytest.raises(lookup._Rejected, match="INVALID"):
        lookup._read_object(_conn(), "QLSC", "V_BROKEN")


def test_points_a_synonym_to_its_target(monkeypatch):
    _install(monkeypatch, [("FROM all_synonyms", [("CSS", "DB_THUEBAO")])])

    with pytest.raises(lookup._Missing) as miss:
        lookup._read_object(_conn(), "QLSC", "THUEBAO")

    assert miss.value.synonym_target == "CSS.DB_THUEBAO"


def test_refuses_an_object_the_account_cannot_select(monkeypatch):
    db = _install(monkeypatch, [("FROM all_objects", [("VIEW", 1, "VALID", DDL)])],
                  any_select=False)

    with pytest.raises(lookup._Rejected, match="quyền SELECT"):
        lookup._read_object(_conn(), "QLSC", "V_SECRET")

    assert any("all_tab_privs" in sql for sql in db.cur.sql)


def test_outside_crawl_scope():
    bss = _conn(schema_includes=["CSS"], include_views=True)
    assert lookup._outside_crawl_scope(bss, "QLSC", "V_X", "VIEW") is True
    assert lookup._outside_crawl_scope(bss, "CSS", "V_X", "VIEW") is False
    no_views = _conn(schema_includes=["CSS"])
    assert lookup._outside_crawl_scope(no_views, "CSS", "V_X", "VIEW") is True
    assert lookup._outside_crawl_scope(no_views, "CSS", "T_X", "TABLE") is False


@pytest.mark.asyncio
async def test_only_oracle_is_supported():
    with pytest.raises(ValidationException, match="Oracle"):
        await lookup.lookup_source_object(None, _conn("postgresql"), "public", "t")
