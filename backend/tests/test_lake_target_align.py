"""Existing lake targets are made to hold what the run reads.

CSDH TBL_HT003_DETAIL was redesigned on 02/11: TRANGTHAIXULY_BUOC, stored as
boolean from NUMBER(1), became a bare NUMBER holding 0..100 ("Cannot convert to
boolean: java.math.BigDecimal"), ID_TTS became text ("For input string") and two
columns were added.
"""
from __future__ import annotations

from types import SimpleNamespace

import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import (
    BooleanType, DecimalType, IntegerType, LongType, NestedField, StringType,
)

from app.services.batch_failure import describe_batch_failure
from app.services.codegen import source_columns
from app.services.codegen.source_columns import lake_number_type
from orchestration.assets import _numeric_heal as heal

NS = "zz_bool"


@pytest.mark.parametrize(
    ("data_type", "profile", "expected"),
    [
        ("NUMBER(1,0)", {}, IntegerType()),
        ("NUMBER(1)", {}, IntegerType()),
        ("NUMBER", {"X": {"p": 1, "s": 0}}, IntegerType()),
        ("NUMBER", {"X": {"p": 38, "s": 18}}, DecimalType(38, 18)),
        ("NUMBER", {"X": {"p": 10, "s": 0}}, LongType()),
        ("NUMBER", {}, DecimalType(38, 18)),
        ("NUMBER(5,0)", {}, IntegerType()),
        ("NUMBER(12)", {}, LongType()),
        ("NUMBER(20,0)", {}, DecimalType(20, 0)),
        ("NUMBER(10,2)", {}, DecimalType(10, 2)),
        ("NUMBER(3,-2)", {}, IntegerType()),
        ("FLOAT", {}, None),
        ("VARCHAR2(10)", {}, None),
        ("DATE", {}, None),
    ],
)
def test_the_number_follows_what_the_read_gives(data_type, profile, expected):
    assert lake_number_type("X", data_type, profile) == expected


def test_a_failed_write_into_a_boolean_says_what_to_do():
    failure = describe_batch_failure(
        "Caused by: org.apache.seatunnel.common.exception.SeaTunnelRuntimeException: "
        "Cannot convert to boolean: java.math.BigDecimal"
    )
    assert failure.code == "LAKE_BOOLEAN_COLUMN"
    assert "--booleans" in failure.action and not failure.retryable


def test_a_boolean_is_copied_as_a_number():
    rows = pa.table({"B": pa.array([True, False, None]), "C": pa.array([True, None, False])})
    target = pa.schema([("B", pa.decimal128(38, 18)), ("C", pa.int32())])
    out = heal._cast_rows(rows, target)
    assert out.column("B").to_pylist()[:2] == [1, 0] and out.column("B").to_pylist()[2] is None
    assert out.column("C").to_pylist() == [1, None, 0]


def test_the_copy_check_sums_a_boolean_as_zero_or_one():
    sql = heal._fingerprint_sql("`c`.`n`.`t`", [("B", BooleanType())], "1=1")
    assert "SUM(CAST(`B` AS BIGINT))" in sql


# ─── The run's preparation moves the column ────────────────────────────────


@pytest.fixture
def catalog(tmp_path, monkeypatch):
    cat = SqlCatalog("t", uri=f"sqlite:///{tmp_path}/c.db", warehouse=f"file://{tmp_path}")
    cat.create_namespace(NS)
    import app.integrations.iceberg_client as client

    monkeypatch.setattr(client, "get_iceberg_catalog", lambda: cat)
    return cat


@pytest.fixture
def no_starrocks(monkeypatch):
    class _Conn:
        def close(self):
            pass

    async def _connect():
        return _Conn()

    async def _rows(conn, sql, params=()):
        return [(3,)]

    async def _long(conn, sql, params, **_kw):
        return [(3,)]

    async def _noop(*_a, **_k):
        return None

    async def _inline(fn, **_kw):
        return fn()

    monkeypatch.setattr(heal, "_sr_connect", _connect)
    monkeypatch.setattr(heal, "_sr_rows", _rows)
    monkeypatch.setattr(heal, "_sr_long", _long)
    monkeypatch.setattr(heal, "refresh_starrocks", _noop)
    monkeypatch.setattr(heal, "_in_thread_keeping_alive", _inline)


def _boolean_table(cat, name):
    schema = Schema(
        NestedField(1, "ID", LongType(), required=False),
        NestedField(2, "LOAI", BooleanType(), required=False),
        NestedField(3, "TRANGTHAI", BooleanType(), required=False),
        NestedField(4, "TEN", StringType(), required=False),
    )
    tbl = cat.create_table((NS, name), schema=schema)
    tbl.append(pa.table({
        "ID": pa.array([1, 2, 3], type=pa.int64()),
        "LOAI": pa.array([True, False, None]),
        "TRANGTHAI": pa.array([False, True, True]),
        "TEN": pa.array(["a", "b", "c"]),
    }))
    return tbl


COLUMNS = [
    {"name": "ID", "data_type": "NUMBER(10,0)"},
    {"name": "LOAI", "data_type": "NUMBER(1,0)"},
    {"name": "TRANGTHAI", "data_type": "NUMBER"},
    {"name": "TEN", "data_type": "VARCHAR2(10)"},
]
PROFILE = {"columns": {"TRANGTHAI": {"p": 38, "s": 18}}}


async def _hints(name, sync_mode, columns=None, *, snapshot=None, add_columns=False, mappings=None):
    cols = [dict(c) for c in (columns or COLUMNS)]
    table = SimpleNamespace(
        source_schema="S", source_table=name, sink_table=name, sync_mode=sync_mode,
        numeric_profile=PROFILE, pipeline_id="p1", source_schema_snapshot=snapshot,
        field_mappings=mappings or [],
    )
    await source_columns.apply_lake_target_hints(
        [table], {("S", name): cols}, NS, add_columns=add_columns,
    )
    return {c["name"]: c.get("target_cast") for c in cols}


def _types(cat, name):
    return {f.name: str(f.field_type) for f in cat.load_table((NS, name)).schema().fields}


@pytest.mark.asyncio
async def test_a_full_load_moves_every_boolean_and_keeps_the_values(db_session, catalog, no_starrocks):
    _boolean_table(catalog, "FULL")

    casts = await _hints("FULL", "full_load")

    assert _types(catalog, "FULL") == {
        "ID": "long", "LOAI": "int", "TRANGTHAI": "decimal(38, 18)", "TEN": "string",
    }
    rows = catalog.load_table((NS, "FULL")).scan().to_arrow().sort_by("ID")
    assert rows.column("LOAI").to_pylist() == [1, 0, None]
    assert [int(v) for v in rows.column("TRANGTHAI").to_pylist()] == [0, 1, 1]
    assert rows.column("TEN").to_pylist() == ["a", "b", "c"]
    # The read follows: NUMBER(1) as a number, the bare NUMBER its checked decimal.
    assert casts == {"ID": None, "LOAI": "NUMBER(2,0)", "TRANGTHAI": None, "TEN": None}
    assert sorted(i[-1] for i in catalog.list_tables(NS)) == ["FULL"]


@pytest.mark.asyncio
async def test_another_table_moves_only_the_column_its_read_would_fail_on(db_session, catalog, no_starrocks):
    _boolean_table(catalog, "INC")

    casts = await _hints("INC", "incremental")

    # LOAI still reads as BOOLEAN: its history stays as loaded until someone moves it.
    assert _types(catalog, "INC")["LOAI"] == "boolean"
    assert _types(catalog, "INC")["TRANGTHAI"] == "decimal(38, 18)"
    assert casts["LOAI"] is None


@pytest.mark.asyncio
async def test_a_table_over_the_limit_is_left_as_it_was(db_session, catalog, no_starrocks, monkeypatch):
    _boolean_table(catalog, "BIG")
    monkeypatch.setattr(source_columns, "_RETYPE_MAX_ROWS", 2)

    casts = await _hints("BIG", "full_load")

    assert _types(catalog, "BIG")["LOAI"] == "boolean"
    assert _types(catalog, "BIG")["TRANGTHAI"] == "boolean"
    assert casts["LOAI"] is None


@pytest.mark.asyncio
async def test_a_failed_move_leaves_the_table_and_the_read_alone(catalog, monkeypatch):
    _boolean_table(catalog, "ERR")

    async def _refuse(**_kw):
        raise heal.RetypeError("catalog refused")

    monkeypatch.setattr(heal, "retype_lake_table", _refuse)

    casts = await _hints("ERR", "full_load")

    assert _types(catalog, "ERR")["LOAI"] == "boolean"
    assert casts["LOAI"] is None


# ─── A source redesigned under a full load (TBL_HT003_DETAIL, 02/11) ───────


def _number_table(cat, name):
    schema = Schema(
        NestedField(1, "ID_TTS", LongType(), required=False),
        NestedField(2, "XH_THANG", DecimalType(38, 2), required=False),
    )
    tbl = cat.create_table((NS, name), schema=schema)
    tbl.append(pa.table({
        "ID_TTS": pa.array([1, 2, 3], type=pa.int64()),
        "XH_THANG": pa.array([1, 2, 3], type=pa.decimal128(38, 2)),
    }))


REDESIGNED = [
    {"name": "XH_THANG", "data_type": "VARCHAR2(20)"},
    {"name": "ID_TTS", "data_type": "NVARCHAR2(2700)"},
    {"name": "TRANGTHAIXULY_NAME", "data_type": "NVARCHAR2(2700)"},
    {"name": "LOAI_MOI", "data_type": "NUMBER(1,0)"},
    {"name": "NGAY_MOI", "data_type": "DATE"},
    {"name": "HINH", "data_type": "SDO_GEOMETRY"},
]
# XH_THANG was always text, loaded into an adopted decimal column that holds it.
SNAPSHOT = [{"name": "ID_TTS", "data_type": "NUMBER"}, {"name": "XH_THANG", "data_type": "VARCHAR2"}]


@pytest.mark.asyncio
async def test_a_full_load_follows_a_source_that_became_text(db_session, catalog, no_starrocks):
    _number_table(catalog, "HT003")

    casts = await _hints("HT003", "full_load", REDESIGNED, snapshot=SNAPSHOT, add_columns=True)

    assert _types(catalog, "HT003") == {
        "ID_TTS": "string", "XH_THANG": "decimal(38, 2)", "TRANGTHAIXULY_NAME": "string",
        "LOAI_MOI": "int", "NGAY_MOI": "timestamptz",
    }
    rows = catalog.load_table((NS, "HT003")).scan().to_arrow()
    assert sorted(rows.column("ID_TTS").to_pylist()) == ["1", "2", "3"]
    assert casts["LOAI_MOI"] == "NUMBER(2,0)"


@pytest.mark.asyncio
async def test_new_columns_wait_for_auto_update_and_an_explicit_projection(catalog):
    _number_table(catalog, "OFF")
    _number_table(catalog, "MAPPED")
    cols = [{"name": "ID_TTS", "data_type": "NUMBER(10,0)"}, {"name": "MOI", "data_type": "NVARCHAR2(10)"}]

    await _hints("OFF", "incremental", cols, add_columns=False)
    await _hints("MAPPED", "incremental", cols, add_columns=True,
                 mappings=[{"source": "ID_TTS", "sink": "ID_TTS"}])

    assert "MOI" not in _types(catalog, "OFF") and "MOI" not in _types(catalog, "MAPPED")


@pytest.mark.asyncio
async def test_new_columns_land_on_any_table(catalog, monkeypatch):
    _number_table(catalog, "INC_ADD")

    async def _no_refresh(*_a):
        return None

    monkeypatch.setattr(heal, "refresh_starrocks", _no_refresh)
    cols = [{"name": "ID_TTS", "data_type": "NUMBER(10,0)"}, {"name": "TAMTHU_TONG", "data_type": "NUMBER"}]

    await _hints("INC_ADD", "incremental", cols, add_columns=True)

    assert _types(catalog, "INC_ADD")["TAMTHU_TONG"] == "decimal(38, 18)"


@pytest.mark.asyncio
async def test_a_type_change_waits_for_a_person_outside_a_full_load(catalog):
    _number_table(catalog, "INC_TXT")

    await _hints("INC_TXT", "incremental", REDESIGNED[:2], snapshot=SNAPSHOT)

    assert _types(catalog, "INC_TXT")["ID_TTS"] == "long"
