"""Projections that follow an adopted lake target, and dictionary columns
for tables the catalog cache lacks.

Both exist for lake targets that were not created by the pipeline (the Spark
copies in raw_daily store NUMBER(1,0) as decimal(38,0)): SeaTunnel reads
NUMBER(1,0) as BOOLEAN and the write fails with "Cannot convert to BigDecimal:
java.lang.Boolean" (BSS, 2026-09-27).
"""
import asyncio
from types import SimpleNamespace

import pytest

from app.services.codegen import source_columns
from app.services.codegen.seatunnel_generator import _oracle_explicit_select

COLS = [
    {"name": "IS_ACTIVE", "data_type": "NUMBER(1,0)"},
    {"name": "AMOUNT", "data_type": "NUMBER"},
    {"name": "NAME", "data_type": "VARCHAR2(50)"},
]


class TestTargetProjection:
    def test_hints_change_only_the_marked_columns(self):
        cols = [
            {"name": "IS_ACTIVE", "data_type": "NUMBER(1,0)", "target_cast": "NUMBER(38,0)"},
            {"name": "NGAY_CN", "data_type": "DATE", "target_projection": "text_date"},
            {"name": "AMOUNT", "data_type": "NUMBER"},
        ]
        assert _oracle_explicit_select(cols) == (
            'CAST(src."IS_ACTIVE" AS NUMBER(38,0)) AS "IS_ACTIVE", '
            "TO_CHAR(src.\"NGAY_CN\", 'YYYY-MM-DD HH24:MI:SS') AS \"NGAY_CN\", "
            'CAST(src."AMOUNT" AS NUMBER(38,18)) AS "AMOUNT"'
        )

    def test_without_hints_nothing_changes(self):
        sql = _oracle_explicit_select(COLS)
        assert sql == 'src."IS_ACTIVE", CAST(src."AMOUNT" AS NUMBER(38,18)) AS "AMOUNT", src."NAME"'


class _Catalog:
    def __init__(self, schemas):
        self.schemas = schemas

    def load_table(self, ident):
        from pyiceberg.exceptions import NoSuchTableError

        if ident not in self.schemas:
            raise NoSuchTableError(str(ident))
        return SimpleNamespace(schema=lambda: self.schemas[ident])


def _hints(monkeypatch, schemas, tables, cols_map):
    import app.integrations.iceberg_client as ic

    monkeypatch.setattr(ic, "get_iceberg_catalog", lambda: _Catalog(schemas))
    asyncio.run(source_columns.apply_lake_target_hints(tables, cols_map, "raw_daily"))


class TestLakeTargetHints:
    def _schema(self, **fields):
        from pyiceberg.schema import Schema
        from pyiceberg.types import NestedField

        return Schema(*[NestedField(i + 1, n, t, required=False) for i, (n, t) in enumerate(fields.items())])

    def test_adopted_spark_types_are_marked(self, monkeypatch):
        from pyiceberg.types import DecimalType, DoubleType, IntegerType, LongType, StringType

        schema = self._schema(
            NGAY_CN=StringType(), IS_ACTIVE=DecimalType(38, 0), KYHOADON=LongType(),
            PHANVUNG_ID=IntegerType(), TEN=StringType(), KINHDO=DoubleType(), TIEN=DoubleType(),
        )
        cols = [
            {"name": "NGAY_CN", "data_type": "DATE"},
            {"name": "IS_ACTIVE", "data_type": "NUMBER(1,0)"},
            {"name": "KYHOADON", "data_type": "NUMBER(8,0)"},
            {"name": "PHANVUNG_ID", "data_type": "NUMBER(2,0)"},
            {"name": "TEN", "data_type": "VARCHAR2(10)"},
            {"name": "KINHDO", "data_type": "FLOAT"},
            {"name": "TIEN", "data_type": "NUMBER"},
        ]
        cols_map = {("TINHCUOC", "DBTB_NV"): cols}
        _hints(monkeypatch, {("raw_daily", "BSS_TINHCUOC_DBTB_NV"): schema},
               [SimpleNamespace(source_schema="TINHCUOC", source_table="DBTB_NV",
                                sink_table="BSS_TINHCUOC_DBTB_NV")], cols_map)
        by = {c["name"]: c for c in cols}
        assert by["NGAY_CN"]["target_projection"] == "text_date"
        assert by["IS_ACTIVE"]["target_cast"] == "NUMBER(38,0)"
        assert by["KYHOADON"]["target_cast"] == "NUMBER(18,0)"
        assert by["KINHDO"]["target_cast"] == by["TIEN"]["target_cast"] == "BINARY_DOUBLE"
        assert "target_cast" not in by["PHANVUNG_ID"] and "target_cast" not in by["TEN"]

    def test_pipeline_created_types_and_new_tables_are_left_alone(self, monkeypatch):
        from pyiceberg.types import BooleanType, TimestamptzType

        schema = self._schema(NGAY_CN=TimestamptzType(), IS_ACTIVE=BooleanType())
        cols = [{"name": "NGAY_CN", "data_type": "DATE"}, {"name": "IS_ACTIVE", "data_type": "NUMBER(1,0)"}]
        new_cols = [{"name": "NGAY_CN", "data_type": "DATE"}]
        cols_map = {("CSS", "A"): cols, ("CSS", "B"): new_cols}
        _hints(monkeypatch, {("raw_daily", "BSS_CSS_A"): schema},
               [SimpleNamespace(source_schema="CSS", source_table="A", sink_table="BSS_CSS_A"),
                SimpleNamespace(source_schema="CSS", source_table="B", sink_table="BSS_CSS_B")], cols_map)
        assert all(set(c) == {"name", "data_type"} for c in cols + new_cols)

    def test_one_digit_numbers_are_read_as_numbers_where_the_target_allows(self, monkeypatch):
        """NUMBER(1) read as BOOLEAN turns 2..9 into true (DBTB_NHANVIEN_CS.LOAI, 04/10)."""
        from pyiceberg.types import BooleanType, DecimalType, IntegerType, LongType

        def _cols():
            return [
                {"name": "LOAI", "data_type": "NUMBER(1,0)"},
                {"name": "FLAG", "data_type": "NUMBER(1)"},
                {"name": "KIEU", "data_type": "NUMBER"},
                {"name": "TIEN", "data_type": "NUMBER"},
                {"name": "TEN", "data_type": "VARCHAR2(10)"},
            ]

        profile = {"columns": {"KIEU": {"p": 1, "s": 0}, "TIEN": {"p": 12, "s": 2}}}
        new_cols, int_cols, long_cols, dec_cols, bool_cols = (_cols() for _ in range(5))
        schemas = {
            ("raw_daily", "T_INT"): self._schema(LOAI=IntegerType(), FLAG=IntegerType(), KIEU=IntegerType()),
            ("raw_daily", "T_LONG"): self._schema(LOAI=LongType(), FLAG=LongType(), KIEU=LongType()),
            ("raw_daily", "T_DEC"): self._schema(LOAI=DecimalType(10, 0), FLAG=DecimalType(1, 0), KIEU=DecimalType(38, 0)),
            ("raw_daily", "T_BOOL"): self._schema(LOAI=BooleanType(), FLAG=BooleanType(), KIEU=BooleanType()),
        }
        tables, cols_map = [], {}
        for name, cols in (("T_NEW", new_cols), ("T_INT", int_cols), ("T_LONG", long_cols),
                           ("T_DEC", dec_cols), ("T_BOOL", bool_cols)):
            tables.append(SimpleNamespace(source_schema="S", source_table=name, sink_table=name,
                                          numeric_profile=profile))
            cols_map[("S", name)] = cols
        _hints(monkeypatch, schemas, tables, cols_map)

        def _casts(cols):
            return {c["name"]: c.get("target_cast") for c in cols}

        assert _casts(new_cols) == {"LOAI": "NUMBER(2,0)", "FLAG": "NUMBER(2,0)", "KIEU": "NUMBER(2,0)",
                                    "TIEN": None, "TEN": None}
        assert _casts(int_cols) == {"LOAI": "NUMBER(2,0)", "FLAG": "NUMBER(2,0)", "KIEU": "NUMBER(2,0)",
                                    "TIEN": None, "TEN": None}
        assert _casts(long_cols) == {"LOAI": "NUMBER(18,0)", "FLAG": "NUMBER(18,0)", "KIEU": "NUMBER(18,0)",
                                     "TIEN": None, "TEN": None}
        assert _casts(dec_cols) == {"LOAI": "NUMBER(10,0)", "FLAG": "NUMBER(1,0)", "KIEU": "NUMBER(38,0)",
                                    "TIEN": None, "TEN": None}
        # A boolean column cannot take a number: keep the old read until it is converted.
        assert _casts(bool_cols) == {"LOAI": None, "FLAG": None, "KIEU": None, "TIEN": None, "TEN": None}

    def test_the_number_projection_is_an_integer_cast(self):
        cols = [{"name": "LOAI", "data_type": "NUMBER(1,0)", "target_cast": "NUMBER(2,0)"}]
        assert _oracle_explicit_select(cols) == 'CAST(src."LOAI" AS NUMBER(2,0)) AS "LOAI"'

    def test_catalog_failure_changes_nothing(self, monkeypatch):
        import app.integrations.iceberg_client as ic

        def _down():
            raise OSError("catalog down")

        monkeypatch.setattr(ic, "get_iceberg_catalog", _down)
        cols = [{"name": "NGAY_CN", "data_type": "DATE"}]
        asyncio.run(source_columns.apply_lake_target_hints(
            [SimpleNamespace(source_schema="CSS", source_table="A", sink_table="X")],
            {("CSS", "A"): cols}, "raw_daily"))
        assert cols == [{"name": "NGAY_CN", "data_type": "DATE"}]


class _Cursor:
    def __init__(self, rows):
        self.rows, self.calls = rows, []

    def execute(self, sql, binds):
        self.calls.append(binds)

    def fetchall(self):
        return self.rows.get((self.calls[-1]["o"], self.calls[-1]["t"]), [])


class _Db:
    def __init__(self, rows):
        self.cur = _Cursor(rows)
        self.closed = False

    def cursor(self):
        return self.cur

    def close(self):
        self.closed = True


def _table(schema, table):
    return SimpleNamespace(source_schema=schema, source_table=table)


def _run(conn, tables, cols_map, monkeypatch, db):
    import app.services.catalog_crawler as crawler

    monkeypatch.setattr(crawler, "_oracle_open_db", lambda c: db)
    asyncio.run(source_columns.fill_uncached_oracle_columns(conn, tables, cols_map))


class TestDictionaryFallback:
    ORACLE = SimpleNamespace(id="c1", db_type="oracle")

    def test_reads_only_the_uncached_tables(self, monkeypatch):
        db = _Db({("BCSS", "VI_KM"): [("IS_ACTIVE", "NUMBER", 22, 1, 0, "N"),
                                       ("TEN", "VARCHAR2", 200, None, None, "Y")]})
        cols_map = {("CSS", "DUAN"): [{"name": "X"}]}
        _run(self.ORACLE, [_table("CSS", "DUAN"), _table("BCSS", "VI_KM")], cols_map, monkeypatch, db)
        assert db.cur.calls == [{"o": "BCSS", "t": "VI_KM"}]
        assert cols_map[("BCSS", "VI_KM")] == [
            {"name": "IS_ACTIVE", "data_type": "NUMBER(1,0)", "nullable": False,
             "is_primary_key": False, "is_indexed": False, "index_health": "unknown",
             "is_partition_key": False},
            {"name": "TEN", "data_type": "VARCHAR2(200)", "nullable": True,
             "is_primary_key": False, "is_indexed": False, "index_health": "unknown",
             "is_partition_key": False},
        ]
        assert db.closed

    def test_other_sources_and_fully_cached_runs_do_not_connect(self, monkeypatch):
        import app.services.catalog_crawler as crawler

        def _boom(c):
            raise AssertionError("must not connect")

        monkeypatch.setattr(crawler, "_oracle_open_db", _boom)
        cached = {("CSS", "DUAN"): [{"name": "X"}]}
        asyncio.run(source_columns.fill_uncached_oracle_columns(
            SimpleNamespace(id="c2", db_type="postgresql"), [_table("public", "t")], {}))
        asyncio.run(source_columns.fill_uncached_oracle_columns(
            self.ORACLE, [_table("CSS", "DUAN")], cached))

    def test_a_dictionary_failure_keeps_the_old_fallback(self, monkeypatch):
        import app.services.catalog_crawler as crawler

        def _down(c):
            raise OSError("listener down")

        monkeypatch.setattr(crawler, "_oracle_open_db", _down)
        cols_map: dict = {}
        asyncio.run(source_columns.fill_uncached_oracle_columns(
            self.ORACLE, [_table("BCSS", "VI_KM")], cols_map))
        assert cols_map == {}
