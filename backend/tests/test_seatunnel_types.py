"""Type-mapping tests: column data_type (PG/MySQL) → SeaTunnel SQL types.

Cover các tổ hợp gặp thực tế từ source_table_cache crawler:
  - PG: `pg_catalog.format_type` → "integer", "character varying(255)", ...
  - MySQL: information_schema `column_type` → "int(11)", "tinyint(1) unsigned", ...
"""
from __future__ import annotations

import pytest

from app.services.codegen.seatunnel_types import (
    map_columns_to_seatunnel,
    mysql_to_seatunnel,
    oracle_to_seatunnel,
    pg_to_seatunnel,
    sqlserver_to_seatunnel,
)


@pytest.mark.parametrize(
    "pg_type,expected",
    [
        ("integer", "INT"),
        ("int4", "INT"),
        ("bigint", "BIGINT"),
        ("smallint", "SMALLINT"),
        ("boolean", "BOOLEAN"),
        ("real", "FLOAT"),
        ("double precision", "DOUBLE"),
        ("character varying(255)", "STRING"),
        ("character varying", "STRING"),
        ("varchar(100)", "STRING"),
        ("character(10)", "STRING"),
        ("text", "STRING"),
        ("date", "DATE"),
        ("timestamp without time zone", "TIMESTAMP"),
        ("timestamp with time zone", "TIMESTAMP"),
        ("timestamptz", "TIMESTAMP"),
        ("time without time zone", "TIME"),
        ("time with time zone", "STRING"),
        ("numeric(10,2)", "DECIMAL(10,2)"),
        ("decimal(38,9)", "DECIMAL(38,9)"),
        ("numeric", "DECIMAL(38,18)"),
        ("uuid", "STRING"),
        ("json", "STRING"),
        ("jsonb", "STRING"),
        ("bytea", "BYTES"),
        ("integer[]", "STRING"),
        ("weird_custom_type", "STRING"),
        ("", "STRING"),
    ],
)
def test_pg_to_seatunnel(pg_type, expected):
    assert pg_to_seatunnel(pg_type) == expected


@pytest.mark.parametrize(
    "my_type,expected",
    [
        ("int(11)", "INT"),
        ("int", "INT"),
        ("int unsigned", "INT"),
        ("bigint(20)", "BIGINT"),
        ("bigint(20) unsigned", "BIGINT"),
        ("smallint(6)", "SMALLINT"),
        ("mediumint(9)", "INT"),
        ("tinyint(1)", "BOOLEAN"),
        ("tinyint(4)", "TINYINT"),
        ("tinyint(1) unsigned", "BOOLEAN"),
        ("varchar(255)", "STRING"),
        ("char(10)", "STRING"),
        ("text", "STRING"),
        ("longtext", "STRING"),
        ("mediumtext", "STRING"),
        ("decimal(10,2)", "DECIMAL(10,2)"),
        ("numeric(18,6)", "DECIMAL(18,6)"),
        ("float", "FLOAT"),
        ("double", "DOUBLE"),
        ("date", "DATE"),
        ("datetime", "TIMESTAMP"),
        ("timestamp", "TIMESTAMP"),
        ("time", "TIME"),
        ("year(4)", "INT"),
        ("json", "STRING"),
        ("enum('a','b')", "STRING"),
        ("set('a','b')", "STRING"),
        ("blob", "BYTES"),
        ("longblob", "BYTES"),
        ("varbinary(64)", "BYTES"),
        ("bit(1)", "BYTES"),
        ("", "STRING"),
        ("unknown_thing", "STRING"),
    ],
)
def test_mysql_to_seatunnel(my_type, expected):
    assert mysql_to_seatunnel(my_type) == expected


def test_map_columns_postgres():
    cols = [
        {"name": "id", "data_type": "bigint", "nullable": False, "is_primary_key": True},
        {"name": "title", "data_type": "character varying(200)", "nullable": True, "is_primary_key": False},
        {"name": "created_at", "data_type": "timestamp without time zone", "nullable": True, "is_primary_key": False},
    ]
    out = map_columns_to_seatunnel(cols, "postgresql")
    assert out[0]["seatunnel_type"] == "BIGINT"
    assert out[0]["is_primary_key"] is True
    assert out[1]["seatunnel_type"] == "STRING"
    assert out[2]["seatunnel_type"] == "TIMESTAMP"


def test_map_columns_mysql():
    cols = [
        {"name": "id", "data_type": "int(11) unsigned", "nullable": False, "is_primary_key": True},
        {"name": "is_active", "data_type": "tinyint(1)", "nullable": False, "is_primary_key": False},
        {"name": "amount", "data_type": "decimal(12,4)", "nullable": True, "is_primary_key": False},
    ]
    out = map_columns_to_seatunnel(cols, "mysql")
    assert out[0]["seatunnel_type"] == "INT"
    assert out[1]["seatunnel_type"] == "BOOLEAN"
    assert out[2]["seatunnel_type"] == "DECIMAL(12,4)"


@pytest.mark.parametrize(
    "ora_type,expected",
    [
        # NUMBER(p,s) — lossless decimal (tiền tệ, tỷ lệ)
        ("NUMBER(18,2)", "DECIMAL(18,2)"),       # money
        ("NUMBER(5,4)", "DECIMAL(5,4)"),         # ratio
        ("NUMBER(38,9)", "DECIMAL(38,9)"),       # max precision
        # NUMBER nguyên
        ("NUMBER(10,0)", "BIGINT"),              # p<=18 → bigint
        ("NUMBER(10)", "BIGINT"),                # scale ngầm = 0
        ("NUMBER(30,0)", "DECIMAL(30,0)"),       # p>18 → decimal
        # NUMBER floating (không precision) → giữ bản chất số, KHÔNG string/double
        ("NUMBER", "DECIMAL(38,10)"),
        # scale > precision (Oracle hợp lệ, vd 0.00012) → p_eff = scale
        ("NUMBER(2,5)", "DECIMAL(5,5)"),
        # scale âm → integer
        ("NUMBER(8,-2)", "BIGINT"),
        # chuỗi → string (bỏ length)
        ("VARCHAR2(50)", "STRING"),
        ("NVARCHAR2(255)", "STRING"),
        ("CHAR(10)", "STRING"),
        ("CLOB", "STRING"),
        # thời gian
        ("DATE", "TIMESTAMP"),                   # Oracle DATE có time-of-day
        ("TIMESTAMP(6)", "TIMESTAMP"),
        # Debezium phát WITH [LOCAL] TIME ZONE dưới dạng chuỗi ISO-8601
        # (ZonedTimestamp), không phải epoch-millis. Khai TIMESTAMP khiến Job B
        # khai field bigint và mọi giá trị rơi về epoch 1970 — đo 300/300 dòng
        # trên DB60 ngày 16/09.
        ("TIMESTAMP(6) WITH TIME ZONE", "STRING"),
        ("TIMESTAMP(6) WITH LOCAL TIME ZONE", "STRING"),
        ("INTERVAL DAY(2) TO SECOND(6)", "STRING"),
        # số thực + binary
        ("BINARY_DOUBLE", "DOUBLE"),
        ("BINARY_FLOAT", "FLOAT"),
        # Oracle FLOAT là subtype của NUMBER nên decimal.handling.mode=string
        # phát ra JSON string; khai DOUBLE làm deserializer bỏ giá trị và cột
        # về 0 — đo 300/300 dòng. Đi cùng nhánh string→CAST như NUMBER trần.
        ("FLOAT(126)", "DECIMAL(38,10)"),
        ("FLOAT", "DECIMAL(38,10)"),
        ("BLOB", "BYTES"),
        ("RAW(16)", "BYTES"),
        ("ROWID", "STRING"),
        # unknown → fail-safe string
        ("SDO_GEOMETRY", "STRING"),
        ("", "STRING"),
    ],
)
def test_oracle_to_seatunnel(ora_type, expected):
    assert oracle_to_seatunnel(ora_type) == expected


def test_map_columns_oracle():
    cols = [
        {"name": "ACCOUNT_ID", "data_type": "NUMBER(12,0)", "nullable": False, "is_primary_key": True},
        {"name": "BALANCE", "data_type": "NUMBER(18,2)", "nullable": False, "is_primary_key": False},
        {"name": "RATE", "data_type": "NUMBER", "nullable": True, "is_primary_key": False},
        {"name": "CUST_NAME", "data_type": "VARCHAR2(200)", "nullable": True, "is_primary_key": False},
        {"name": "OPENED_AT", "data_type": "DATE", "nullable": True, "is_primary_key": False},
    ]
    out = map_columns_to_seatunnel(cols, "oracle")
    assert out[0]["seatunnel_type"] == "BIGINT"
    assert out[1]["seatunnel_type"] == "DECIMAL(18,2)"   # money lossless
    assert out[2]["seatunnel_type"] == "DECIMAL(38,10)"  # floating → numeric
    assert out[3]["seatunnel_type"] == "STRING"
    assert out[4]["seatunnel_type"] == "TIMESTAMP"
    assert out[0]["is_primary_key"] is True


@pytest.mark.parametrize(
    "ss_type,expected",
    [
        ("bigint", "BIGINT"),
        ("int", "INT"),
        ("smallint", "INT"),
        ("tinyint", "INT"),
        ("bit", "BOOLEAN"),
        ("decimal(18,2)", "DECIMAL(18,2)"),     # money lossless
        ("numeric(38,10)", "DECIMAL(38,10)"),
        ("money", "DECIMAL(19,4)"),
        ("smallmoney", "DECIMAL(10,4)"),
        ("float", "DOUBLE"),
        ("real", "FLOAT"),
        ("nvarchar(120)", "STRING"),
        ("varchar(20)", "STRING"),
        ("char(5)", "STRING"),
        ("uniqueidentifier", "STRING"),
        ("date", "DATE"),
        ("time", "TIME"),
        ("datetime2", "TIMESTAMP"),
        ("datetimeoffset", "TIMESTAMP"),
        ("varbinary(max)", "BYTES"),
    ],
)
def test_sqlserver_to_seatunnel(ss_type, expected):
    assert sqlserver_to_seatunnel(ss_type) == expected


def test_map_columns_sqlserver():
    cols = [
        {"name": "order_id", "data_type": "bigint", "nullable": False, "is_primary_key": True},
        {"name": "amount", "data_type": "decimal(18,2)", "nullable": False, "is_primary_key": False},
        {"name": "status", "data_type": "varchar(20)", "nullable": True, "is_primary_key": False},
        {"name": "ordered_at", "data_type": "datetime2", "nullable": True, "is_primary_key": False},
    ]
    out = map_columns_to_seatunnel(cols, "sqlserver")
    assert out[0]["seatunnel_type"] == "BIGINT"
    assert out[1]["seatunnel_type"] == "DECIMAL(18,2)"
    assert out[2]["seatunnel_type"] == "STRING"
    assert out[3]["seatunnel_type"] == "TIMESTAMP"
    assert out[0]["is_primary_key"] is True
