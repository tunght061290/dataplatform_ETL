"""Map column type strings từ source_table_cache → SeaTunnel SQL types.

Job B (Kafka → Iceberg) cần schema TƯỜNG MINH ở Kafka source (debezium_json
KHÔNG tự suy như CDC source). source_table_cache lưu `data_type` raw:
  - PG : `pg_catalog.format_type(atttypid, atttypmod)` → "integer",
         "character varying(255)", "timestamp without time zone", ...
  - MySQL: `column_type` từ information_schema → "int(11)", "varchar(255)",
           "tinyint(1) unsigned", ...

SeaTunnel SQL types (2.3.8 docs/concept/sql-type-mapping):
  STRING, INT, BIGINT, SMALLINT, TINYINT, BOOLEAN, FLOAT, DOUBLE,
  DECIMAL(p,s), DATE, TIME, TIMESTAMP, BYTES.
(Phức tạp hơn ARRAY<>/MAP<>/ROW<> chưa hỗ trợ — gặp thì fallback STRING.)

Decisions:
  - JSON/JSONB/UUID/ENUM → STRING (debezium serialize ra string an toàn).
  - PG `time with time zone` → STRING (SeaTunnel TIME không hỗ trợ tz).
  - MySQL `tinyint(1)` → BOOLEAN (convention Debezium).
  - Unknown → STRING (fail-safe; log warning ở caller).
"""
from __future__ import annotations

import re

# ── PG type → SeaTunnel ──────────────────────────────────────────────────
_PG_SIMPLE = {
    "smallint": "SMALLINT",
    "int2": "SMALLINT",
    "integer": "INT",
    "int": "INT",
    "int4": "INT",
    "bigint": "BIGINT",
    "int8": "BIGINT",
    "boolean": "BOOLEAN",
    "bool": "BOOLEAN",
    "real": "FLOAT",
    "float4": "FLOAT",
    "double precision": "DOUBLE",
    "float8": "DOUBLE",
    "date": "DATE",
    "bytea": "BYTES",
    # tz-aware/-naive cùng map TIMESTAMP (SeaTunnel không phân biệt tz).
    "timestamp without time zone": "TIMESTAMP",
    "timestamp with time zone": "TIMESTAMP",
    "timestamptz": "TIMESTAMP",
    "timestamp": "TIMESTAMP",
    "time without time zone": "TIME",
    # tz time → STRING (SeaTunnel TIME không có offset).
    "time with time zone": "STRING",
    "timetz": "STRING",
    "time": "TIME",
    "uuid": "STRING",
    "json": "STRING",
    "jsonb": "STRING",
    "text": "STRING",
}
_PG_PREFIX_STRING = ("character varying", "varchar", "character", "char", "bpchar")
_PG_NUMERIC_RE = re.compile(r"^\s*(numeric|decimal)\s*\(\s*(\d+)\s*,\s*(\d+)\s*\)", re.I)
_PG_NUMERIC_UNPAREN_RE = re.compile(r"^\s*(numeric|decimal)\s*$", re.I)


def pg_to_seatunnel(data_type: str) -> str:
    """Map PG `format_type` output → SeaTunnel SQL type."""
    if not data_type:
        return "STRING"
    s = data_type.strip().lower()

    # Strip array brackets `int[]` → fallback STRING (SeaTunnel ARRAY phức tạp).
    if s.endswith("[]"):
        return "STRING"

    # numeric(p,s) / decimal(p,s)
    m = _PG_NUMERIC_RE.match(s)
    if m:
        return f"DECIMAL({m.group(2)},{m.group(3)})"
    if _PG_NUMERIC_UNPAREN_RE.match(s):
        return "DECIMAL(38,18)"

    if any(s.startswith(p) for p in _PG_PREFIX_STRING):
        return "STRING"

    return _PG_SIMPLE.get(s, "STRING")


# ── MySQL type → SeaTunnel ───────────────────────────────────────────────
_MY_INT_RE = re.compile(r"^\s*(\w+)\s*(?:\(\s*\d+(?:\s*,\s*\d+)?\s*\))?\s*(unsigned|signed)?\s*$", re.I)
_MY_DECIMAL_RE = re.compile(r"^\s*(decimal|numeric)\s*\(\s*(\d+)\s*,\s*(\d+)\s*\)", re.I)


def mysql_to_seatunnel(data_type: str) -> str:
    """Map MySQL `column_type` (vd: 'int(11) unsigned', 'tinyint(1)',
    'varchar(255)', 'decimal(10,2)') → SeaTunnel SQL type."""
    if not data_type:
        return "STRING"
    s = data_type.strip().lower()

    # decimal/numeric
    m = _MY_DECIMAL_RE.match(s)
    if m:
        return f"DECIMAL({m.group(2)},{m.group(3)})"

    # tinyint(1) → BOOLEAN convention
    if re.match(r"^\s*tinyint\s*\(\s*1\s*\)", s):
        return "BOOLEAN"

    # base name (loại bỏ độ rộng / unsigned)
    m = _MY_INT_RE.match(s)
    base = m.group(1) if m else s.split("(")[0].strip()

    base_map = {
        "tinyint": "TINYINT",
        "smallint": "SMALLINT",
        "mediumint": "INT",
        "int": "INT",
        "integer": "INT",
        "bigint": "BIGINT",
        "float": "FLOAT",
        "double": "DOUBLE",
        "real": "DOUBLE",
        "bit": "BYTES",
        "date": "DATE",
        "datetime": "TIMESTAMP",
        "timestamp": "TIMESTAMP",
        "time": "TIME",
        "year": "INT",
        "char": "STRING",
        "varchar": "STRING",
        "tinytext": "STRING",
        "text": "STRING",
        "mediumtext": "STRING",
        "longtext": "STRING",
        "json": "STRING",
        "enum": "STRING",
        "set": "STRING",
        "binary": "BYTES",
        "varbinary": "BYTES",
        "tinyblob": "BYTES",
        "blob": "BYTES",
        "mediumblob": "BYTES",
        "longblob": "BYTES",
        "uuid": "STRING",
    }
    return base_map.get(base, "STRING")


# ── Oracle type → SeaTunnel ──────────────────────────────────────────────
# [2026-06-10] Oracle `data_type` được crawler format sẵn (_ora_type trong
# catalog_crawler): "NUMBER(18,2)", "VARCHAR2(50)", "NUMBER" (floating),
# "DATE", "TIMESTAMP(6)", "TIMESTAMP(6) WITH TIME ZONE", "BINARY_DOUBLE"...
#
# BANKING-SAFE: Oracle NUMBER precision tối đa = 38 = Iceberg decimal precision
# tối đa → MỌI NUMBER(p,s) khai báo vừa khít LOSSLESS vào DECIMAL(p,s). Floating
# NUMBER (không precision) → DECIMAL(38,10) giữ ĐÚNG bản chất số (KHÔNG string,
# KHÔNG double — double chỉ ~15-17 chữ số chính xác → mất mát). Dùng KÈM Debezium
# `decimal.handling.mode=string` để giá trị về text chính xác rồi CAST DECIMAL(p,s).
_ORACLE_FLOATING_NUMBER = "DECIMAL(38,10)"  # NUMBER không khai báo precision
_ORA_NUMBER_RE = re.compile(r"^\s*number\s*\(\s*(\d+)\s*(?:,\s*(-?\d+)\s*)?\)", re.I)
_ORA_NUMBER_BARE_RE = re.compile(r"^\s*number\s*$", re.I)


def oracle_to_seatunnel(data_type: str) -> str:
    """Map Oracle data_type (đã format kiểu 'NUMBER(18,2)', 'VARCHAR2(50)') →
    SeaTunnel SQL type. Xem docstring khối ở trên cho quy tắc banking-safe."""
    if not data_type:
        return "STRING"
    low = data_type.strip().lower()

    # NUMBER(p[,s]) — lossless decimal (Oracle max p=38 = Iceberg max).
    m = _ORA_NUMBER_RE.match(low)
    if m:
        p = int(m.group(1))
        scale = int(m.group(2)) if m.group(2) is not None else 0
        if scale < 0:
            # [2026-06-11 numeric fidelity] NUMBER(p,-s): giá trị thật có tới
            # p+|s| chữ số nguyên (vd NUMBER(5,-2) chứa 9999900). Clamp scale=0
            # mà GIỮ p là mất |s| chữ số → phải nới precision.
            p = min(38, p + abs(scale))
            scale = 0
        scale = min(scale, 38)
        p_eff = min(max(p, scale), 38)  # Iceberg yêu cầu scale ≤ precision
        if scale == 0:
            return "BIGINT" if p_eff <= 18 else f"DECIMAL({p_eff},0)"
        return f"DECIMAL({p_eff},{scale})"
    # NUMBER floating (không precision) → giữ bản chất số.
    if _ORA_NUMBER_BARE_RE.match(low):
        return _ORACLE_FLOATING_NUMBER

    base = low.split("(")[0].strip()  # bỏ độ rộng + qualifier (WITH TIME ZONE...)

    # TIMESTAMP WITH [LOCAL] TIME ZONE đi qua Debezium dưới dạng chuỗi ISO-8601
    # (io.debezium.time.ZonedTimestamp), KHÔNG phải epoch-millis như TIMESTAMP
    # trần. Khai TIMESTAMP ở đây khiến Job B khai field bigint và giá trị bị
    # parse hỏng về epoch 1970 — đo được 300/300 dòng ngày 16/09. Giữ STRING để
    # bảo toàn cả thời điểm lẫn offset.
    if base.startswith("timestamp"):
        if "time zone" in low:
            return "STRING"
        return "TIMESTAMP"
    if base == "date":
        return "TIMESTAMP"  # Oracle DATE mang cả time-of-day → timestamp.
    if base.startswith("interval"):
        return "STRING"

    return {
        "varchar2": "STRING", "nvarchar2": "STRING", "varchar": "STRING",
        "char": "STRING", "nchar": "STRING",
        "clob": "STRING", "nclob": "STRING", "long": "STRING",
        "rowid": "STRING", "urowid": "STRING", "bfile": "STRING",
        # Oracle FLOAT là subtype của NUMBER, nên decimal.handling.mode=string
        # phát nó ra JSON string. Khai DOUBLE khiến deserializer bỏ giá trị và
        # cột về 0 — đo được 300/300 dòng ngày 16/09. Đi cùng đường với NUMBER
        # trần để dùng nhánh string→CAST đã được chứng minh.
        "float": _ORACLE_FLOATING_NUMBER,
        # BINARY_FLOAT/BINARY_DOUBLE là số nhị phân thật, Debezium phát JSON
        # number — giữ nguyên kiểu float.
        "binary_float": "FLOAT",
        "binary_double": "DOUBLE",
        "blob": "BYTES", "raw": "BYTES", "long raw": "BYTES",
    }.get(base, "STRING")


_MSSQL_DECIMAL_RE = re.compile(r"^\s*(decimal|numeric)\s*\(\s*(\d+)\s*,\s*(\d+)\s*\)", re.I)
_MSSQL_DECIMAL_UNPAREN_RE = re.compile(r"^\s*(decimal|numeric)\s*$", re.I)


def sqlserver_to_seatunnel(data_type: str) -> str:
    """Map SQL Server data_type → SeaTunnel SQL type (banking-safe, mirror Debezium
    JSON debezium_json). decimal/numeric/money → DECIMAL lossless (tiền tệ KHÔNG
    được mất scale); int family → BIGINT/INT; nvarchar/varchar bỏ length (chuẩn)."""
    if not data_type:
        return "STRING"
    low = data_type.strip().lower()
    base = low.split("(")[0].strip()

    m = _MSSQL_DECIMAL_RE.match(low)
    if m:
        p = min(int(m.group(2)), 38)
        s = min(int(m.group(3)), p)
        return f"DECIMAL({p},{s})"
    if _MSSQL_DECIMAL_UNPAREN_RE.match(low):
        return "DECIMAL(38,18)"
    # MONEY/SMALLMONEY = decimal cố định scale 4 (Debezium → DECIMAL(19/10,4)).
    if base == "money":
        return "DECIMAL(19,4)"
    if base == "smallmoney":
        return "DECIMAL(10,4)"

    if base in ("bit",):
        return "BOOLEAN"
    if base in ("tinyint", "smallint", "int"):
        return "INT"
    if base == "bigint":
        return "BIGINT"
    if base in ("real",):
        return "FLOAT"
    if base in ("float",):
        return "DOUBLE"
    if base in ("date",):
        return "DATE"
    if base in ("time",):
        return "TIME"
    if base in ("datetime", "datetime2", "smalldatetime", "datetimeoffset"):
        # datetimeoffset có tz nhưng SeaTunnel TIMESTAMP không phân biệt — chấp nhận.
        return "TIMESTAMP"
    if base in ("binary", "varbinary", "image", "rowversion", "timestamp"):
        # NB: SQL Server 'timestamp' = rowversion (binary), KHÔNG phải thời gian.
        return "BYTES"
    # char/nchar/varchar/nvarchar/text/ntext/xml/uniqueidentifier/sql_variant → STRING
    return "STRING"


def map_columns_to_seatunnel(columns: list[dict], db_type: str) -> list[dict]:
    """Helper: nhận list `columns` từ source_table_cache, trả thêm
    field `seatunnel_type`. db_type ∈ {'postgresql','mysql','oracle','sqlserver'}.
    """
    if db_type == "postgresql":
        mapper = pg_to_seatunnel
    elif db_type == "oracle":
        mapper = oracle_to_seatunnel
    elif db_type == "sqlserver":
        mapper = sqlserver_to_seatunnel
    else:
        mapper = mysql_to_seatunnel
    out = []
    for c in columns:
        out.append(
            {
                "name": c["name"],
                "data_type": c.get("data_type", ""),
                "seatunnel_type": mapper(c.get("data_type", "")),
                "nullable": c.get("nullable", True),
                "is_primary_key": c.get("is_primary_key", False),
            }
        )
    return out
