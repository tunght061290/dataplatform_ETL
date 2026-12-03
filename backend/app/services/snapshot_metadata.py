"""HRM snapshot metadata: the file that declares every table and column.

Parsing and the value-casting rules are the SS loader's, unchanged, so a
snapshot reads the same on both deployments. What differs is the target type:
columns become Iceberg types (`iceberg_type`), and `to_iceberg` adds the range
checks a SingleStore column enforced by itself (int32, decimal precision and
scale) so a value that does not fit becomes a DQ row instead of failing the
whole Parquet file.
"""
from __future__ import annotations

import csv
import io
import re
from collections import defaultdict
from datetime import date, datetime, time, timezone
from decimal import Decimal, InvalidOperation
from typing import Any

from app.services.snapshot_contract import SnapshotTargetConfig, validate_identifier

INT_RE = re.compile(r"^[+-]?\d+$")
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
DATETIME_RE = re.compile(r"^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(\.\d{1,6})?$")
TIME_RE = re.compile(r"^\d{2}:\d{2}:\d{2}(\.\d{1,6})?$")
REQUIRED_METADATA = {
    "table_schema", "table_name", "ordinal_position", "column_name",
    "data_type", "udt_name", "character_maximum_length", "numeric_precision",
    "numeric_scale", "datetime_precision",
}
# Unconstrained PostgreSQL numeric. Measured on HRM (25/09): at most 8
# integer and 16 fractional digits; SS used DECIMAL(65,30).
UNBOUNDED_DECIMAL = (38, 18)
_INT32 = (-(2**31), 2**31 - 1)
_INT64 = (-(2**63), 2**63 - 1)

# Type names that only appear when the source dumped its catalog verbatim
# instead of mapping to PostgreSQL names. `typed_type` would quietly fall
# through to LONGTEXT for every one of them, so the whole table loses its types
# while the run still reconciles MATCH on row counts. Names shared with
# PostgreSQL (`text`, `date`, `bit`, `timestamp`) are deliberately absent.
FOREIGN_TYPE_DIALECTS: dict[str, str] = {
    "varchar2": "Oracle", "nvarchar2": "Oracle", "number": "Oracle",
    "clob": "Oracle", "nclob": "Oracle", "binary_float": "Oracle",
    "binary_double": "Oracle", "rowid": "Oracle", "urowid": "Oracle",
    "long": "Oracle", "raw": "Oracle", "long raw": "Oracle",
    "nvarchar": "SQL Server", "nchar": "SQL Server", "ntext": "SQL Server",
    "datetime2": "SQL Server", "datetimeoffset": "SQL Server",
    "smalldatetime": "SQL Server", "money": "SQL Server",
    "smallmoney": "SQL Server", "uniqueidentifier": "SQL Server",
    "image": "SQL Server", "int": "SQL Server", "varbinary": "SQL Server",
    "tinyint": "MySQL hoặc SQL Server", "datetime": "MySQL hoặc SQL Server",
    "decimal": "MySQL hoặc SQL Server", "float": "MySQL hoặc SQL Server",
    "blob": "MySQL hoặc Oracle",
    "mediumint": "MySQL", "longtext": "MySQL", "mediumtext": "MySQL",
    "tinytext": "MySQL", "enum": "MySQL", "set": "MySQL",
    "longblob": "MySQL", "mediumblob": "MySQL", "tinyblob": "MySQL",
    "double": "MySQL", "year": "MySQL", "unsigned": "MySQL",
}


def foreign_type_dialect(row: dict[str, str]) -> str | None:
    """Name the source DB whose native type names leaked into the metadata."""
    for value in (row.get("data_type"), row.get("udt_name")):
        if not value:
            continue
        # Oracle prints precision inline, e.g. "NUMBER(10,2)".
        name = re.sub(r"\(.*", "", value.strip()).strip().casefold()
        dialect = FOREIGN_TYPE_DIALECTS.get(name)
        if dialect:
            return dialect
    return None


def header_metadata(
    headers: dict[str, list[str]],
    source_schema: str = "public",
    delimiter: str = "|",
) -> str:
    """A metadata file for a source that ships none: one text column per
    header field, in header order. It goes through `parse_metadata` like a
    real one, so names are validated and the schema hash covers the headers.
    """
    out = io.StringIO()
    writer = csv.writer(out, delimiter=delimiter, quotechar='"', lineterminator="\n")
    fields = sorted(REQUIRED_METADATA)
    writer.writerow(fields)
    for table, columns in sorted(headers.items()):
        for position, column in enumerate(columns, 1):
            row = {
                "table_schema": source_schema, "table_name": table,
                "ordinal_position": str(position), "column_name": column,
                "data_type": "text", "udt_name": "text",
            }
            writer.writerow([row.get(name, "") for name in fields])
    return out.getvalue()


def parse_metadata(
    text: str,
    target: SnapshotTargetConfig | None = None,
    source_schema: str = "public",
    *,
    delimiter: str = "|",
    null_marker: str = r"\N",
) -> dict[str, list[dict[str, str]]]:
    """Normalize the metadata file (an `information_schema.columns` export)
    entirely in memory.

    `source_schema` is the schema/owner the source exports under: 'public' for
    Postgres, 'dbo' for SQL Server, the owner name for Oracle.
    """
    reader = csv.DictReader(io.StringIO(text), delimiter=delimiter, quotechar='"')
    fields = set(reader.fieldnames or [])
    missing = sorted(REQUIRED_METADATA - fields)
    if missing:
        raise RuntimeError(f"Metadata thiếu cột: {', '.join(missing)}")

    grouped: dict[str, list[dict[str, str]]] = defaultdict(list)
    seen: dict[tuple[str, int, str], dict[str, str]] = {}
    schemas_present: set[str] = set()
    for raw in reader:
        row = {key: ("" if value in (None, null_marker) else value) for key, value in raw.items()}
        schemas_present.add(row["table_schema"])
        if row["table_schema"] != source_schema:
            continue
        table = row["table_name"]
        column = row["column_name"]
        validate_identifier(table, "Tên bảng nguồn")
        validate_identifier(column, "Tên cột nguồn")
        try:
            ordinal = int(row["ordinal_position"])
        except ValueError as exc:
            raise RuntimeError(f"ordinal_position không hợp lệ: {table}.{column}") from exc
        if ordinal <= 0:
            raise RuntimeError(f"ordinal_position phải > 0: {table}.{column}")
        key = (table.casefold(), ordinal, column.casefold())
        previous = seen.get(key)
        if previous is not None:
            if previous != row:
                raise RuntimeError(f"Metadata trùng nhưng khác nội dung: {table}.{column}")
            continue  # historical exports may contain exact duplicate rows
        seen[key] = row
        grouped[table].append(row)

    if not grouped:
        # Name the schemas the file does carry: picking the wrong one is the
        # most common mistake when onboarding a source that is not Postgres.
        found = ", ".join(sorted(x for x in schemas_present if x)) or "(rỗng)"
        raise RuntimeError(
            f"Metadata không có bảng nào thuộc schema {source_schema!r}. "
            f"Schema có trong file: {found}. "
            "Sửa 'Schema nguồn' trong cấu hình pipeline cho khớp."
        )
    folded_tables = [name.casefold() for name in grouped]
    if len(folded_tables) != len(set(folded_tables)):
        raise RuntimeError("Metadata có tên bảng trùng nhau khi không phân biệt hoa/thường")
    foreign: dict[str, list[str]] = defaultdict(list)
    for table, rows in grouped.items():
        for row in rows:
            dialect = foreign_type_dialect(row)
            if dialect:
                foreign[dialect].append(
                    f"{table}.{row['column_name']} ({row['data_type'] or row['udt_name']})"
                )
    if foreign:
        dialect = max(foreign, key=lambda name: len(foreign[name]))
        columns = sorted(set(item for items in foreign.values() for item in items))
        raise RuntimeError(
            f"Metadata dùng tên kiểu của {dialect} ở {len(columns)} cột, "
            f"ví dụ: {', '.join(columns[:5])}. "
            "Nền tảng chỉ nhận tên kiểu PostgreSQL; nạp như hiện tại sẽ biến "
            "mọi cột thành text và mất kiểu dữ liệu. Hãy yêu cầu phía nguồn "
            "ánh xạ sang tên kiểu PostgreSQL khi xuất information_schema_columns.csv."
        )
    for table, rows in grouped.items():
        rows.sort(key=lambda item: int(item["ordinal_position"]))
        ordinals = [int(row["ordinal_position"]) for row in rows]
        if len(ordinals) != len(set(ordinals)):
            raise RuntimeError(f"Metadata trùng ordinal_position ở bảng {table}")
        folded_columns = [row["column_name"].casefold() for row in rows]
        if len(folded_columns) != len(set(folded_columns)):
            raise RuntimeError(f"Metadata trùng tên cột ở bảng {table}")
        if target is not None:
            for table_name in (
                target.raw_table(table),
                target.current_table(table),
                target.history_table(table),
            ):
                validate_identifier(table_name, "Tên bảng đích")
    return dict(sorted(grouped.items()))


def _is_string(meta: dict[str, str]) -> bool:
    return meta["data_type"] in {"character varying", "text"} or meta["udt_name"] in {"varchar", "text"}


def cast_value(value: str | None, meta: dict[str, str]):
    if value is None or (value == "" and not _is_string(meta)):
        return None, None
    data_type, udt = meta["data_type"], meta["udt_name"]
    try:
        if _is_string(meta): return value, None
        if data_type == "boolean" or udt == "bool":
            return (value, None) if value in {"t", "f", "true", "false", "TRUE", "FALSE"} else (None, ("INVALID_BOOLEAN", "boolean không hợp lệ"))
        if data_type in {"integer", "bigint", "smallint"} or udt in {"int2", "int4", "int8"}:
            return (int(value), None) if INT_RE.fullmatch(value) else (None, ("INVALID_INTEGER", "integer không hợp lệ"))
        if data_type == "numeric":
            try: return Decimal(value), None
            except InvalidOperation: return None, ("INVALID_NUMERIC", "numeric không hợp lệ")
        if data_type in {"double precision", "real"} or udt in {"float4", "float8"}: return float(value), None
        if data_type == "date" or udt == "date":
            if not DATE_RE.fullmatch(value): return None, ("INVALID_DATE_FORMAT", "date phải là YYYY-MM-DD")
            parsed = date.fromisoformat(value)
            return (parsed, None) if parsed.year >= 1000 else (None, ("OUT_OF_TARGET_RANGE", "date year < 1000"))
        if data_type == "timestamp without time zone" or udt == "timestamp":
            if not DATETIME_RE.fullmatch(value): return None, ("INVALID_TIMESTAMP_FORMAT", "timestamp không hợp lệ")
            parsed = datetime.fromisoformat(value.replace("T", " "))
            return (parsed, None) if parsed.year >= 1000 else (None, ("OUT_OF_TARGET_RANGE", "timestamp year < 1000"))
        if data_type == "timestamp with time zone" or udt == "timestamptz":
            parsed = datetime.fromisoformat(value.replace(" ", "T"))
            if parsed.tzinfo is None: return None, ("INVALID_TIMESTAMPTZ_FORMAT", "thiếu timezone")
            parsed = parsed.astimezone(timezone.utc).replace(tzinfo=None)
            return (parsed, None) if parsed.year >= 1000 else (None, ("OUT_OF_TARGET_RANGE", "timestamp year < 1000"))
        if data_type == "time without time zone" or udt == "time":
            if not TIME_RE.fullmatch(value): return None, ("INVALID_TIME_FORMAT", "time không hợp lệ")
            return time.fromisoformat(value), None
    except (ValueError, OverflowError) as exc:
        return None, ("INVALID_VALUE", str(exc))
    return value, None


def _decimal_shape(meta: dict[str, str]) -> tuple[int, int]:
    precision = int(meta["numeric_precision"]) if meta["numeric_precision"] else 0
    scale = int(meta["numeric_scale"]) if meta["numeric_scale"] else 0
    if not precision:
        return UNBOUNDED_DECIMAL
    precision = min(precision, 38)
    return precision, min(scale, precision)


def iceberg_type(meta: dict[str, str]):
    """The Iceberg type of a metadata column (booleans stay text, as on SS)."""
    from pyiceberg.types import (
        DateType, DecimalType, DoubleType, FloatType, IntegerType, LongType,
        StringType, TimestampType,
    )

    data_type, udt = meta["data_type"], meta["udt_name"]
    if data_type in {"integer", "smallint"} or udt in {"int4", "int2"}:
        return IntegerType()
    if data_type == "bigint" or udt == "int8":
        return LongType()
    if data_type == "double precision" or udt == "float8":
        return DoubleType()
    if data_type == "real" or udt == "float4":
        return FloatType()
    if data_type == "numeric":
        return DecimalType(*_decimal_shape(meta))
    if data_type == "date" or udt == "date":
        return DateType()
    if data_type in {"timestamp without time zone", "timestamp with time zone"} or udt in {
        "timestamp", "timestamptz",
    }:
        # timestamptz is stored as UTC wall time, exactly as SS did.
        return TimestampType()
    # text, varchar, boolean ('t'/'f'), time and arrays stay text: StarRocks
    # reads an Iceberg TIME column as unsupported.
    return StringType()


def to_iceberg(value: str | None, meta: dict[str, str]) -> tuple[Any, tuple[str, str] | None]:
    """Cast one CSV field; ``(None, (code, message))`` when it does not fit."""
    converted, issue = cast_value(value, meta)
    if issue or converted is None:
        return converted, issue
    if isinstance(converted, bool):
        return converted, None
    if isinstance(converted, int):
        low, high = _INT64 if meta["data_type"] == "bigint" or meta["udt_name"] == "int8" else _INT32
        if not low <= converted <= high:
            return None, ("OUT_OF_TARGET_RANGE", f"integer ngoài miền {low}..{high}")
        return converted, None
    if isinstance(converted, Decimal):
        precision, scale = _decimal_shape(meta)
        try:
            exact = converted.quantize(Decimal(1).scaleb(-scale))
        except InvalidOperation:
            return None, ("OUT_OF_TARGET_RANGE", f"numeric vượt decimal({precision},{scale})")
        if exact != converted or len(exact.as_tuple().digits) > precision:
            return None, ("OUT_OF_TARGET_RANGE", f"numeric vượt decimal({precision},{scale})")
        return exact, None
    if isinstance(converted, time):
        return converted.isoformat(), None
    return converted, None
