"""How each source database spells what a source set reads.

The contract (``contract.py``) decides every column's type once, in one
vocabulary — the Oracle names it was first written for: ``NUMBER(p,s)``,
``VARCHAR2(n)``, ``CLOB``, ``DATE``, ``TIMESTAMP(n)``, ``BINARY_DOUBLE``,
``BLOB``, ``RAW(n)``, plus ``BOOLEAN``. A dialect turns those into its own
types and expressions, and turns its dictionary's column types into that
vocabulary (``normalize_column``), so one contract serves every source.

Oracle keeps its own reader (``contract.oracle_member_select``): its checked
casts carry codes the numeric guard decodes. The others cast every column to
one type, so each reader of a load emits exactly the same schema; a number
that does not fit the target stops the read with the column named in the
error (MySQL cannot raise from a SELECT, so there the contract refuses a
narrowing instead).
"""
from __future__ import annotations

import re
from typing import Any, Optional

SUPPORTED = ("oracle", "postgresql", "mysql", "sqlserver")
OVERFLOW_MARKER = "SOURCE_SET_OVERFLOW"


def _length(t: str, default: int = 4000) -> int:
    m = re.search(r"\((\d+)", t)
    return int(m.group(1)) if m else default


def _decimal(t: str) -> Optional[tuple[int, int]]:
    m = re.match(r"^NUMBER\((\d+),\s*(-?\d+)\)$", t.upper())
    return (int(m.group(1)), int(m.group(2))) if m else None


class Dialect:
    name = ""
    label = ""
    uppercase = False  # unquoted names are stored in upper case
    db_link = False
    checked_cast = True

    def ident(self, name: str) -> str:
        return name.upper() if self.uppercase else name

    def quote(self, name: str) -> str:
        return '"' + name.replace('"', '""') + '"'

    def table_ref(self, owner: str, table: str, db_link: Optional[str] = None) -> str:
        return f"{self.quote(owner)}.{self.quote(table)}"

    def literal(self, value: str) -> str:
        return "'" + value.replace("'", "''") + "'"

    def render(self, t: str) -> str:  # canonical type → CAST target
        raise NotImplementedError

    def display(self, t: str) -> str:  # canonical type → how the source names it
        return self.render(t)

    def cast(self, expr: str, t: str) -> str:
        return f"CAST({expr} AS {self.render(t)})"

    def to_text(self, expr: str, family: str) -> str:
        return f"CAST({expr} AS {self.render('CLOB')})"

    def checked_number(self, expr: str, p: int, s: int, marker: str, check_scale: bool) -> str:
        raise NotImplementedError

    def count_sql(self, ref: str) -> str:
        return f"SELECT COUNT(*) FROM {ref}"


class OracleDialect(Dialect):
    name, label = "oracle", "Oracle"
    uppercase = True
    db_link = True

    def table_ref(self, owner: str, table: str, db_link: Optional[str] = None) -> str:
        return f'"{owner}"."{table}"' + (f"@{db_link}" if db_link else "")

    def render(self, t: str) -> str:
        return t


class PostgresDialect(Dialect):
    name, label = "postgresql", "PostgreSQL"

    def render(self, t: str) -> str:
        u = t.upper()
        dec = _decimal(u)
        if dec:
            return f"numeric({dec[0]},{dec[1]})"
        if u == "NUMBER":
            return "numeric"
        if u in ("BINARY_DOUBLE", "BINARY_FLOAT", "FLOAT"):
            return "double precision"
        if u.startswith(("VARCHAR2(", "NVARCHAR2(", "CHAR(", "NCHAR(")):
            return f"varchar({_length(u)})"
        if u == "DATE":
            return "date"
        if u.startswith("TIMESTAMP"):
            return "timestamptz" if "TIME ZONE" in u else "timestamp"
        if u in ("BLOB", "LONG RAW") or u.startswith("RAW"):
            return "bytea"
        if u == "BOOLEAN":
            return "boolean"
        return "text"

    def to_text(self, expr: str, family: str) -> str:
        if family == "temporal":
            return f"to_char({expr}, 'YYYY-MM-DD HH24:MI:SS')"
        return f"CAST({expr} AS text)"

    def checked_number(self, expr: str, p: int, s: int, marker: str, check_scale: bool) -> str:
        # The error branch depends on the row, so the planner cannot fold it
        # into a constant and fail a read whose values all fit.
        cond = f"abs({expr}) >= 1e{p - s}"
        if check_scale:
            cond += f" OR CAST({expr} AS numeric) <> round(CAST({expr} AS numeric), {s})"
        fail = f"CAST({self.literal(marker + ' ')} || CAST({expr} AS text) AS numeric)"
        return f"CAST(CASE WHEN {cond} THEN {fail} ELSE CAST({expr} AS numeric) END AS numeric({p},{s}))"


class MySQLDialect(Dialect):
    name, label = "mysql", "MySQL"
    # A SELECT cannot raise in MySQL: CAST clips a value that does not fit.
    checked_cast = False

    def quote(self, name: str) -> str:
        return "`" + name.replace("`", "``") + "`"

    def literal(self, value: str) -> str:
        return "'" + value.replace("\\", "\\\\").replace("'", "''") + "'"

    def render(self, t: str) -> str:
        u = t.upper()
        dec = _decimal(u)
        if dec:
            return f"DECIMAL({dec[0]},{dec[1]})"
        if u == "NUMBER":
            return "DECIMAL(65,30)"
        if u.startswith(("VARCHAR2(", "NVARCHAR2(", "CHAR(", "NCHAR(")):
            return f"CHAR({_length(u)})"
        if u == "DATE":
            return "DATE"
        if u.startswith("TIMESTAMP"):
            return "DATETIME(6)"
        if u in ("BLOB", "LONG RAW") or u.startswith("RAW"):
            return "BINARY"
        return "CHAR"

    def display(self, t: str) -> str:
        u = t.upper()
        if u in ("BINARY_DOUBLE", "BINARY_FLOAT", "FLOAT"):
            return "DOUBLE"
        rendered = self.render(t)
        if rendered.startswith("CHAR("):
            return "VARCHAR" + rendered[4:]
        return {"CHAR": "LONGTEXT", "BINARY": "LONGBLOB"}.get(rendered, rendered)

    def cast(self, expr: str, t: str) -> str:
        if t.upper() in ("BINARY_DOUBLE", "BINARY_FLOAT", "FLOAT"):
            return f"({expr} + 0E0)"  # CAST(... AS DOUBLE) needs MySQL 8.0.17
        return super().cast(expr, t)

    def to_text(self, expr: str, family: str) -> str:
        if family == "temporal":
            return f"DATE_FORMAT({expr}, '%Y-%m-%d %H:%i:%s')"
        return f"CAST({expr} AS CHAR)"


class SqlServerDialect(Dialect):
    name, label = "sqlserver", "SQL Server"

    def quote(self, name: str) -> str:
        return "[" + name.replace("]", "]]") + "]"

    def literal(self, value: str) -> str:
        return "N'" + value.replace("'", "''") + "'"

    def render(self, t: str) -> str:
        u = t.upper()
        dec = _decimal(u)
        if dec:
            return f"decimal({dec[0]},{dec[1]})"
        if u == "NUMBER":
            return "decimal(38,18)"
        if u in ("BINARY_DOUBLE", "BINARY_FLOAT", "FLOAT"):
            return "float"
        if u.startswith(("VARCHAR2(", "NVARCHAR2(", "CHAR(", "NCHAR(")):
            n = _length(u)
            return f"nvarchar({n})" if n <= 4000 else "nvarchar(max)"
        if u == "DATE":
            return "date"
        if u.startswith("TIMESTAMP"):
            return "datetimeoffset(7)" if "TIME ZONE" in u else "datetime2(7)"
        if u in ("BLOB", "LONG RAW") or u.startswith("RAW"):
            return "varbinary(max)"
        if u == "BOOLEAN":
            return "bit"
        return "nvarchar(max)"

    def to_text(self, expr: str, family: str) -> str:
        if family == "temporal":
            return f"CONVERT(nvarchar(30), {expr}, 120)"
        return f"CONVERT(nvarchar(64), {expr})"

    def checked_number(self, expr: str, p: int, s: int, marker: str, check_scale: bool) -> str:
        cond = f"ABS({expr}) >= 1e{p - s}"
        if check_scale:
            cond += f" OR {expr} <> ROUND({expr}, {s})"
        fail = f"CAST({self.literal(marker + ' ')} + CONVERT(nvarchar(64), {expr}) AS int)"
        return f"CAST(CASE WHEN {cond} THEN {fail} ELSE {expr} END AS decimal({p},{s}))"

    def count_sql(self, ref: str) -> str:
        return f"SELECT COUNT_BIG(*) FROM {ref}"


_DIALECTS: dict[str, Dialect] = {
    d.name: d for d in (OracleDialect(), PostgresDialect(), MySQLDialect(), SqlServerDialect())
}


def for_db(db_type: Optional[str]) -> Dialect:
    """The dialect of a connection type; ValueError for one sets cannot read."""
    dialect = _DIALECTS.get(str(db_type or "oracle"))
    if dialect is None:
        raise ValueError(
            "Gộp nhiều bảng nguồn hỗ trợ nguồn Oracle, PostgreSQL, MySQL và SQL Server."
        )
    return dialect


# ── dictionary types → the contract's vocabulary ─────────────────────────

def _col(name: str, data_type: str, base: str, *, length=None, precision=None, scale=None,
         nullable=True, column_id=0) -> dict[str, Any]:
    return {
        "name": name, "data_type": data_type, "base_type": base,
        "data_length": int(length) if length is not None else None,
        "precision": int(precision) if precision is not None else None,
        "scale": int(scale) if scale is not None else None,
        "char_length": int(length) if length is not None and base in ("VARCHAR2", "NVARCHAR2", "CHAR") else None,
        "char_used": "C" if base in ("VARCHAR2", "NVARCHAR2", "CHAR") else "",
        "nullable": bool(nullable), "column_id": int(column_id or 0),
    }


_PG_INTS = {"smallint": 5, "integer": 10, "bigint": 19}


def postgres_column(name: str, formatted: str, *, nullable: bool, column_id: int) -> dict[str, Any]:
    """A column as ``pg_catalog.format_type`` names it."""
    t = formatted.lower().strip()
    kw = {"nullable": nullable, "column_id": column_id}
    if t in _PG_INTS:
        return _col(name, formatted, "NUMBER", length=22, precision=_PG_INTS[t], scale=0, **kw)
    m = re.match(r"^numeric(?:\((\d+)(?:,(\d+))?\))?$", t)
    if m:
        p = int(m.group(1)) if m.group(1) else None
        s = int(m.group(2) or 0) if p is not None else None
        return _col(name, formatted, "NUMBER", length=22, precision=p, scale=s, **kw)
    if t == "money":
        return _col(name, formatted, "NUMBER", length=22, precision=19, scale=2, **kw)
    if t in ("real", "double precision"):
        return _col(name, formatted, "BINARY_DOUBLE", length=8, **kw)
    m = re.match(r"^(character varying|character)(?:\((\d+)\))?$", t)
    if m:
        n = int(m.group(2)) if m.group(2) else None
        if n is None or n > 4000:
            return _col(name, formatted, "CLOB", length=4000, **kw)
        return _col(name, formatted, "CHAR" if m.group(1) == "character" else "VARCHAR2", length=n, **kw)
    if t == "uuid":
        return _col(name, formatted, "VARCHAR2", length=36, **kw)
    if t == "date":
        return _col(name, formatted, "DATE", length=7, **kw)
    if t.startswith("timestamp"):
        m = re.match(r"^timestamp(?:\((\d)\))?", t)
        n = m.group(1) if m and m.group(1) else "6"
        zone = " WITH TIME ZONE" if "with time zone" in t else ""
        return _col(name, formatted, f"TIMESTAMP({n}){zone}", length=11, **kw)
    if t.startswith(("time", "interval")):
        return _col(name, formatted, "VARCHAR2", length=64, **kw)
    if t == "boolean":
        return _col(name, formatted, "BOOLEAN", length=1, **kw)
    if t == "bytea":
        return _col(name, formatted, "BLOB", length=4000, **kw)
    # text, json, xml, arrays, enums, network types …: read as text.
    return _col(name, formatted, "CLOB", length=4000, **kw)


def mysql_column(name: str, data_type: str, column_type: str, *, length, precision, scale,
                 nullable: bool, column_id: int) -> dict[str, Any]:
    t = (data_type or "").lower()
    kw = {"nullable": nullable, "column_id": column_id}
    if t in ("tinyint", "smallint", "mediumint", "int", "integer", "bigint", "year", "bit"):
        p = int(precision) if precision else {"year": 4, "bit": 20}.get(t, 19)
        return _col(name, column_type, "NUMBER", length=22, precision=p, scale=0, **kw)
    if t in ("decimal", "numeric"):
        return _col(name, column_type, "NUMBER", length=22, precision=precision, scale=scale or 0, **kw)
    if t in ("float", "double", "real"):
        return _col(name, column_type, "BINARY_DOUBLE", length=8, **kw)
    if t in ("char", "varchar", "enum", "set"):
        n = int(length) if length else None
        if n is None or n > 4000:
            return _col(name, column_type, "CLOB", length=4000, **kw)
        return _col(name, column_type, "CHAR" if t == "char" else "VARCHAR2", length=n, **kw)
    if t == "date":
        return _col(name, column_type, "DATE", length=7, **kw)
    if t in ("datetime", "timestamp"):
        return _col(name, column_type, "TIMESTAMP(6)", length=11, **kw)
    if t == "time":
        return _col(name, column_type, "VARCHAR2", length=32, **kw)
    if "blob" in t or "binary" in t or t in ("geometry", "point", "linestring", "polygon"):
        return _col(name, column_type, "BLOB", length=4000, **kw)
    return _col(name, column_type, "CLOB", length=4000, **kw)  # text types, json


def sqlserver_column(name: str, data_type: str, *, length, precision, scale,
                     nullable: bool, column_id: int) -> dict[str, Any]:
    t = (data_type or "").lower()
    kw = {"nullable": nullable, "column_id": column_id}
    shown = t
    if t in ("varchar", "nvarchar", "char", "nchar", "binary", "varbinary"):
        shown = f"{t}({'max' if length == -1 else length})"
    elif t in ("decimal", "numeric"):
        shown = f"{t}({precision},{scale})"
    if t in ("tinyint", "smallint", "int", "bigint"):
        p = int(precision) if precision else 19
        return _col(name, shown, "NUMBER", length=22, precision=p, scale=0, **kw)
    if t in ("decimal", "numeric"):
        return _col(name, shown, "NUMBER", length=22, precision=precision, scale=scale or 0, **kw)
    if t in ("money", "smallmoney"):
        return _col(name, shown, "NUMBER", length=22, precision=19 if t == "money" else 10, scale=4, **kw)
    if t in ("float", "real"):
        return _col(name, shown, "BINARY_DOUBLE", length=8, **kw)
    if t == "bit":
        return _col(name, shown, "BOOLEAN", length=1, **kw)
    if t in ("varchar", "nvarchar", "char", "nchar"):
        n = int(length) if length not in (None, -1) else None
        base = "NVARCHAR2" if t.startswith("n") else ("CHAR" if t == "char" else "VARCHAR2")
        # The contract caps NVARCHAR2 at 2000 characters (Oracle's limit); a
        # longer column is read as a CLOB rather than cut.
        if n is None or n > (2000 if t.startswith("n") else 4000):
            return _col(name, shown, "NCLOB" if t.startswith("n") else "CLOB", length=4000, **kw)
        return _col(name, shown, base, length=n, **kw)
    if t == "uniqueidentifier":
        return _col(name, shown, "VARCHAR2", length=36, **kw)
    if t == "date":
        return _col(name, shown, "DATE", length=7, **kw)
    if t in ("datetime", "datetime2", "smalldatetime"):
        return _col(name, shown, "TIMESTAMP(7)", length=11, **kw)
    if t == "datetimeoffset":
        return _col(name, shown, "TIMESTAMP(7) WITH TIME ZONE", length=13, **kw)
    if t == "time":
        return _col(name, shown, "VARCHAR2", length=32, **kw)
    if t in ("binary", "varbinary", "image", "rowversion", "timestamp"):
        return _col(name, shown, "BLOB", length=4000, **kw)
    return _col(name, shown, "CLOB", length=4000, **kw)  # text, ntext, xml, …
