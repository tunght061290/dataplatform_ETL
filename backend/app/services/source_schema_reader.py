"""Read a source table's columns straight from the source database.

Used by the batch schema-drift guard to compare what a source table has now
with the snapshot the pipeline last read: one connection per check, the
dictionary views of each engine (Oracle ALL_TAB_COLUMNS, PostgreSQL / MySQL /
SQL Server information_schema), and one canonical type family per column so a
change of spelling (VARCHAR2 vs NVARCHAR2 length) is told from a change of kind.
"""
from __future__ import annotations

import re
from typing import Any, Optional

import structlog

from app.core.exceptions import AppException
from app.core.security import decrypt_password
from app.models.connection import Connection

logger = structlog.get_logger()


class SourceSchemaReadError(AppException):
    status_code = 400
    error_code = "cdc_drift_service_error"


# Source SQL → canonical type for safer Iceberg map. POC chỉ cần để display +
# decide có thể auto-apply hay không (`add_column` luôn được; type-change
# luôn manual nên không cần map chuẩn).
_MYSQL_TO_CANONICAL = {
    "int": "int",
    "bigint": "long",
    "smallint": "int",
    "tinyint": "int",
    "decimal": "decimal",
    "numeric": "decimal",
    "float": "float",
    "double": "double",
    "varchar": "string",
    "char": "string",
    "text": "string",
    "longtext": "string",
    "mediumtext": "string",
    "tinytext": "string",
    "date": "date",
    "datetime": "timestamp",
    "timestamp": "timestamp",
    "time": "string",  # POC: Iceberg time-of-day không phổ biến
    "json": "string",
    "blob": "binary",
    "longblob": "binary",
    "boolean": "boolean",
    "bit": "boolean",
}


_PG_TO_CANONICAL = {
    "integer": "int",
    "bigint": "long",
    "smallint": "int",
    "numeric": "decimal",
    "real": "float",
    "double precision": "double",
    "character varying": "string",
    "character": "string",
    "text": "string",
    "date": "date",
    "timestamp without time zone": "timestamp",
    "timestamp with time zone": "timestamptz",
    "time without time zone": "string",
    "json": "string",
    "jsonb": "string",
    "bytea": "binary",
    "boolean": "boolean",
    "uuid": "string",
}


# Oracle SQL → canonical. NUMBER → "decimal" (canonical numeric của codebase;
# precision/scale không kèm ở data_type string, dùng DecimalType(38,9) khi map
# sang Iceberg). VARCHAR2/CHAR/CLOB → string. DATE/TIMESTAMP → timestamp.
_ORACLE_TO_CANONICAL = {
    "number": "decimal",
    "float": "double",
    "binary_float": "float",
    "binary_double": "double",
    "varchar2": "string",
    "nvarchar2": "string",
    "varchar": "string",
    "char": "string",
    "nchar": "string",
    "clob": "string",
    "nclob": "string",
    "long": "string",
    "rowid": "string",
    "urowid": "string",
    "date": "timestamp",  # Oracle DATE mang cả time-of-day
    "timestamp": "timestamp",
    "blob": "binary",
    "raw": "binary",
    "long raw": "binary",
}


def _canonical_type(db_type: str, source_data_type: Optional[str]) -> str:
    if not source_data_type:
        return "string"
    raw = source_data_type.lower().strip()
    if db_type == "mysql":
        mapping = _MYSQL_TO_CANONICAL
    elif db_type == "oracle":
        mapping = _ORACLE_TO_CANONICAL
    else:
        mapping = _PG_TO_CANONICAL
    # exact + prefix match (e.g. "varchar(255)" → "varchar",
    # "timestamp(6) with local time zone" → "timestamp")
    if raw in mapping:
        return mapping[raw]
    for k, v in mapping.items():
        if raw.startswith(k):
            return v
    return "string"


def _decrypt_source_password(conn: Connection) -> str:
    try:
        return decrypt_password(conn.encrypted_password, conn.password_iv)
    except Exception as e:
        logger.error("cdc_drift_decrypt_failed", connection_id=str(conn.id), error=str(e))
        raise SourceSchemaReadError("Không decrypt được password source") from e


async def _columns_mysql(
    host: str, port: int, database: str, user: str, password: str,
    ssl: bool, schema: str, table: str,
) -> list[dict[str, Any]]:
    import aiomysql

    ssl_ctx = None
    if ssl:
        import ssl as ssl_lib
        ssl_ctx = ssl_lib.create_default_context()

    conn = await aiomysql.connect(
        host=host, port=port, user=user, password=password,
        db=database, ssl=ssl_ctx, autocommit=True,
    )
    try:
        async with conn.cursor() as cur:
            # MySQL: schema = database trong information_schema
            await cur.execute(
                """
                SELECT c.column_name, c.column_type, c.is_nullable, c.ordinal_position,
                       (pk.ordinal_position IS NOT NULL) AS is_primary_key,
                       pk.ordinal_position AS primary_key_ordinal
                FROM information_schema.columns c
                LEFT JOIN (
                  SELECT kcu.column_name, kcu.ordinal_position
                  FROM information_schema.table_constraints tc
                  JOIN information_schema.key_column_usage kcu
                    ON kcu.constraint_schema=tc.constraint_schema
                   AND kcu.constraint_name=tc.constraint_name
                   AND kcu.table_name=tc.table_name
                  WHERE tc.constraint_type='PRIMARY KEY'
                    AND tc.table_schema=%s AND tc.table_name=%s
                ) pk ON pk.column_name=c.column_name
                WHERE c.table_schema=%s AND c.table_name=%s
                ORDER BY c.ordinal_position
                """,
                (schema, table, schema, table),
            )
            rows = await cur.fetchall()
            return [
                {
                    "name": r[0],
                    "data_type": r[1],
                    "is_nullable": (r[2] == "YES"),
                    "ordinal": int(r[3]),
                    "is_primary_key": bool(r[4]),
                    "primary_key_ordinal": int(r[5]) if r[5] is not None else None,
                }
                for r in rows
            ]
    finally:
        conn.close()


async def _columns_postgresql(
    host: str, port: int, database: str, user: str, password: str,
    ssl: bool, schema: str, table: str,
) -> list[dict[str, Any]]:
    import asyncpg

    conn = await asyncpg.connect(
        host=host, port=port, user=user, password=password,
        database=database, ssl="require" if ssl else False,
    )
    try:
        rows = await conn.fetch(
            """
            SELECT c.column_name,
                   pg_catalog.format_type(a.atttypid, a.atttypmod) AS data_type,
                   c.is_nullable,
                   c.ordinal_position,
                   (
                     SELECT kcu.ordinal_position
                     FROM information_schema.table_constraints tc
                     JOIN information_schema.key_column_usage kcu
                       ON tc.constraint_name = kcu.constraint_name
                      AND tc.constraint_schema = kcu.constraint_schema
                     WHERE tc.constraint_type = 'PRIMARY KEY'
                       AND tc.table_schema = c.table_schema
                       AND tc.table_name = c.table_name
                       AND kcu.column_name = c.column_name
                   ) AS primary_key_ordinal
            FROM information_schema.columns c
            JOIN pg_catalog.pg_namespace n ON n.nspname = c.table_schema
            JOIN pg_catalog.pg_class cl
              ON cl.relnamespace = n.oid AND cl.relname = c.table_name
            JOIN pg_catalog.pg_attribute a
              ON a.attrelid = cl.oid AND a.attname = c.column_name
            WHERE c.table_schema=$1 AND c.table_name=$2
            ORDER BY c.ordinal_position
            """,
            schema, table,
        )
        return [
            {
                "name": r["column_name"],
                "data_type": r["data_type"],
                "is_nullable": (r["is_nullable"] == "YES"),
                "ordinal": int(r["ordinal_position"]),
                "is_primary_key": r["primary_key_ordinal"] is not None,
                "primary_key_ordinal": (
                    int(r["primary_key_ordinal"])
                    if r["primary_key_ordinal"] is not None else None
                ),
            }
            for r in rows
        ]
    finally:
        await conn.close()


async def _columns_oracle(
    host: str, port: int, database: str, user: str, password: str,
    ssl: bool, schema: str, table: str,
) -> list[dict[str, Any]]:
    """Introspect Oracle columns qua ALL_TAB_COLUMNS.

    `database` = Oracle SERVICE_NAME → dsn EZConnect `host:port/service`
    (khớp _test_oracle / catalog_crawler). Khi nguồn là PDB hoặc common-user
    c##..., SERVICE_NAME đã trỏ vào đúng container/PDB nên không cần ALTER
    SESSION; owner trong ALL_TAB_COLUMNS chính là source schema (thường
    UPPERCASE). oracledb.connect là sync → chạy in-thread tránh block event loop.

    Trả về cùng shape (name, data_type, is_nullable) như MySQL/PG branches.
    """
    import asyncio

    try:
        import oracledb  # noqa: F401
    except ImportError as e:  # graceful — không crash mỗi tick
        raise SourceSchemaReadError(
            "Driver 'oracledb' chưa cài — không introspect được Oracle "
            "schema cho drift. Cài `oracledb` để bật schema-change detection."
        ) from e

    if not database:
        raise SourceSchemaReadError(
            "Oracle cần SERVICE_NAME (điền vào ô 'database') để introspect drift"
        )

    # Oracle identifiers thường lưu UPPERCASE trong data dictionary; chuẩn hoá
    # để khớp owner/table_name bất kể user nhập lowercase.
    owner = (schema or "").upper()
    tbl = (table or "").upper()

    def _fetch() -> list[dict[str, Any]]:
        import oracledb as _oracledb

        from app.core.oracle_client import ensure_thick_mode

        ensure_thick_mode()  # Oracle cũ ≤11g cần thick mode (Instant Client)

        dsn = f"{host}:{port}/{database}"
        db = _oracledb.connect(
            user=user, password=password, dsn=dsn, tcp_connect_timeout=10,
        )
        try:
            cur = db.cursor()
            cur.execute(
                """
                SELECT c.column_name,
                       CASE
                         WHEN c.data_type = 'NUMBER' AND c.data_precision IS NOT NULL
                           THEN 'NUMBER(' || c.data_precision || ',' || NVL(c.data_scale, 0) || ')'
                         WHEN c.data_type IN ('VARCHAR2','NVARCHAR2','CHAR','NCHAR','RAW')
                           THEN c.data_type || '(' || NVL(c.char_length, c.data_length) || ')'
                         WHEN c.data_type LIKE 'TIMESTAMP%' AND c.data_scale IS NOT NULL
                           THEN 'TIMESTAMP(' || c.data_scale || ')'
                         ELSE c.data_type
                       END AS formatted_type,
                       c.nullable,
                       c.column_id,
                       CASE WHEN pk.column_name IS NULL THEN 0 ELSE 1 END AS is_primary_key,
                       pk.position AS primary_key_ordinal
                FROM all_tab_columns c
                LEFT JOIN (
                  SELECT acc.owner, acc.table_name, acc.column_name, acc.position
                  FROM all_constraints ac
                  JOIN all_cons_columns acc
                    ON acc.owner = ac.owner
                   AND acc.constraint_name = ac.constraint_name
                  WHERE ac.constraint_type = 'P'
                ) pk
                  ON pk.owner = c.owner
                 AND pk.table_name = c.table_name
                 AND pk.column_name = c.column_name
                WHERE c.owner = :owner AND c.table_name = :table_name
                ORDER BY c.column_id
                """,
                {"owner": owner, "table_name": tbl},
            )
            rows = cur.fetchall()
            cur.close()
            return [
                {
                    "name": r[0],
                    "data_type": r[1],
                    # Oracle nullable: 'Y' = nullable, 'N' = NOT NULL.
                    "is_nullable": (r[2] == "Y"),
                    "ordinal": int(r[3]),
                    "is_primary_key": bool(r[4]),
                    "primary_key_ordinal": int(r[5]) if r[5] is not None else None,
                }
                for r in rows
            ]
        finally:
            db.close()

    try:
        return await asyncio.to_thread(_fetch)
    except Exception as e:  # noqa: BLE001
        # Oracle QUÁ CŨ (DPY-3010 <12.1 / ORA-28547 IC19 sàn 11.2.0.4) → fallback
        # JDBC thin (giống DBeaver). Trả cùng shape (name/data_type/is_nullable).
        from app.core.oracle_jdbc import is_version_incompatible, jdbc_oracle_op

        if not is_version_incompatible(str(e)):
            raise
        res = await jdbc_oracle_op(
            "list_columns",
            {
                "host": host, "port": port, "service": database,
                "user": user, "password": password,
                "schema": owner, "table": tbl, "timeout": 10,
            },
        )
        return [
            {
                "name": c["name"],
                "data_type": c["type"],
                "is_nullable": c["nullable"],
                "ordinal": int(c.get("ordinal") or i + 1),
                "is_primary_key": bool(c.get("is_primary_key", False)),
                "primary_key_ordinal": c.get("primary_key_ordinal"),
            }
            for i, c in enumerate(res.get("columns", []))
        ]


async def _columns_sqlserver(
    host: str, port: int, database: str, user: str, password: str,
    ssl: bool, schema: str, table: str,
) -> list[dict[str, Any]]:
    """Read SQL Server column, nullability, order and ordered PK metadata."""
    import asyncio

    def _fetch() -> list[dict[str, Any]]:
        import pymssql
        from app.services.catalog_crawler import _sqlserver_type

        conn = pymssql.connect(
            server=host,
            port=port,
            user=user,
            password=password,
            database=database or "master",
            login_timeout=10,
            timeout=20,
        )
        try:
            cur = conn.cursor()
            cur.execute(
                """
                SELECT c.name, tp.name, c.max_length, c.precision, c.scale,
                       c.is_nullable, c.column_id,
                       CASE WHEN pk.key_ordinal IS NULL THEN 0 ELSE 1 END,
                       pk.key_ordinal
                FROM sys.columns c
                JOIN sys.tables t ON t.object_id = c.object_id
                JOIN sys.schemas s ON s.schema_id = t.schema_id
                JOIN sys.types tp ON tp.user_type_id = c.user_type_id
                LEFT JOIN (
                  SELECT ic.object_id, ic.column_id, ic.key_ordinal
                  FROM sys.indexes i
                  JOIN sys.index_columns ic
                    ON ic.object_id=i.object_id AND ic.index_id=i.index_id
                  WHERE i.is_primary_key=1
                ) pk ON pk.object_id=c.object_id AND pk.column_id=c.column_id
                WHERE s.name=%s AND t.name=%s
                ORDER BY c.column_id
                """,
                (schema, table),
            )
            rows = cur.fetchall()
            cur.close()
            return [
                {
                    "name": row[0],
                    "data_type": _sqlserver_type(row[1], row[2], row[3], row[4]),
                    "is_nullable": bool(row[5]),
                    "ordinal": int(row[6]),
                    "is_primary_key": bool(row[7]),
                    "primary_key_ordinal": int(row[8]) if row[8] is not None else None,
                }
                for row in rows
            ]
        finally:
            conn.close()

    return await asyncio.to_thread(_fetch)


async def _fetch_source_columns(
    conn: Connection, schema: str, table: str,
) -> list[dict[str, Any]]:
    pwd = _decrypt_source_password(conn)
    # SSL flag: Connection model field là `ssl_enabled` (KHÔNG phải `use_ssl`).
    # getattr fallback để không crash mỗi tick nếu attr vắng mặt (legacy rows).
    ssl_enabled = getattr(conn, "ssl_enabled", False)
    common = dict(
        host=conn.host, port=conn.port, database=conn.database_name,
        user=conn.username, password=pwd, ssl=ssl_enabled,
        schema=schema, table=table,
    )
    if conn.db_type == "mysql":
        return await _columns_mysql(**common)
    if conn.db_type == "postgresql":
        return await _columns_postgresql(**common)
    if conn.db_type == "oracle":
        return await _columns_oracle(**common)
    if conn.db_type == "sqlserver":
        return await _columns_sqlserver(**common)
    raise SourceSchemaReadError(f"db_type={conn.db_type!r} chưa hỗ trợ drift")


# Older name, kept for callers that still catch it.
CdcDriftServiceError = SourceSchemaReadError
