"""What the source dictionary says the members of a set are.

A few dictionary queries per set (objects, columns, row statistics), plus an
optional ``COUNT(*)`` per member. Names are matched without regard to case
and confirmed against the set's anchored pattern, so ``CCS_{member}`` never
also takes ``CCSX_HNI``; the member code is what ``{member}`` stood for.

- Oracle reads ``ALL_OBJECTS`` / ``ALL_TAB_COLUMNS`` / ``ALL_TABLES``, on the
  connection or through its database link (``ALL_OBJECTS@BI_BILLING``).
  Oracle 11.2 (no ``FETCH FIRST``, no ``LISTAGG DISTINCT``).
- PostgreSQL reads ``pg_class`` / ``pg_attribute`` (statistics: reltuples),
  MySQL ``information_schema`` (TABLE_ROWS, CREATE_TIME), SQL Server
  ``sys.objects`` / ``INFORMATION_SCHEMA.COLUMNS`` (partition rows).
"""
from __future__ import annotations

import concurrent.futures
import time
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Optional

import structlog

from app.services.source_set import dialects
from app.services.source_set.config import SourceSetConfig

logger = structlog.get_logger(__name__)

DICTIONARY_TIMEOUT_MS = 120_000
COUNT_TIMEOUT_MS = 900_000
COUNT_SESSIONS = 4


@dataclass
class MemberObject:
    owner: str
    table: str
    period: Optional[str]
    code: str
    object_type: str
    status: str
    created: Optional[datetime]
    last_ddl: Optional[datetime]
    num_rows: Optional[int] = None
    columns: list[dict[str, Any]] = field(default_factory=list)
    count: Optional[int] = None

    @property
    def key(self) -> str:
        return f"{self.owner}.{self.table}"


@dataclass
class Discovery:
    source_now: Optional[datetime]
    found: list[MemberObject]
    elapsed_ms: int


def source_params(conn: Any) -> dict[str, Any]:
    """Connection parameters, with the database type the dialect follows."""
    from app.services.codegen.numeric_profile import conn_params_from_connection

    return {**conn_params_from_connection(conn), "db_type": getattr(conn, "db_type", None) or "oracle"}


def _match(cfg: SourceSetConfig, owner: str, name: str, periods: list[Optional[str]]):
    """``(code, period)`` of a dictionary object, or None when it is not a member."""
    for period in periods:
        code = cfg.member_code(owner, name, period)
        if code is not None:
            return code, period
    return None


def _predicates(cfg: SourceSetConfig, periods: list[Optional[str]], *, owner_col: str, table_col: str,
                bind, fold, escape: str) -> str:
    """WHERE text narrowing the dictionary to the set's candidates.

    ``bind(value)`` returns a placeholder; ``fold`` spells a value (and the
    column) the way the dictionary compares names.
    """
    where = cfg.member_in
    if where == "schema":
        owner_sql = f"{fold(owner_col)} LIKE {bind(fold(cfg.like_pattern('schema', None, escape), value=True))} ESCAPE '{escape}'"
    else:
        owners = cfg.schemas if where == "list" else [cfg.schema_for(None)]
        owner_sql = f"{fold(owner_col)} IN ({', '.join(bind(fold(o, value=True)) for o in owners)})"
    if where == "table":
        likes = [
            f"{fold(table_col)} LIKE {bind(fold(cfg.like_pattern('table', p, escape), value=True))} ESCAPE '{escape}'"
            for p in periods
        ]
        table_sql = "(" + " OR ".join(likes) + ")"
    else:
        names = sorted({fold(cfg.table_for(p), value=True) for p in periods})
        table_sql = f"{fold(table_col)} IN ({', '.join(bind(n) for n in names)})"
    return f"{owner_sql} AND {table_sql}"


def discover_sync(
    params: dict[str, Any], cfg: SourceSetConfig, periods: list[Optional[str]],
) -> Discovery:
    """Objects, columns and statistics of every candidate member."""
    started = time.monotonic()
    dialect = dialects.for_db(params.get("db_type"))
    if dialect.name == "oracle":
        source_now, found = _discover_oracle(params, cfg, periods)
    else:
        source_now, found = _discover_catalog(dialect, params, cfg, periods)
    return Discovery(
        source_now=source_now,
        found=sorted(found.values(), key=lambda m: (m.period or "", m.owner, m.table)),
        elapsed_ms=int((time.monotonic() - started) * 1000),
    )


# ── Oracle ───────────────────────────────────────────────────────────────

def _ora_type(dtype: str, length, precision, scale) -> str:
    from app.services.catalog_crawler import _ora_type as crawler_type

    return crawler_type(dtype, length, precision, scale)


def _discover_oracle(params, cfg, periods):
    from app.services.codegen.numeric_profile import _connect_oracle_sync

    link = f"@{cfg.db_link}" if cfg.db_link else ""
    binds: dict[str, Any] = {}

    def bind(value: str) -> str:
        name = f"b{len(binds)}"
        binds[name] = value
        return f":{name}"

    def fold(text: str, value: bool = False) -> str:
        # Unquoted Oracle names are stored in upper case; the dictionary
        # columns are compared as they are, so their indexes still serve.
        return text.upper() if value else text

    db = _connect_oracle_sync(params)
    db.call_timeout = DICTIONARY_TIMEOUT_MS
    found: dict[tuple[str, str], MemberObject] = {}
    try:
        try:
            db.module = "dataplatform-source-set"
            db.action = "discover"
        except Exception:  # noqa: BLE001
            pass
        cur = db.cursor()
        cur.execute("SELECT SYSDATE FROM dual")
        source_now = cur.fetchone()[0]
        where = _predicates(cfg, periods, owner_col="owner", table_col="object_name",
                            bind=bind, fold=fold, escape="\\")
        cur.execute(
            "SELECT owner, object_name, object_type, status, created, last_ddl_time "
            f"FROM all_objects{link} WHERE object_type IN ('TABLE', 'VIEW') AND {where}",
            binds,
        )
        for owner, name, otype, status, created, ddl in cur.fetchall():
            owner, name = str(owner), str(name)
            hit = _match(cfg, owner, name, periods)
            if hit is None:
                continue
            found[(owner, name)] = MemberObject(
                owner=owner, table=name, period=hit[1], code=hit[0],
                object_type=str(otype), status=str(status), created=created, last_ddl=ddl,
            )
        if found:
            cols_where = where.replace("object_name", "table_name")
            cur.execute(
                "SELECT owner, table_name, column_name, data_type, data_length, data_precision, "
                "data_scale, nullable, column_id, char_length, char_used "
                f"FROM all_tab_columns{link} WHERE {cols_where} "
                "ORDER BY owner, table_name, column_id",
                binds,
            )
            for (owner, name, col, dtype, length, precision, scale, nullable, column_id,
                 char_length, char_used) in cur.fetchall():
                member = found.get((str(owner), str(name)))
                if member is None:
                    continue
                member.columns.append({
                    "name": str(col),
                    "data_type": _ora_type(str(dtype), length, precision, scale),
                    "base_type": str(dtype),
                    "data_length": int(length) if length is not None else None,
                    "precision": int(precision) if precision is not None else None,
                    "scale": int(scale) if scale is not None else None,
                    "char_length": int(char_length) if char_length else None,
                    "char_used": str(char_used or ""),
                    "nullable": str(nullable or "Y") == "Y",
                    "column_id": int(column_id or 0),
                })
            cur.execute(
                f"SELECT owner, table_name, num_rows FROM all_tables{link} WHERE {cols_where}",
                binds,
            )
            for owner, name, num_rows in cur.fetchall():
                member = found.get((str(owner), str(name)))
                if member is not None and num_rows is not None:
                    member.num_rows = int(num_rows)
        cur.close()
    finally:
        db.close()
    return source_now, found


# ── PostgreSQL, MySQL, SQL Server ────────────────────────────────────────

def connect_sync(params: dict[str, Any], timeout_ms: int):
    """A DB-API connection to a non-Oracle source (``%s`` placeholders)."""
    kind = params.get("db_type")
    if kind == "postgresql":
        import psycopg2

        db = psycopg2.connect(
            host=params["host"], port=params["port"], user=params["user"],
            password=params["password"], dbname=params.get("service") or "postgres",
            connect_timeout=10, application_name="dataplatform-source-set",
            options=f"-c statement_timeout={int(timeout_ms)}",
        )
        db.autocommit = True
        return db
    if kind == "mysql":
        import pymysql

        return pymysql.connect(
            host=params["host"], port=int(params["port"]), user=params["user"],
            password=params["password"], database=params.get("service") or None,
            connect_timeout=10, read_timeout=max(30, timeout_ms // 1000), autocommit=True,
        )
    if kind == "sqlserver":
        import pymssql

        return pymssql.connect(
            server=params["host"], port=int(params["port"]), user=params["user"],
            password=params["password"], database=params.get("service") or "master",
            login_timeout=10, timeout=max(30, timeout_ms // 1000), appname="dataplatform-source-set",
        )
    raise ValueError(f"Không hỗ trợ nguồn {kind} cho bảng gộp")


_OBJECTS_SQL = {
    "postgresql": (
        "SELECT n.nspname, c.relname, CASE WHEN c.relkind IN ('v', 'm') THEN 'VIEW' ELSE 'TABLE' END, "
        "NULL, CASE WHEN c.reltuples < 0 THEN NULL ELSE c.reltuples::bigint END "
        "FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
        "WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f') AND NOT c.relispartition AND {where}",
        "n.nspname", "c.relname",
    ),
    "mysql": (
        "SELECT TABLE_SCHEMA, TABLE_NAME, CASE WHEN TABLE_TYPE = 'VIEW' THEN 'VIEW' ELSE 'TABLE' END, "
        "CREATE_TIME, TABLE_ROWS FROM information_schema.TABLES "
        "WHERE TABLE_TYPE IN ('BASE TABLE', 'VIEW') AND {where}",
        "TABLE_SCHEMA", "TABLE_NAME",
    ),
    "sqlserver": (
        "SELECT s.name, o.name, CASE WHEN o.type = 'V' THEN 'VIEW' ELSE 'TABLE' END, o.create_date, "
        "(SELECT SUM(p.rows) FROM sys.partitions p WHERE p.object_id = o.object_id AND p.index_id IN (0, 1)) "
        "FROM sys.objects o JOIN sys.schemas s ON s.schema_id = o.schema_id "
        "WHERE o.type IN ('U', 'V') AND {where}",
        "s.name", "o.name",
    ),
}
_NOW_SQL = {"postgresql": "SELECT LOCALTIMESTAMP", "mysql": "SELECT NOW()", "sqlserver": "SELECT GETDATE()"}


def _columns(kind: str, cur, owners: list[str], tables: list[str]) -> list[tuple[str, str, dict[str, Any]]]:
    """``(owner, table, column)`` for the found objects, in column order."""
    marks = lambda values: ", ".join(["%s"] * len(values))  # noqa: E731
    out: list[tuple[str, str, dict[str, Any]]] = []
    if kind == "postgresql":
        # pg_attribute also lists the columns of materialized views, which
        # information_schema leaves out.
        cur.execute(
            "SELECT n.nspname, c.relname, a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod), "
            "NOT a.attnotnull, a.attnum "
            "FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid = a.attrelid "
            "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            f"WHERE n.nspname IN ({marks(owners)}) AND c.relname IN ({marks(tables)}) "
            "AND a.attnum > 0 AND NOT a.attisdropped ORDER BY n.nspname, c.relname, a.attnum",
            [*owners, *tables],
        )
        for owner, table, name, formatted, nullable, pos in cur.fetchall():
            out.append((owner, table, dialects.postgres_column(
                str(name), str(formatted), nullable=bool(nullable), column_id=int(pos))))
        return out
    if kind == "mysql":
        cur.execute(
            "SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, "
            "CHARACTER_MAXIMUM_LENGTH, NUMERIC_PRECISION, NUMERIC_SCALE, IS_NULLABLE, ORDINAL_POSITION "
            f"FROM information_schema.COLUMNS WHERE TABLE_SCHEMA IN ({marks(owners)}) "
            f"AND TABLE_NAME IN ({marks(tables)}) ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION",
            [*owners, *tables],
        )
        for owner, table, name, dtype, ctype, length, precision, scale, nullable, pos in cur.fetchall():
            out.append((owner, table, dialects.mysql_column(
                str(name), str(dtype), str(ctype), length=length, precision=precision, scale=scale,
                nullable=str(nullable) == "YES", column_id=int(pos))))
        return out
    cur.execute(
        "SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, "
        "NUMERIC_PRECISION, NUMERIC_SCALE, IS_NULLABLE, ORDINAL_POSITION "
        f"FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA IN ({marks(owners)}) "
        f"AND TABLE_NAME IN ({marks(tables)}) ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION",
        [*owners, *tables],
    )
    for owner, table, name, dtype, length, precision, scale, nullable, pos in cur.fetchall():
        out.append((owner, table, dialects.sqlserver_column(
            str(name), str(dtype), length=length, precision=precision, scale=scale,
            nullable=str(nullable) == "YES", column_id=int(pos))))
    return out


def _discover_catalog(dialect, params, cfg, periods):
    kind = dialect.name
    sql, owner_col, table_col = _OBJECTS_SQL[kind]
    values: list[Any] = []

    def bind(value: str) -> str:
        values.append(value)
        return "%s"

    def fold(text: str, value: bool = False) -> str:
        return text.lower() if value else f"LOWER({text})"

    where = _predicates(cfg, periods, owner_col=owner_col, table_col=table_col,
                        bind=bind, fold=fold, escape="!")
    found: dict[tuple[str, str], MemberObject] = {}
    db = connect_sync(params, DICTIONARY_TIMEOUT_MS)
    try:
        cur = db.cursor()
        cur.execute(_NOW_SQL[kind])
        source_now = cur.fetchone()[0]
        cur.execute(sql.format(where=where), values)
        for owner, name, otype, created, rows in cur.fetchall():
            owner, name = str(owner), str(name)
            hit = _match(cfg, owner, name, periods)
            if hit is None:
                continue
            found[(owner, name)] = MemberObject(
                owner=owner, table=name, period=hit[1], code=hit[0], object_type=str(otype),
                status="VALID", created=created if isinstance(created, datetime) else None,
                last_ddl=None, num_rows=int(rows) if rows is not None and otype == "TABLE" else None,
            )
        if found:
            owners = sorted({o for o, _ in found})
            tables = sorted({t for _, t in found})
            for owner, table, column in _columns(kind, cur, owners, tables):
                member = found.get((str(owner), str(table)))
                if member is not None:
                    member.columns.append(column)
        cur.close()
    finally:
        db.close()
    return source_now, found


# ── counting ─────────────────────────────────────────────────────────────

def count_members_sync(
    params: dict[str, Any], cfg: SourceSetConfig, members: list[MemberObject],
) -> dict[tuple[str, str], int]:
    """``COUNT(*)`` of each member, a few sessions at a time."""
    dialect = dialects.for_db(params.get("db_type"))

    def open_session():
        if dialect.name != "oracle":
            return connect_sync(params, COUNT_TIMEOUT_MS)
        from app.services.codegen.numeric_profile import _connect_oracle_sync

        db = _connect_oracle_sync(params)
        db.call_timeout = COUNT_TIMEOUT_MS
        try:
            db.module = "dataplatform-source-set"
            db.action = "count"
        except Exception:  # noqa: BLE001
            pass
        return db

    def count_batch(batch: list[MemberObject]) -> dict[tuple[str, str], int]:
        out: dict[tuple[str, str], int] = {}
        db = open_session()
        try:
            cur = db.cursor()
            for member in batch:
                ref = dialect.table_ref(member.owner, member.table, cfg.db_link if dialect.db_link else None)
                cur.execute(dialect.count_sql(ref))
                out[(member.owner, member.table)] = int(cur.fetchone()[0])
            cur.close()
        finally:
            db.close()
        return out

    if not members:
        return {}
    # Largest first, dealt round the sessions, so one big member does not
    # leave the others waiting behind it.
    ordered = sorted(members, key=lambda m: -(m.num_rows or 0))
    sessions = max(1, min(COUNT_SESSIONS, len(ordered)))
    batches = [ordered[i::sessions] for i in range(sessions)]
    out: dict[tuple[str, str], int] = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=sessions) as pool:
        for part in pool.map(count_batch, batches):
            out.update(part)
    return out
