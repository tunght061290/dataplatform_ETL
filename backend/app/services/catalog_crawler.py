"""Source metadata crawler — Phase 3.6 (D-032, D-035, D-036, D-037).

PURE FUNCTION layer — KHÔNG import FastAPI/HTTP deps. Gọi được từ:
- Dagster `catalog_sync_job` (cách chính thức, D-035 worker isolation)
- Test/CLI script (smoke test)

Pattern (theo OpenMetadata):
- Postgres: query `pg_class + pg_namespace + pg_stat_user_tables` — index-only,
  < 1s cho 100K bảng. Dùng `reltuples` estimate (D-036), KHÔNG `COUNT(*)`.
- MySQL: `information_schema.tables` (defer Phase 3.6.1 — chưa implement
  trong sprint này, raise rõ ràng).
- Apply `crawl_filter` (D-037) ở câu SQL → chặn từ nguồn.
- Per-table column metadata: 1 query gộp `pg_attribute` cho TẤT CẢ bảng đã
  match (không loop N queries).
- Per-table timeout 30s + try/except per-table → 1 bảng treo SKIP, không
  kéo cả crawl chết.

Crawler là **async generator** yield batch dicts → caller (Dagster job)
commit upsert mỗi batch + update progress.
"""
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import datetime, timezone
from typing import Any, Optional

import asyncpg
import structlog

from app.core.security import decrypt_password
from app.models.connection import Connection
from app.services.oracle_index_health import index_rows_for_schema
from app.services.catalog_oracle_views import (
    VIEW,
    assemble_view_records,
    fetch_oracle_schema_views,
    include_views,
    plan_views,
    view_columns_sql,
    views_list_sql,
)

logger = structlog.get_logger()

# The connection types this module can read a catalog from. Every crawl
# trigger (schedules, manual refresh, post-test auto-crawl) filters on it, so
# a file/snapshot source never becomes a catalog run that can only fail.
CRAWLABLE_DB_TYPES = frozenset({"postgresql", "mysql", "oracle", "sqlserver"})
_SUPPORTED = CRAWLABLE_DB_TYPES
_MYSQL_SYS_SCHEMAS = ("mysql", "information_schema", "performance_schema", "sys")
_SQLSERVER_SYS_SCHEMAS = (
    "sys", "INFORMATION_SCHEMA", "guest", "db_owner", "db_accessadmin",
    "db_securityadmin", "db_ddladmin", "db_backupoperator", "db_datareader",
    "db_datawriter", "db_denydatareader", "db_denydatawriter",
)
# Oracle system/maintenance schemas — loại khỏi crawl (không phải data nghiệp vụ).
_ORACLE_SYS_SCHEMAS = (
    "SYS", "SYSTEM", "OUTLN", "XDB", "CTXSYS", "MDSYS", "ORDSYS", "ORDDATA",
    "OLAPSYS", "DBSNMP", "APPQOSSYS", "WMSYS", "AUDSYS", "GSMADMIN_INTERNAL",
    "OJVMSYS", "DVSYS", "LBACSYS", "DBSFWUSER", "SYS$UMF", "GGSYS", "ANONYMOUS",
    "XS$NULL", "MGMT_VIEW", "REMOTE_SCHEDULER_AGENT",
)
_PER_TABLE_TIMEOUT = 30  # giây
_BATCH_SIZE = 100  # rows/batch → caller upsert


def _glob_to_like(pattern: str) -> str:
    """Convert glob (`*`, `?`) sang SQL LIKE pattern."""
    return pattern.replace("*", "%").replace("?", "_")


def _build_filter_clauses(crawl_filter: dict) -> tuple[str, list[Any]]:
    """Build WHERE clause + params từ crawl_filter JSONB (D-037).

    Trả tuple (sql_fragment, params). Empty filter → ("", []).
    Postgres regex/like apply tại schemaname & tablename của pg_class.
    """
    parts: list[str] = []
    params: list[Any] = []
    idx = 1  # asyncpg dùng $1, $2, ...

    def _push_in(col: str, patterns: list[str], negate: bool) -> None:
        nonlocal idx
        if not patterns:
            return
        likes = [_glob_to_like(p) for p in patterns]
        ph = []
        for like in likes:
            params.append(like)
            ph.append(f"${idx}")
            idx += 1
        op = "NOT ILIKE" if negate else "ILIKE"
        # ANY(ARRAY[...]) — true nếu match bất kỳ pattern
        match_any = " OR ".join(f"{col} {op} {p}" for p in ph)
        if negate:
            # exclude = ALL không match → dùng AND
            match_all = " AND ".join(f"{col} {op} {p}" for p in ph)
            parts.append(f"({match_all})")
        else:
            parts.append(f"({match_any})")

    _push_in("n.nspname", crawl_filter.get("schema_includes", []), negate=False)
    _push_in("n.nspname", crawl_filter.get("schema_excludes", []), negate=True)
    _push_in("c.relname", crawl_filter.get("table_includes", []), negate=False)
    _push_in("c.relname", crawl_filter.get("table_excludes", []), negate=True)

    if not parts:
        return "", []
    return " AND " + " AND ".join(parts), params


# [SAFETY #5 2026-06-03] Restrict to tables the login user has SELECT grant on
# (direct / PUBLIC / via role). pg_class shows everything visible — including
# objects user can DESC but not SELECT. has_table_privilege() handles role
# chain transparently. Filter is on by default; user opts out via
# crawl_filter.include_only_granted=false (e.g. if grants come purely from
# SELECT_CATALOG_ROLE without explicit object grants).
def _postgres_grant_clause(include_only_granted: bool) -> str:
    if not include_only_granted:
        return ""
    return " AND has_table_privilege(c.oid, 'SELECT')"


async def _connect(conn: Connection) -> asyncpg.Connection:
    password = decrypt_password(conn.encrypted_password, conn.password_iv)
    return await asyncpg.connect(
        host=conn.host,
        port=conn.port,
        user=conn.username,
        password=password,
        database=conn.database_name,
        timeout=10,
    )


async def crawl_postgres(
    conn: Connection,
) -> AsyncIterator[tuple[list[dict], int]]:
    """Async generator: yield (batch_rows, skipped_count) mỗi `_BATCH_SIZE`.

    KHÔNG raise — log + raise StopAsyncIteration ở error fatal connection.
    Per-table error → tăng skipped counter.
    """
    if conn.db_type not in _SUPPORTED:
        raise NotImplementedError(
            f"catalog_crawler chưa support db_type={conn.db_type}; chỉ {_SUPPORTED}"
        )

    cf = conn.crawl_filter or {}
    filter_sql, filter_params = _build_filter_clauses(cf)
    # [SAFETY #5] grant-only filter — default True. Existing connections without
    # the key fall back to True (cf.get default). User explicitly opts out via
    # crawl_filter.include_only_granted=false.
    grant_clause = _postgres_grant_clause(cf.get("include_only_granted", True))

    pg = await _connect(conn)
    try:
        # ── Step 1: list tables match filter (1 query, index-only) ─────────
        list_sql = f"""
            SELECT
                n.nspname AS schema_name,
                c.relname AS table_name,
                c.reltuples::BIGINT AS row_count_est,
                pg_relation_size(c.oid) AS size_bytes_est,
                c.oid AS oid
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE c.relkind IN ('r', 'p')          -- ordinary + partitioned
              AND n.nspname NOT IN (
                  'pg_catalog', 'information_schema', 'pg_toast'
              )
              AND n.nspname NOT LIKE 'pg_temp_%'
              {filter_sql}
              {grant_clause}
            ORDER BY n.nspname, c.relname
        """
        tables = await pg.fetch(list_sql, *filter_params)
        logger.info(
            "catalog_crawl_listed",
            connection_id=str(conn.id),
            total=len(tables),
            grant_filter=cf.get("include_only_granted", True),
        )
        if not tables:
            yield ([], 0)
            return

        # ── Step 2: bulk fetch columns cho TẤT CẢ tables matched ──────────
        oids = [t["oid"] for t in tables]
        col_sql = """
            SELECT
                a.attrelid AS oid,
                a.attname AS col_name,
                pg_catalog.format_type(a.atttypid, a.atttypmod) AS data_type,
                NOT a.attnotnull AS nullable,
                a.attnum AS pos
            FROM pg_attribute a
            WHERE a.attrelid = ANY($1::oid[])
              AND a.attnum > 0
              AND NOT a.attisdropped
            ORDER BY a.attrelid, a.attnum
        """
        col_rows = await pg.fetch(col_sql, oids)
        # [D-056 Phase 2 / 2026-05-14] Bulk fetch PK columns cho detect codegen
        # (UPSERT-able khi sink table có PK source). Additive — cache rows cũ
        # không có flag → detector trả has_primary_key=False (legacy `>`).
        pk_sql = """
            SELECT i.indrelid AS oid, a.attname AS col_name
            FROM pg_index i
            JOIN pg_attribute a
              ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
            WHERE i.indrelid = ANY($1::oid[]) AND i.indisprimary
        """
        pk_rows = await pg.fetch(pk_sql, oids)
        pks_by_oid: dict[int, set[str]] = {}
        for pr in pk_rows:
            pks_by_oid.setdefault(pr["oid"], set()).add(pr["col_name"])
        # [SS fork 2026-08-07] Indexed columns — first col của bất kỳ index
        # nào (indkey[0]). Dùng Rule 3.5 pick_partition_column cho bảng
        # không PK. `indisvalid=true` bỏ index đang REINDEX / hỏng.
        idx_sql = """
            SELECT i.indrelid AS oid, a.attname AS col_name
            FROM pg_index i
            JOIN pg_attribute a
              ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
            WHERE i.indrelid = ANY($1::oid[])
              AND i.indisvalid = true
              AND i.indpred IS NULL
              AND i.indkey[0] > 0
        """
        idx_rows = await pg.fetch(idx_sql, oids)
        idxs_by_oid: dict[int, set[str]] = {}
        for ir in idx_rows:
            idxs_by_oid.setdefault(ir["oid"], set()).add(ir["col_name"])
        cols_by_oid: dict[int, list[dict]] = {}
        for cr in col_rows:
            pks = pks_by_oid.get(cr["oid"], set())
            idxs = idxs_by_oid.get(cr["oid"], set())
            cols_by_oid.setdefault(cr["oid"], []).append(
                {
                    "name": cr["col_name"],
                    "data_type": cr["data_type"],
                    "nullable": cr["nullable"],
                    "is_primary_key": cr["col_name"] in pks,
                    "is_indexed": cr["col_name"] in idxs,
                }
            )

        # ── Step 3: batch + yield ──────────────────────────────────────────
        skipped = 0
        batch: list[dict] = []
        for t in tables:
            try:
                batch.append(
                    {
                        "schema_name": t["schema_name"],
                        "table_name": t["table_name"],
                        # [BUGFIX 2026-06-02] PG reltuples=-1 = "chưa ANALYZE"
                        # (unknown), KHÔNG phải -1 dòng. Trước đây `int(-1 or 0)`
                        # = -1 → UI hiện "~-1 rows". Clamp về 0 (≈ chưa rõ).
                        "row_count_est": max(int(t["row_count_est"] or 0), 0),
                        "size_bytes_est": max(int(t["size_bytes_est"] or 0), 0),
                        "columns": cols_by_oid.get(t["oid"], []),
                    }
                )
            except Exception as e:
                skipped += 1
                logger.warning(
                    "catalog_crawl_table_skip",
                    schema=t["schema_name"],
                    table=t["table_name"],
                    error=str(e),
                )
                continue
            if len(batch) >= _BATCH_SIZE:
                yield (batch, skipped)
                batch = []
                skipped = 0
        if batch or skipped:
            yield (batch, skipped)

    finally:
        await pg.close()


def _match_crawl_filter(schema: str, table: str, crawl_filter: dict) -> bool:
    """Python-side glob filter cho MySQL (parity case-insensitive với PG ILIKE).

    PG đẩy filter vào SQL (pg_class); MySQL information_schema cho 1 database
    nhỏ nên filter ở Python đủ rẻ + tránh build %s injection thủ công.
    """
    import fnmatch

    s, t = schema.lower(), table.lower()

    def _any(pats: list[str], val: str) -> bool:
        return any(fnmatch.fnmatch(val, p.lower()) for p in pats)

    f = crawl_filter or {}
    si, se = f.get("schema_includes", []), f.get("schema_excludes", [])
    ti, te = f.get("table_includes", []), f.get("table_excludes", [])
    if si and not _any(si, s):
        return False
    if se and _any(se, s):
        return False
    if ti and not _any(ti, t):
        return False
    if te and _any(te, t):
        return False
    return True


async def crawl_mysql(
    conn: Connection,
) -> AsyncIterator[tuple[list[dict], int]]:
    """Async generator cho MySQL — parity với `crawl_postgres`.

    `information_schema.tables.table_rows` là estimate (như reltuples ở PG —
    KHÔNG COUNT(*)). MySQL "schema" = database; bound theo `conn.database_name`
    nếu có, else loại system schemas. PK detect qua `column_key='PRI'`.
    """
    import aiomysql  # lazy — chỉ cần khi crawl MySQL

    if conn.db_type != "mysql":
        raise NotImplementedError(f"crawl_mysql gọi với db_type={conn.db_type}")

    password = decrypt_password(conn.encrypted_password, conn.password_iv)
    db = conn.database_name or None
    sys_list = ", ".join(f"'{s}'" for s in _MYSQL_SYS_SCHEMAS)
    db_clause = "AND t.table_schema = %s" if db else ""
    params = (db,) if db else ()

    mysql = await aiomysql.connect(
        host=conn.host,
        port=conn.port,
        user=conn.username,
        password=password,
        db=db,
        connect_timeout=10,
        autocommit=True,
    )
    try:
        async with mysql.cursor(aiomysql.DictCursor) as cur:
            # ── Step 1: list tables (index-only, table_rows estimate) ──────
            await cur.execute(
                f"""
                SELECT t.table_schema AS schema_name,
                       t.table_name   AS table_name,
                       COALESCE(t.table_rows, 0) AS row_count_est,
                       COALESCE(t.data_length, 0) + COALESCE(t.index_length, 0)
                           AS size_bytes_est
                FROM information_schema.tables t
                WHERE t.table_type = 'BASE TABLE'
                  AND t.table_schema NOT IN ({sys_list})
                  {db_clause}
                ORDER BY t.table_schema, t.table_name
                """,
                params,
            )
            tables = await cur.fetchall()
            # Python-side glob filter (crawl_filter)
            cf = conn.crawl_filter or {}
            if cf:
                tables = [
                    t
                    for t in tables
                    if _match_crawl_filter(
                        t["schema_name"], t["table_name"], cf
                    )
                ]
            logger.info(
                "catalog_crawl_listed_mysql",
                connection_id=str(conn.id),
                total=len(tables),
            )
            if not tables:
                yield ([], 0)
                return

            # ── Step 2: bulk fetch columns cho tất cả tables matched ───────
            await cur.execute(
                f"""
                SELECT c.table_schema AS schema_name,
                       c.table_name   AS table_name,
                       c.column_name  AS col_name,
                       c.column_type  AS data_type,
                       c.is_nullable  AS is_nullable,
                       c.column_key   AS column_key,
                       c.ordinal_position AS pos
                FROM information_schema.columns c
                WHERE c.table_schema NOT IN ({sys_list})
                  {db_clause.replace('t.', 'c.')}
                ORDER BY c.table_schema, c.table_name, c.ordinal_position
                """,
                params,
            )
            col_rows = await cur.fetchall()

            # [SS fork 2026-08-07] Indexed columns — first col (SEQ_IN_INDEX=1)
            # của bất kỳ index nào. MySQL STATISTICS view chứa cả PK, UK,
            # secondary index — đủ để pick partition column.
            await cur.execute(
                f"""
                SELECT table_schema AS schema_name,
                       table_name   AS table_name,
                       column_name  AS col_name
                FROM information_schema.STATISTICS
                WHERE table_schema NOT IN ({sys_list})
                  AND seq_in_index = 1
                  {db_clause.replace('t.table_schema', 'table_schema')}
                """,
                params,
            )
            idx_rows = await cur.fetchall()

        # group columns by (schema, table) — MySQL không có oid
        idxs_by_key: dict[tuple[str, str], set[str]] = {}
        for ir in idx_rows:
            k = (ir["schema_name"], ir["table_name"])
            idxs_by_key.setdefault(k, set()).add(ir["col_name"])
        cols_by_key: dict[tuple[str, str], list[dict]] = {}
        for cr in col_rows:
            key = (cr["schema_name"], cr["table_name"])
            cols_by_key.setdefault(key, []).append(
                {
                    "name": cr["col_name"],
                    "data_type": cr["data_type"],
                    "nullable": cr["is_nullable"] == "YES",
                    "is_primary_key": cr["column_key"] == "PRI",
                    "is_indexed": cr["col_name"] in idxs_by_key.get(key, set()),
                }
            )

        # ── Step 3: batch + yield (shape giống crawl_postgres) ─────────────
        skipped = 0
        batch: list[dict] = []
        for t in tables:
            key = (t["schema_name"], t["table_name"])
            batch.append(
                {
                    "schema_name": t["schema_name"],
                    "table_name": t["table_name"],
                    "row_count_est": int(t["row_count_est"] or 0),
                    "size_bytes_est": int(t["size_bytes_est"] or 0),
                    "columns": cols_by_key.get(key, []),
                }
            )
            if len(batch) >= _BATCH_SIZE:
                yield (batch, skipped)
                batch = []
                skipped = 0
        if batch or skipped:
            yield (batch, skipped)
    finally:
        mysql.close()


def _ora_type(dtype: str, length, precision, scale) -> str:
    """Format kiểu Oracle dễ đọc: VARCHAR2(50), NUMBER(10,2), DATE..."""
    if dtype in ("VARCHAR2", "NVARCHAR2", "CHAR", "NCHAR", "RAW") and length:
        return f"{dtype}({int(length)})"
    if dtype == "NUMBER" and precision:
        return f"NUMBER({int(precision)},{int(scale or 0)})"
    return dtype


# Per-call cap (mỗi cursor.execute). Phải đủ rộng cho schema MEGA của BSS
# (BCSS/DHSX/QLTN >5k bảng × 50 cột, all_tables row-level priv check chậm khi
# user có SELECT ANY TABLE). 1800s gives the two very large BSS schemas
# (BCSS/TINHCUOC) enough time to complete their dictionary-view scans. Quá ngưỡng
# → skip schema đó, không kéo cả crawl chết. Per-schema isolation cũng giúp
# nguồn hay-cắt-session (billing/CCBS Oracle 11.2) không kéo cả crawl.
_ORACLE_PER_SCHEMA_CALL_TIMEOUT_MS = 1_800_000


# [SAFETY #5 2026-06-03] ALL_TABLES trả MỌI object user có ANY privilege —
# kể cả bảng APEX/OM/internal user inherited qua wide role hoặc PUBLIC. ETL
# chỉ cần các bảng có SELECT/READ thực — direct grant, PUBLIC, hoặc qua role
# user được gán. Lọc tại SQL (không pull rồi loại) để không quét ALL_TAB_COLUMNS
# cho bảng sẽ bị bỏ. Apply ĐỒNG NHẤT vào 3 query (tables/columns/PK) để mọi
# query đều đụng chung tập "granted set".
def _oracle_grant_clause(
    include_only_granted: bool, owner_col: str, table_col: str
) -> str:
    if not include_only_granted:
        return ""
    return f"""
        AND (
            {owner_col} = USER
            OR ({owner_col}, {table_col}) IN (
                SELECT p.table_schema, p.table_name
                FROM all_tab_privs p
                WHERE p.privilege IN ('SELECT', 'READ')
                  AND (
                      p.grantee = USER
                      OR p.grantee = 'PUBLIC'
                      OR p.grantee IN (SELECT granted_role FROM user_role_privs)
                  )
            )
        )"""


def _oracle_open_db(conn: Connection):
    """SYNC: mở oracledb connection (thick mode). Caller phải close."""
    import oracledb

    from app.core.oracle_client import ensure_thick_mode

    ensure_thick_mode()
    password = decrypt_password(conn.encrypted_password, conn.password_iv)
    dsn = f"{conn.host}:{conn.port}/{conn.database_name}"
    return oracledb.connect(
        user=conn.username, password=password, dsn=dsn, tcp_connect_timeout=10,
    )


async def _oracle_reopen_if_broken(db, conn: Connection):
    """Return a usable session after a failed schema.

    A call that hits ``call_timeout`` can leave the session unusable; every
    later schema of the crawl would then fail on the dead session. Healthy
    sessions are kept (they hold the per-crawl index-health cache).
    """
    try:
        if db.is_healthy():
            return db
    except Exception:  # noqa: BLE001 — treat an unknown state as broken
        pass
    try:
        db.close()
    except Exception:  # noqa: BLE001
        pass
    fresh = await asyncio.to_thread(_oracle_open_db, conn)
    fresh.call_timeout = _ORACLE_PER_SCHEMA_CALL_TIMEOUT_MS
    logger.info("catalog_crawl_oracle_session_reopened", db=conn.database_name)
    return fresh


def _oracle_has_system_select_priv(db) -> bool:
    """Kiểm tra user có SELECT ANY TABLE hoặc DBA (system priv không có trong
    all_tab_privs). Nếu có → tắt grant filter để tránh trả rỗng."""
    try:
        cur = db.cursor()
        cur.execute(
            "SELECT COUNT(*) FROM session_privs "
            "WHERE privilege IN ('SELECT ANY TABLE', 'DBA')"
        )
        result = bool((cur.fetchone() or [0])[0])
        cur.close()
        return result
    except Exception:  # noqa: BLE001
        return False


def _oracle_discover_schemas(
    db, grant_enabled: bool, sys_in: str
) -> list[str]:
    """SYNC: liệt kê schema cần crawl khi user KHÔNG khai schema_includes.

    Per-schema discovery cho phép loop isolated thay vì single-shot quét
    all_tables toàn DB — single-shot dễ bị Oracle nguồn cắt session giữa chừng
    (vd billing/CCBS 11.2 throw ORA-03135/DPY-4011) làm hỏng cả crawl.

    - grant_enabled=True (user giới hạn quyền): chỉ schema có grant SELECT/READ
      đến user/PUBLIC/role + chính USER. Tập nhỏ → query nhanh.
    - grant_enabled=False (user có SELECT ANY TABLE/DBA): all_users đầy đủ.
    """
    cur = db.cursor()
    try:
        if grant_enabled:
            cur.execute(
                f"""SELECT DISTINCT table_schema FROM all_tab_privs
                    WHERE privilege IN ('SELECT', 'READ')
                      AND (
                          grantee = USER
                          OR grantee = 'PUBLIC'
                          OR grantee IN (SELECT granted_role FROM user_role_privs)
                      )
                      AND table_schema NOT IN ({sys_in})
                    UNION
                    SELECT USER FROM DUAL
                    ORDER BY 1"""
            )
        else:
            cur.execute(
                f"""SELECT username FROM all_users
                    WHERE username NOT IN ({sys_in})
                    ORDER BY 1"""
            )
        return [r[0] for r in cur.fetchall()]
    finally:
        cur.close()


def _ora_dt_to_utc(dt):
    """Oracle TIMESTAMP về tz-aware UTC. None-safe.

    Oracle LAST_DDL_TIME là naive (giờ server). Ta gắn UTC để PG TIMESTAMPTZ
    so sánh equality nhất quán — không quan trọng absolute time, chỉ cần
    cùng giá trị bytes trên cả 2 lần lưu/đọc."""
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt


# Chunk size cho IN list (Oracle hard limit 1000). Đặt 900 để chừa headroom.
_ORACLE_IN_CHUNK = 900


def _oracle_unusable_indexes(db) -> set[tuple[str, str]] | None:
    """`{(index_owner, index_name)}` có ít nhất một partition không dùng được.

    Đọc một lần cho mỗi connection crawl và nhớ trên chính object connection:
    hai view này lớn (BSS có ~3 triệu subpartition UNUSABLE) nên không thể
    hỏi lại theo từng batch bảng.

    Thất bại trả None (unknown), khác tập rỗng đã xác minh. Crawler vẫn
    lưu schema, nhưng không đánh dấu access path chưa xác minh là dùng được.
    """
    if hasattr(db, "_dp_unusable_indexes"):
        return db._dp_unusable_indexes
    out = None
    cur = None
    try:
        cur = db.cursor()
        cur.execute(
            "SELECT index_owner, index_name FROM all_ind_partitions "
            "WHERE status = 'UNUSABLE' "
            "UNION "
            "SELECT index_owner, index_name FROM all_ind_subpartitions "
            "WHERE status = 'UNUSABLE'"
        )
        out = {(o, n) for o, n in cur.fetchall()}
    except Exception as e:  # noqa: BLE001 — thiếu quyền không được chặn crawl
        logger.warning("oracle_unusable_index_scan_failed", error=str(e)[:200])
    finally:
        if cur is not None:
            cur.close()
    try:
        db._dp_unusable_indexes = out
    except Exception:  # noqa: BLE001 — driver object có thể không cho set attr
        pass
    return out


def _oracle_schema_indexes(db, schema):
    """Refresh access paths independently of TABLE DDL, once per schema/crawl."""
    cache = getattr(db, "_dp_schema_indexes", {})
    if schema in cache:
        return cache[schema]
    bad = _oracle_unusable_indexes(db)
    result = None
    if bad is not None:
        cur = db.cursor()
        try:
            cur.execute(
                "SELECT ic.table_owner, ic.table_name, ic.column_name, ic.index_owner, ic.index_name "
                "FROM all_ind_columns ic JOIN all_indexes i "
                "ON i.owner=ic.index_owner AND i.index_name=ic.index_name "
                "WHERE ic.table_owner=:s AND ic.column_position=1 "
                "AND i.status IN ('VALID','N/A') AND i.visibility='VISIBLE' "
                "AND i.index_type = 'NORMAL'",
                {"s": schema},
            )
            result = [(o, t, c) for o, t, c, io, ix in cur.fetchall() if (io, ix) not in bad]
        except Exception as exc:
            logger.warning("oracle_index_health_unknown", schema=schema, error=str(exc)[:200])
        finally:
            cur.close()
    cache[schema] = result
    db._dp_schema_indexes = cache
    return result


def _oracle_fetch_columns_for_tables(
    db, schema: str, grant_enabled: bool, sys_in: str, table_names: list[str],
    *, index_rows: list[tuple[str, str, str]] | None = None,
) -> tuple[list, list, list, list, list, list]:
    """SYNC: fetch all_tab_columns + PKs cho TẬP table_names cụ thể.

    Dùng cho INCREMENTAL path: chỉ bảng đã đổi DDL hoặc bảng mới mới scan
    all_tab_columns (heavy). Chunk IN-list để vượt Oracle limit 1000.

    `index_rows` — (owner, table, first column) of usable indexes, already
    probed by the caller (see `oracle_index_health`); None attaches none.
    """
    if not table_names:
        return [], [], [], [], [], []
    gc = _oracle_grant_clause(grant_enabled, "owner", "table_name")
    gc_c = _oracle_grant_clause(grant_enabled, "c.owner", "c.table_name")
    col_rows: list = []
    pk_rows: list = []
    idx_rows: list = []
    partition_rows: list = []
    part_table_rows: list = []
    stat_rows: list = []
    cur = db.cursor()
    try:
        for start in range(0, len(table_names), _ORACLE_IN_CHUNK):
            chunk = table_names[start : start + _ORACLE_IN_CHUNK]
            binds: dict = {"s": schema}
            placeholders: list[str] = []
            for i, tn in enumerate(chunk):
                k = f"t{i}"
                binds[k] = tn
                placeholders.append(f":{k}")
            in_clause = f"({', '.join(placeholders)})"
            cur.execute(
                f"SELECT owner, table_name, column_name, data_type, data_length, "
                f"data_precision, data_scale, nullable, column_id "
                f"FROM all_tab_columns "
                f"WHERE owner = :s AND table_name IN {in_clause} "
                f"AND owner NOT IN ({sys_in}){gc} "
                f"ORDER BY table_name, column_id",
                binds,
            )
            col_rows.extend(cur.fetchall())
            cur.execute(
                f"SELECT cc.owner, cc.table_name, cc.column_name "
                f"FROM all_constraints c "
                f"JOIN all_cons_columns cc "
                f"  ON c.constraint_name = cc.constraint_name AND c.owner = cc.owner "
                f"WHERE c.constraint_type = 'P' "
                f"  AND c.owner = :s AND cc.table_name IN {in_clause} "
                f"  AND c.owner NOT IN ({sys_in}){gc_c}",
                binds,
            )
            pk_rows.extend(cur.fetchall())
            chunk_set = set(chunk)
            idx_rows.extend(row for row in (index_rows or []) if row[1] in chunk_set)
            # Native partition keys are useful to SeaTunnel only when readers
            # are raised above one.  Catalog refresh learns them on the cold
            # DDL-changed path so batch triggers never need to probe this view
            # again while ALL_OBJECTS is unchanged.
            cur.execute(
                f"SELECT owner, name, column_name "
                f"FROM all_part_key_columns "
                f"WHERE owner = :s AND object_type = 'TABLE' "
                f"  AND name IN {in_clause} "
                f"  AND owner NOT IN ({sys_in})",
                binds,
            )
            partition_rows.extend(cur.fetchall())
            # Partition strategy decides whether the discrete reader can read
            # its domain straight from the dictionary (`oracle:list`) instead
            # of scanning the business table for distinct values.
            cur.execute(
                f"SELECT owner, table_name, partitioning_type, partition_count "
                f"FROM all_part_tables "
                f"WHERE owner = :s AND table_name IN {in_clause} "
                f"  AND owner NOT IN ({sys_in})",
                binds,
            )
            part_table_rows.extend(cur.fetchall())
            # Cardinality separates a split key that spreads readers evenly
            # from one that dumps most rows into a single chunk. Optimizer
            # statistics already hold it, so no business table is scanned.
            # Low/high settle a watermark column's format without a source read.
            cur.execute(
                f"SELECT owner, table_name, column_name, num_distinct, num_nulls, "
                f"low_value, high_value "
                f"FROM all_tab_col_statistics "
                f"WHERE owner = :s AND table_name IN {in_clause} "
                f"  AND owner NOT IN ({sys_in})",
                binds,
            )
            stat_rows.extend(cur.fetchall())
        return col_rows, pk_rows, idx_rows, partition_rows, part_table_rows, stat_rows
    finally:
        try:
            cur.close()
        except Exception:  # noqa: BLE001
            pass


def _fetch_oracle_one_schema_incremental(
    db,
    schema: str,
    grant_enabled: bool,
    sys_in: str,
    ddl_cache_for_schema: dict[str, datetime | None],
    index_tables: set[str] | None = None,
) -> tuple[list[dict], list[dict]]:
    """SYNC: incremental fetch cho 1 schema.

    `index_tables`: verify index health only for these tables (the ones
    pipelines read — see `oracle_index_health`); other tables keep the
    flags they had. None keeps the old whole-schema + database-wide scan.

    Bước 1 — probe DDL nhẹ: 2 query RIÊNG (KHÔNG join — benchmark thực tế cho
    thấy `all_tables ⋈ all_objects` + grant subquery = 34s, trong khi 2 query
    rời chỉ ~6s vì grant clause không bị nhân với JOIN):
      - all_tables → (table_name, num_rows, size)
      - all_objects[object_type=TABLE] → (table_name, last_ddl_time)
      Merge theo table_name trong Python.
    Bước 2 — diff với cache:
      - `to_full`: bảng mới HOẶC ddl_time != cached → cần fetch columns/PKs.
      - `to_touch`: bảng cũ, ddl khớp → chỉ cần bump last_crawled_at + stats.
    Bước 3 — chỉ chạy all_tab_columns + all_constraints cho `to_full` (heavy
    query, không động vào nếu không cần). Bảng touch lấy columns từ cache.

    Trả (full_records, touch_records).
    `full_records`: list dict {schema_name, table_name, row_count_est,
                              size_bytes_est, columns, last_ddl_at}.
    `touch_records`: list dict {schema_name, table_name, row_count_est,
                              size_bytes_est, last_ddl_at}.
    """
    gc_t = _oracle_grant_clause(grant_enabled, "t.owner", "t.table_name")
    gc_o = _oracle_grant_clause(grant_enabled, "o.owner", "o.object_name")
    cur = db.cursor()
    try:
        # Query 1: stats từ all_tables (rẻ, ~1.6s/schema lớn).
        cur.execute(
            f"SELECT t.table_name, NVL(t.num_rows,0), NVL(t.blocks,0)*8192 "
            f"FROM all_tables t "
            f"WHERE t.owner = :s AND t.owner NOT IN ({sys_in}){gc_t} "
            f"ORDER BY t.table_name",
            {"s": schema},
        )
        stat_rows = cur.fetchall()
        if not stat_rows:
            return [], []
        # Query 2: DDL time từ all_objects (chỉ TABLE).
        cur.execute(
            f"SELECT o.object_name, o.last_ddl_time "
            f"FROM all_objects o "
            f"WHERE o.owner = :s AND o.object_type = 'TABLE' "
            f"  AND o.owner NOT IN ({sys_in}){gc_o}",
            {"s": schema},
        )
        ddl_by_table = {name: dt for name, dt in cur.fetchall()}
    finally:
        try:
            cur.close()
        except Exception:  # noqa: BLE001
            pass

    to_full_tables: list[dict] = []  # mỗi item: full record metadata
    to_touch: list[dict] = []
    full_table_names: list[str] = []
    for table_name, num_rows, size_bytes in stat_rows:
        # Bảng không có trong all_objects map (synonym/edge) → ddl None →
        # mismatch → full fetch (conservative, an toàn).
        ddl_at = _ora_dt_to_utc(ddl_by_table.get(table_name))
        cached_ddl = ddl_cache_for_schema.get(table_name)
        # Equality cần cùng tz semantics: cả 2 đều UTC-aware sau _ora_dt_to_utc
        # + PG TIMESTAMPTZ load. NULL cached → mismatch → full fetch.
        if cached_ddl is not None and ddl_at is not None and cached_ddl == ddl_at:
            to_touch.append({
                "schema_name": schema,
                "table_name": table_name,
                "row_count_est": int(num_rows or 0),
                "size_bytes_est": int(size_bytes or 0),
                "last_ddl_at": ddl_at,
            })
        else:
            to_full_tables.append({
                "schema_name": schema,
                "table_name": table_name,
                "row_count_est": int(num_rows or 0),
                "size_bytes_est": int(size_bytes or 0),
                "last_ddl_at": ddl_at,
            })
            full_table_names.append(table_name)

    if index_tables is None:
        in_scope = None
        indexes = _oracle_schema_indexes(db, schema)
    else:
        in_scope = {name for name, *_ in stat_rows} & index_tables
        indexes = []
        if in_scope:
            try:
                indexes = index_rows_for_schema(db, schema, in_scope)
            except Exception as exc:  # noqa: BLE001 — unknown health is the safe side
                logger.warning(
                    "oracle_index_health_unknown", schema=schema, error=str(exc)[:200],
                )
                indexes = None

    full_records: list[dict] = []
    if to_full_tables:
        (col_rows, pk_rows, idx_rows, partition_rows, part_table_rows,
         stat_rows) = _oracle_fetch_columns_for_tables(
            db, schema, grant_enabled, sys_in, full_table_names,
            index_rows=indexes,
        )
        # Reuse assembler — cần "tables" dict không có "last_ddl_at" key vì
        # _oracle_assemble_batch spreads `t` → giữ key đó luôn (repo nhận hết).
        assembled = _oracle_assemble_batch(
            to_full_tables, col_rows, pk_rows, idx_rows, partition_rows,
            part_table_rows, stat_rows,
        )
        full_records = assembled

    by_table = {}
    for _, table, column in indexes or []:
        by_table.setdefault(table, []).append(column)
    health = "verified" if indexes is not None else "unknown"
    checked = datetime.now(timezone.utc).isoformat()
    for rec in full_records:
        if in_scope is not None and rec["table_name"] not in in_scope:
            # Not read by a pipeline: no verdict. Joining one triggers an
            # on-demand check (`ensure_index_health`).
            for col in rec["columns"]:
                col["index_health"] = "unknown"
            continue
        for col in rec["columns"]:
            col["index_health"] = health
            col["index_checked_at"] = checked
    for rec in to_touch:
        if in_scope is not None and rec["table_name"] not in in_scope:
            continue  # keep the flags it has; they age out after 24 h
        rec["index_columns"] = by_table.get(rec["table_name"], [])
        rec["index_health"] = health
        rec["index_checked_at"] = checked
    return full_records, to_touch


def _oracle_assemble_batch(
    tables: list[dict], col_rows: list, pk_rows: list,
    idx_rows: list | None = None,
    partition_rows: list | None = None,
    part_table_rows: list | None = None,
    stat_rows: list | None = None,
) -> list[dict]:
    """Build list[dict] với columns từ raw query results (dùng chung cho cả
    single-shot và per-schema path).

    [SS fork 2026-08-07] Thêm `is_indexed` per column (từ idx_rows) — dùng cho
    Rule 3.5 pick_partition_column: bảng không PK nhưng có index integer col
    → dùng cột đó làm partition (thay vì fallback single thread).
    """
    pks_by_key: dict[tuple[str, str], set[str]] = {}
    for owner, tbl, col in pk_rows:
        pks_by_key.setdefault((owner, tbl), set()).add(col)
    idx_by_key: dict[tuple[str, str], set[str]] = {}
    for owner, tbl, col in idx_rows or []:
        idx_by_key.setdefault((owner, tbl), set()).add(col)
    partition_by_key: dict[tuple[str, str], set[str]] = {}
    for owner, tbl, col in partition_rows or []:
        partition_by_key.setdefault((owner, tbl), set()).add(col)
    part_meta_by_key: dict[tuple[str, str], tuple[str, int]] = {}
    for owner, tbl, ptype, pcount in part_table_rows or []:
        part_meta_by_key[(owner, tbl)] = (str(ptype or ""), int(pcount or 0))
    from app.services.codegen.watermark_stats import decode_oracle_bound

    stats_by_key: dict[tuple[str, str], dict[str, tuple]] = {}
    for owner, tbl, col, ndv, nulls, *bounds in stat_rows or []:
        stats_by_key.setdefault((owner, tbl), {})[col] = (ndv, nulls, *bounds)
    cols_by_key: dict[tuple[str, str], list[dict]] = {}
    for owner, tbl, name, dtype, length, prec, scale, nullable, _pos in col_rows:
        pks = pks_by_key.get((owner, tbl), set())
        idxs = idx_by_key.get((owner, tbl), set())
        partition_keys = partition_by_key.get((owner, tbl), set())
        ndv, num_nulls, *bounds = stats_by_key.get((owner, tbl), {}).get(name, (None, None))
        low, high = (decode_oracle_bound(dtype, raw) for raw in (bounds + [None, None])[:2])
        cols_by_key.setdefault((owner, tbl), []).append(
            {
                "name": name,
                "data_type": _ora_type(dtype, length, prec, scale),
                "nullable": nullable == "Y",
                "is_primary_key": name in pks,
                "is_indexed": name in idxs,
                "is_partition_key": name in partition_keys,
                "num_distinct": None if ndv is None else int(ndv),
                "num_nulls": None if num_nulls is None else int(num_nulls),
                "low_value": low[:40] if low else None,
                "high_value": high[:40] if high else None,
            }
        )
    out: list[dict] = []
    for t in tables:
        key = (t["schema_name"], t["table_name"])
        ptype, pcount = part_meta_by_key.get(key, ("", 0) if part_table_rows is not None else (None, None))
        out.append({
            **t,
            "columns": cols_by_key.get(key, []),
            "oracle_partition_metadata_loaded": True,
            "partition_strategy": ptype,
            "partition_count": pcount,
        })
    return out


def _parse_jdbc_dt(s):
    """JDBC trả last_ddl_time dạng str ("2020-05-14 22:43:20" hoặc có .0).
    → datetime UTC-aware. None-safe + fail-soft (None nếu parse lỗi → full fetch)."""
    if s is None:
        return None
    if isinstance(s, datetime):
        return s if s.tzinfo else s.replace(tzinfo=timezone.utc)
    txt = str(s).strip()
    if not txt:
        return None
    # Bỏ phần fractional nếu có ("2020-05-14 22:43:20.0")
    txt = txt.split(".")[0]
    try:
        dt = datetime.strptime(txt, "%Y-%m-%d %H:%M:%S")
        return dt.replace(tzinfo=timezone.utc)
    except (ValueError, TypeError):
        return None


async def _jdbc_query_multi(conn: Connection, password: str, queries: list[dict],
                            per_q_timeout: int = 180, wall: int = 600) -> dict:
    """Wrapper jdbc_oracle_op('query_multi') → trả results dict {key: {rows|error}}."""
    from app.core.oracle_jdbc import jdbc_oracle_op
    res = await jdbc_oracle_op(
        "query_multi",
        {
            "host": conn.host, "port": conn.port, "service": conn.database_name,
            "user": conn.username, "password": password,
            "queries": queries, "timeout": per_q_timeout,
        },
        timeout=wall,
    )
    return res.get("results", {})


async def _crawl_oracle_jdbc_incremental(
    conn: Connection,
    existing_ddl_map: dict[tuple[str, str], datetime | None],
) -> AsyncIterator[tuple[list[dict], int, list[dict], list[str]]]:
    """JDBC fallback (Oracle cũ thick mode fail) — per-schema + INCREMENTAL.

    Giống thick path nhưng qua subprocess JVM. Tối ưu số JVM spawn:
      1. 1 query_multi PROBE-ALL (all_tables stats + all_objects ddl, mọi schema)
         — nhẹ, KHÔNG đụng all_tab_columns. Tránh single-shot 7.9M cột (billing).
      2. Diff Python với ddl_map → per-schema {to_full, to_touch}.
      3. Mỗi schema CÓ bảng đổi → 1 query_multi fetch columns+PK (chunk owner).
         Schema không đổi → 0 JVM (chỉ touch). Re-crawl gần như 0 JVM.

    Yield per schema: (full_records, 0, touch_records, [schema]).
    """
    password = decrypt_password(conn.encrypted_password, conn.password_iv)
    cf = conn.crawl_filter or {}
    sys_in_str = ", ".join(f"'{s}'" for s in _ORACLE_SYS_SCHEMAS)
    schema_includes = [s.upper() for s in cf.get("schema_includes", [])]
    schema_excludes = {s.upper() for s in cf.get("schema_excludes", [])}
    ddl_map = existing_ddl_map or {}
    views_on = include_views(conn)

    inc_filter = ""
    owner_in = ", ".join(f"'{s}'" for s in schema_includes)
    if schema_includes:
        inc_filter = f" AND owner IN ({owner_in})"

    # ── Bước 1: probe-all (stats + ddl), KHÔNG columns ───────────────────
    probe = await _jdbc_query_multi(conn, password, [
        {
            "key": "tables",
            "sql": (
                f"SELECT owner, table_name, NVL(num_rows,0), NVL(blocks,0)*8192 "
                f"FROM all_tables WHERE owner NOT IN ({sys_in_str}){inc_filter} "
                f"ORDER BY owner, table_name"
            ),
        },
        {
            "key": "ddl",
            "sql": (
                f"SELECT owner, object_name, last_ddl_time FROM all_objects "
                f"WHERE object_type='TABLE' AND owner NOT IN ({sys_in_str}){inc_filter}"
            ),
        },
        {
            "key": "index_health_bad",
            "sql": "SELECT index_owner,index_name FROM all_ind_partitions WHERE status='UNUSABLE' "
                   "UNION SELECT index_owner,index_name FROM all_ind_subpartitions WHERE status='UNUSABLE'",
        },
        {
            "key": "index_health_columns",
            "sql": "SELECT ic.table_owner,ic.table_name,ic.column_name,ic.index_owner,ic.index_name "
                   "FROM all_ind_columns ic JOIN all_indexes i ON i.owner=ic.index_owner AND i.index_name=ic.index_name "
                   "WHERE ic.column_position=1 AND i.status IN ('VALID','N/A') "
                   "AND i.visibility='VISIBLE' AND i.index_type='NORMAL' "
                   f"AND ic.table_owner NOT IN ({sys_in_str})",
        },
        *([{
            "key": "views",
            # Same scope as the JDBC tables probe (no grant clause there).
            "sql": views_list_sql(
                f"o.owner IN ({owner_in})" if schema_includes else "1 = 1",
                sys_in_str, "",
            ),
        }] if views_on else []),
    ])
    t_res = probe.get("tables", {})
    if "error" in t_res:
        raise RuntimeError(f"JDBC probe tables failed: {t_res['error']}")
    # A failed view listing must not cost any cached view: no schema is
    # marked completed on this crawl, so nothing is deleted.
    views_by_schema: dict[str, list[tuple]] = {}
    views_ok = True
    if views_on:
        v_res = probe.get("views", {})
        if "error" in v_res or "rows" not in v_res:
            views_ok = False
            logger.warning(
                "catalog_crawl_oracle_jdbc_views_skip",
                error=str(v_res.get("error", "no rows"))[:200],
            )
        else:
            for owner, name, ddl, oid, status in v_res["rows"]:
                if owner not in schema_excludes:
                    views_by_schema.setdefault(owner, []).append(
                        (name, _parse_jdbc_dt(ddl), oid, status)
                    )
    ddl_by_pair: dict[tuple[str, str], datetime | None] = {}
    for r in probe.get("ddl", {}).get("rows", []):
        ddl_by_pair[(r[0], r[1])] = _parse_jdbc_dt(r[2])

    bad_result, idx_result = probe.get("index_health_bad", {}), probe.get("index_health_columns", {})
    health = "verified" if all("rows" in r and "error" not in r for r in (bad_result, idx_result)) else "unknown"
    bad = {tuple(r) for r in bad_result.get("rows", [])}
    index_rows = [(o,t,c) for o,t,c,io,ix in idx_result.get("rows", [])
                  if health == "verified" and (io,ix) not in bad]
    index_map = {}
    for owner, table, column in index_rows:
        index_map.setdefault((owner, table), []).append(column)
    checked = datetime.now(timezone.utc).isoformat()

    # ── Bước 2: diff theo schema ─────────────────────────────────────────
    # {schema: {"full": [rec...], "full_names": [...], "touch": [rec...]}}
    by_schema: dict[str, dict] = {}
    for r in t_res.get("rows", []):
        owner, table_name = r[0], r[1]
        if owner in schema_excludes:
            continue
        rec = {
            "schema_name": owner,
            "table_name": table_name,
            "row_count_est": int(r[2] or 0),
            "size_bytes_est": int(r[3] or 0),
            "last_ddl_at": ddl_by_pair.get((owner, table_name)),
        }
        slot = by_schema.setdefault(owner, {"full": [], "full_names": [], "touch": []})
        ddl_at = rec["last_ddl_at"]
        cached = ddl_map.get((owner, table_name))
        if cached is not None and ddl_at is not None and cached == ddl_at:
            slot["touch"].append(rec)
        else:
            slot["full"].append(rec)
            slot["full_names"].append(table_name)

    if not by_schema and not views_by_schema:
        yield ([], 0, [], [])
        return

    # ── Bước 3: per-schema fetch columns CHỈ cho bảng đổi ────────────────
    for schema in sorted(set(by_schema) | set(views_by_schema)):
        slot = by_schema.get(schema) or {"full": [], "full_names": [], "touch": []}
        completed = [schema] if views_ok else []
        if views_by_schema.get(schema):
            ddl_cache = {t: d for (s, t), d in ddl_map.items() if s == schema}
            view_fetch, view_touch = plan_views(schema, views_by_schema[schema], ddl_cache)
            try:
                view_full = await _jdbc_fetch_view_records(
                    conn, password, schema, view_fetch,
                )
            except Exception as exc:  # noqa: BLE001 — views must not cost the tables
                logger.warning(
                    "catalog_crawl_oracle_jdbc_views_skip",
                    schema=schema, error=str(exc)[:200],
                )
                view_full, view_touch, completed = [], [], []
            slot["views_full"] = view_full
            slot["touch"] = slot["touch"] + view_touch
        # Table-level filter (table_includes/excludes)
        if cf.get("table_includes") or cf.get("table_excludes"):
            slot["full"] = [t for t in slot["full"]
                            if _match_crawl_filter(schema, t["table_name"], cf)]
            slot["full_names"] = [t["table_name"] for t in slot["full"]]
            slot["touch"] = [t for t in slot["touch"]
                             if _match_crawl_filter(schema, t["table_name"], cf)]
            slot["views_full"] = [t for t in slot.get("views_full", [])
                                  if _match_crawl_filter(schema, t["table_name"], cf)]

        full_records: list[dict] = []
        if slot["full_names"]:
            try:
                col_rows, pk_rows, partition_rows = await _jdbc_fetch_columns_for_schema(
                    conn, password, sys_in_str, schema, slot["full_names"],
                )
                full_records = _oracle_assemble_batch(
                    slot["full"], col_rows, pk_rows, idx_rows=index_rows,
                    partition_rows=partition_rows,
                )
                for record in full_records:
                    for col in record["columns"]:
                        col.update(index_health=health, index_checked_at=checked)
            except Exception as exc:  # noqa: BLE001 — isolation per schema
                logger.warning(
                    "catalog_crawl_oracle_jdbc_schema_skip",
                    schema=schema, error=str(exc)[:200],
                )
                # Schema lỗi → skip (KHÔNG yield completed → không wipe stale)
                yield ([], 1, [], [])
                continue

        full_records += slot.get("views_full", [])
        for record in slot["touch"]:
            if record.get("object_type") == VIEW:
                continue  # a view has no index to report
            record.update(index_columns=index_map.get((schema, record["table_name"]), []),
                          index_health=health, index_checked_at=checked)
        logger.info(
            "catalog_crawl_oracle_jdbc_schema_done",
            schema=schema, full=len(full_records), touched=len(slot["touch"]),
        )
        if full_records:
            for i in range(0, len(full_records), _BATCH_SIZE):
                chunk = full_records[i : i + _BATCH_SIZE]
                yield (
                    chunk, 0,
                    slot["touch"] if i == 0 else [],
                    completed if i == 0 else [],
                )
        else:
            yield ([], 0, slot["touch"], completed)


async def _jdbc_fetch_view_records(
    conn: Connection, password: str, schema: str, to_fetch: list[dict],
) -> list[dict]:
    """Columns of the views that are new or changed — ALL_TAB_COLUMNS only."""
    names = [r["table_name"] for r in to_fetch]
    col_rows: list = []
    schema_lit = "'" + schema.replace("'", "''") + "'"
    for start in range(0, len(names), _ORACLE_IN_CHUNK):
        chunk = names[start : start + _ORACLE_IN_CHUNK]
        in_lit = "(" + ", ".join("'" + n.replace("'", "''") + "'" for n in chunk) + ")"
        res = await _jdbc_query_multi(conn, password, [
            {"key": "columns", "sql": view_columns_sql(schema_lit, in_lit)},
        ])
        col_res = res.get("columns", {})
        if "error" in col_res:
            raise RuntimeError(f"JDBC view columns {schema}: {col_res['error']}")
        col_rows.extend(tuple(r) for r in col_res.get("rows", []))
    return assemble_view_records(to_fetch, col_rows)


async def _jdbc_fetch_columns_for_schema(
    conn: Connection, password: str, sys_in_str: str,
    schema: str, table_names: list[str],
) -> tuple[list, list, list]:
    """Fetch columns + PK cho 1 schema, CHỈ các bảng trong table_names.
    Chunk IN-list (Oracle limit 1000) — 1 query_multi/chunk."""
    col_rows: list = []
    pk_rows: list = []
    partition_rows: list = []
    for start in range(0, len(table_names), _ORACLE_IN_CHUNK):
        chunk = table_names[start : start + _ORACLE_IN_CHUNK]
        in_lit = ", ".join("'" + t.replace("'", "''") + "'" for t in chunk)
        res = await _jdbc_query_multi(conn, password, [
            {
                "key": "columns",
                "sql": (
                    f"SELECT owner, table_name, column_name, data_type, data_length, "
                    f"data_precision, data_scale, nullable, column_id "
                    f"FROM all_tab_columns "
                    f"WHERE owner = '{schema}' AND table_name IN ({in_lit}) "
                    f"AND owner NOT IN ({sys_in_str}) "
                    f"ORDER BY table_name, column_id"
                ),
            },
            {
                "key": "pks",
                "sql": (
                    f"SELECT cc.owner, cc.table_name, cc.column_name "
                    f"FROM all_constraints c JOIN all_cons_columns cc "
                    f"  ON c.constraint_name = cc.constraint_name AND c.owner = cc.owner "
                    f"WHERE c.constraint_type = 'P' AND c.owner = '{schema}' "
                    f"AND cc.table_name IN ({in_lit})"
                ),
            },
            {
                "key": "partition_keys",
                "sql": (
                    f"SELECT owner, name, column_name "
                    f"FROM all_part_key_columns "
                    f"WHERE owner = '{schema}' AND object_type = 'TABLE' "
                    f"AND name IN ({in_lit})"
                ),
            },
        ])
        col_res = res.get("columns", {})
        if "error" in col_res:
            raise RuntimeError(f"JDBC columns {schema}: {col_res['error']}")
        col_rows.extend(tuple(r) for r in col_res.get("rows", []))
        pk_res = res.get("pks", {})
        if "error" not in pk_res:
            pk_rows.extend(tuple(r) for r in pk_res.get("rows", []))
        part_res = res.get("partition_keys", {})
        if "error" not in part_res:
            partition_rows.extend(tuple(r) for r in part_res.get("rows", []))
    return col_rows, pk_rows, partition_rows


async def crawl_oracle(
    conn: Connection,
    *,
    existing_ddl_map: dict[tuple[str, str], datetime | None] | None = None,
    index_scope: set[tuple[str, str]] | None = None,
) -> AsyncIterator[tuple[list[dict], int, list[dict], list[str]]]:
    """Async generator cho Oracle — LUÔN per-schema isolation + INCREMENTAL.

    Yield mỗi batch: `(records, skipped, touched, completed_schemas)`.
    - `records`: bảng MỚI/ĐỔI DDL → full upsert (columns + fingerprint)
    - `skipped`: count schema bị skip lần này
    - `touched`: bảng DDL không đổi → chỉ bump last_crawled_at + stats
    - `completed_schemas`: schema crawl xong batch này (để caller biết
      cùng dropped table khác có bị wipe an toàn không)

    `existing_ddl_map`: snapshot {(schema, table): last_ddl_at} từ cache trước
    crawl. None hoặc {} → mọi bảng mismatch → behavior tương đương full crawl
    (lần đầu sau migration 085 hoặc connection mới).

    `schema_includes` set: dùng list đó.
    `schema_includes` trống: discover schemas rồi loop per-schema.

    Per-schema isolation: schema nào cắt thì skip riêng schema đó. Lần sau
    crawl, schema cũ không bị wipe cache nếu skip-toàn-bộ (caller dùng
    `completed_schemas` cho delete_stale).

    `index_scope`: (schema, table) pairs whose index health is verified —
    the tables pipelines read. None verifies every table (the old, slow way).
    The JDBC fallback keeps its single database-wide probe either way.
    """
    if conn.db_type != "oracle":
        raise NotImplementedError(f"crawl_oracle gọi với db_type={conn.db_type}")

    cf = conn.crawl_filter or {}
    schema_includes = [s.upper() for s in cf.get("schema_includes", [])]
    schema_excludes = {s.upper() for s in cf.get("schema_excludes", [])}
    ddl_map = existing_ddl_map or {}

    # Connect (JDBC fallback nếu version cũ)
    try:
        db = await asyncio.to_thread(_oracle_open_db, conn)
    except Exception as exc:
        from app.core.oracle_jdbc import is_version_incompatible
        if not is_version_incompatible(str(exc)):
            raise
        logger.info(
            "catalog_crawl_oracle_jdbc_fallback",
            host=conn.host, db=conn.database_name, error=str(exc)[:140],
        )
        # JDBC path cũng per-schema + incremental (probe-all nhẹ → columns chỉ
        # schema đổi). Tránh single-shot all_tab_columns (billing 7.9M cột).
        async for item in _crawl_oracle_jdbc_incremental(conn, ddl_map):
            yield item
        return

    try:
        db.call_timeout = _ORACLE_PER_SCHEMA_CALL_TIMEOUT_MS
        sys_in = ", ".join(f"'{s}'" for s in _ORACLE_SYS_SCHEMAS)
        grant_enabled = cf.get("include_only_granted", True)
        if grant_enabled and _oracle_has_system_select_priv(db):
            grant_enabled = False
            logger.info(
                "catalog_crawl_oracle_grant_bypass_any",
                host=conn.host, db=conn.database_name,
                has_schema_filter=bool(schema_includes),
            )

        # Discover khi user không khai
        if not schema_includes:
            try:
                schema_includes = await asyncio.to_thread(
                    _oracle_discover_schemas, db, grant_enabled, sys_in,
                )
            except Exception as exc:
                logger.warning(
                    "catalog_crawl_oracle_discover_failed",
                    host=conn.host, db=conn.database_name, error=str(exc)[:200],
                )
                schema_includes = []
            logger.info(
                "catalog_crawl_oracle_discovered_schemas",
                count=len(schema_includes), grant_filter=grant_enabled,
            )

        # Apply schema_excludes
        if schema_excludes:
            schema_includes = [s for s in schema_includes if s not in schema_excludes]

        total_full = 0
        total_touched = 0
        skipped_schemas = 0
        views_on = include_views(conn)
        for schema in schema_includes:
            # Lát ddl cache cho schema này — O(1) dict comprehension nhỏ.
            ddl_cache_for_schema = {
                t: ddl for (s, t), ddl in ddl_map.items() if s == schema
            }
            index_tables = (
                None if index_scope is None
                else {t for s, t in index_scope if s == schema}
            )
            try:
                full_records, touch_records = await asyncio.to_thread(
                    _fetch_oracle_one_schema_incremental,
                    db, schema, grant_enabled, sys_in, ddl_cache_for_schema,
                    index_tables,
                )
            except Exception as exc:
                logger.warning(
                    "catalog_crawl_oracle_schema_skip",
                    schema=schema, error=str(exc)[:200],
                )
                skipped_schemas += 1
                db = await _oracle_reopen_if_broken(db, conn)
                # KHÔNG đánh dấu schema này completed → delete_stale bỏ qua
                yield ([], 1, [], [])
                continue

            # Views ride on the schema's unit of work. A view failure keeps
            # the tables just read but leaves the schema uncompleted, so no
            # cache row of it — table or view — is deleted on this crawl.
            completed = [schema]
            if views_on:
                try:
                    view_full, view_touch = await asyncio.to_thread(
                        fetch_oracle_schema_views,
                        db, schema, grant_enabled, sys_in, ddl_cache_for_schema,
                    )
                    full_records += view_full
                    touch_records += view_touch
                except Exception as exc:
                    logger.warning(
                        "catalog_crawl_oracle_views_skip",
                        schema=schema, error=str(exc)[:200],
                    )
                    completed = []
                    db = await _oracle_reopen_if_broken(db, conn)

            # Apply table-level filter (table_includes/excludes patterns) trên
            # CẢ 2 path — full và touch.
            if cf.get("table_includes") or cf.get("table_excludes"):
                full_records = [
                    t for t in full_records
                    if _match_crawl_filter(t["schema_name"], t["table_name"], cf)
                ]
                touch_records = [
                    t for t in touch_records
                    if _match_crawl_filter(t["schema_name"], t["table_name"], cf)
                ]

            logger.info(
                "catalog_crawl_oracle_schema_done",
                schema=schema,
                full=len(full_records),
                touched=len(touch_records),
                views_completed=bool(completed) if views_on else None,
            )
            total_full += len(full_records)
            total_touched += len(touch_records)
            # Yield full records theo batch _BATCH_SIZE; touch + completed gửi
            # cùng yield đầu tiên (touch lớn cũng OK — caller bulk update).
            if full_records:
                for i in range(0, len(full_records), _BATCH_SIZE):
                    chunk = full_records[i : i + _BATCH_SIZE]
                    yield (
                        chunk,
                        0,
                        touch_records if i == 0 else [],
                        completed if i == 0 else [],
                    )
            else:
                # Không có full → yield 1 lần với touch + completed
                yield ([], 0, touch_records, completed)

        logger.info(
            "catalog_crawl_listed_oracle",
            connection_id=str(conn.id),
            total_full=total_full,
            total_touched=total_touched,
            skipped_schemas=skipped_schemas,
            grant_filter=grant_enabled,
        )
        if total_full == 0 and total_touched == 0 and skipped_schemas == 0:
            yield ([], 0, [], [])
    finally:
        try:
            db.close()
        except Exception:  # noqa: BLE001
            pass


# [SAFETY #5 2026-06-10] SQL Server grant-only filter — chuẩn HAS_PERMS_BY_NAME.
# Default True (consistent với PG/Oracle). Hardening lý do: dùng login DBA-rộng
# crawl sẽ thấy MỌI bảng `is_ms_shipped=0` user có view-perm — kể cả bảng app khác
# trong cùng instance không có SELECT thực. HAS_PERMS_BY_NAME nhận quoted-name +
# securable type, trả 1 nếu user/role hiện tại có SELECT (bao gồm role chain +
# DENY).
def _sqlserver_grant_clause(include_only_granted: bool) -> str:
    if not include_only_granted:
        return ""
    return (
        " AND HAS_PERMS_BY_NAME("
        "QUOTENAME(s.name) + '.' + QUOTENAME(t.name), "
        "'OBJECT', 'SELECT') = 1"
    )


def _fetch_sqlserver_metadata(conn: Connection):
    """SYNC: pymssql connect + fetch tables/columns/PK qua sys.* catalog.

    Row count = SUM(sys.dm_db_partition_stats.row_count) WHERE index_id IN (0,1)
    (heap=0 hoặc clustered=1) — đếm CHÍNH XÁC dữ liệu CỦA bảng, không nhân lên
    cho mỗi nonclustered index như đếm naive sys.partitions. is_ms_shipped=0 +
    user-defined schema để bỏ system tables.
    """
    import pymssql

    password = decrypt_password(conn.encrypted_password, conn.password_iv)
    db = conn.database_name or "master"
    cnx = pymssql.connect(
        server=conn.host,
        port=conn.port,
        user=conn.username,
        password=password,
        database=db,
        login_timeout=10,
        timeout=_PER_TABLE_TIMEOUT,
    )
    try:
        cf = conn.crawl_filter or {}
        grant_clause = _sqlserver_grant_clause(
            cf.get("include_only_granted", True)
        )
        sys_in = ", ".join(f"'{s}'" for s in _SQLSERVER_SYS_SCHEMAS)

        cur = cnx.cursor()
        # Step 1: tables + row count + size estimate (1 query, group by table)
        cur.execute(
            f"""
            SELECT s.name AS schema_name, t.name AS table_name,
                   ISNULL(SUM(CASE WHEN ps.index_id IN (0,1)
                                   THEN ps.row_count ELSE 0 END), 0) AS row_count_est,
                   ISNULL(SUM(ps.used_page_count), 0) * 8 * 1024 AS size_bytes_est
            FROM sys.tables t
            JOIN sys.schemas s ON s.schema_id = t.schema_id
            LEFT JOIN sys.dm_db_partition_stats ps ON ps.object_id = t.object_id
            WHERE t.is_ms_shipped = 0
              AND s.name NOT IN ({sys_in})
              {grant_clause}
            GROUP BY s.name, t.name
            ORDER BY s.name, t.name
            """
        )
        tables = [
            {
                "schema_name": r[0],
                "table_name": r[1],
                "row_count_est": int(r[2] or 0),
                "size_bytes_est": int(r[3] or 0),
            }
            for r in cur.fetchall()
        ]

        # Step 2: columns — full catalog 1 query, ràng buộc đúng tập granted set
        # (apply grant_clause y hệt) để không pull thừa cho bảng không nằm
        # trong tập tables vừa list.
        cur.execute(
            f"""
            SELECT s.name AS schema_name, t.name AS table_name, c.name AS col_name,
                   tp.name AS data_type, c.max_length, c.precision, c.scale,
                   c.is_nullable, c.column_id
            FROM sys.columns c
            JOIN sys.tables t ON c.object_id = t.object_id
            JOIN sys.schemas s ON s.schema_id = t.schema_id
            JOIN sys.types tp ON c.user_type_id = tp.user_type_id
            WHERE t.is_ms_shipped = 0
              AND s.name NOT IN ({sys_in})
              {grant_clause}
            ORDER BY s.name, t.name, c.column_id
            """
        )
        col_rows = cur.fetchall()

        # Step 3: PKs
        cur.execute(
            f"""
            SELECT s.name AS schema_name, t.name AS table_name, c.name AS col_name
            FROM sys.indexes i
            JOIN sys.tables t ON i.object_id = t.object_id
            JOIN sys.schemas s ON s.schema_id = t.schema_id
            JOIN sys.index_columns ic
              ON i.object_id = ic.object_id AND i.index_id = ic.index_id
            JOIN sys.columns c
              ON ic.object_id = c.object_id AND ic.column_id = c.column_id
            WHERE i.is_primary_key = 1
              AND t.is_ms_shipped = 0
              AND s.name NOT IN ({sys_in})
              {grant_clause}
            """
        )
        pk_rows = cur.fetchall()

        # [SS fork 2026-08-07] Indexed columns — first key col (key_ordinal=1)
        # của bất kỳ index nào (unique, non-unique, PK, clustered) —
        # `is_disabled=0` bỏ index disabled. Rule 3.5 pick_partition_column.
        cur.execute(
            f"""
            SELECT s.name AS schema_name, t.name AS table_name, c.name AS col_name
            FROM sys.indexes i
            JOIN sys.tables t ON i.object_id = t.object_id
            JOIN sys.schemas s ON s.schema_id = t.schema_id
            JOIN sys.index_columns ic
              ON i.object_id = ic.object_id AND i.index_id = ic.index_id
            JOIN sys.columns c
              ON ic.object_id = c.object_id AND ic.column_id = c.column_id
            WHERE ic.key_ordinal = 1
              AND i.is_disabled = 0
              AND i.has_filter = 0
              AND i.type > 0  -- 0 = HEAP (không phải index)
              AND t.is_ms_shipped = 0
              AND s.name NOT IN ({sys_in})
              {grant_clause}
            """
        )
        idx_rows = cur.fetchall()
        cur.close()
        return tables, col_rows, pk_rows, idx_rows
    finally:
        cnx.close()


def _sqlserver_type(
    dtype: str, max_length, precision, scale
) -> str:
    """Format SQL Server type dễ đọc: VARCHAR(50), DECIMAL(18,4), NVARCHAR(MAX)..."""
    dtype_l = dtype.lower()
    # varchar/char/binary: max_length là byte count; -1 = MAX. nvarchar/nchar
    # lưu 2 byte/char nên chia 2.
    if dtype_l in ("varchar", "char", "binary", "varbinary"):
        if max_length == -1:
            return f"{dtype}(MAX)"
        return f"{dtype}({int(max_length)})" if max_length else dtype
    if dtype_l in ("nvarchar", "nchar"):
        if max_length == -1:
            return f"{dtype}(MAX)"
        return f"{dtype}({int(max_length) // 2})" if max_length else dtype
    if dtype_l in ("decimal", "numeric") and precision:
        return f"{dtype}({int(precision)},{int(scale or 0)})"
    return dtype


async def crawl_sqlserver(
    conn: Connection,
) -> AsyncIterator[tuple[list[dict], int]]:
    """Async generator cho SQL Server — parity với crawl_oracle.

    `database_name` = SQL Server database (bắt buộc — sys.* catalog scope theo
    DB hiện tại). pymssql sync → chạy trong thread.
    """
    if conn.db_type != "sqlserver":
        raise NotImplementedError(f"crawl_sqlserver gọi với db_type={conn.db_type}")

    tables, col_rows, pk_rows, idx_rows = await asyncio.to_thread(
        _fetch_sqlserver_metadata, conn
    )

    # Python-side glob filter (parity với MySQL/Oracle)
    cf = conn.crawl_filter or {}
    if cf:
        tables = [
            t for t in tables
            if _match_crawl_filter(t["schema_name"], t["table_name"], cf)
        ]
    logger.info(
        "catalog_crawl_listed_sqlserver",
        connection_id=str(conn.id),
        total=len(tables),
        grant_filter=cf.get("include_only_granted", True),
    )
    if not tables:
        yield ([], 0)
        return

    pks_by_key: dict[tuple[str, str], set[str]] = {}
    for schema_n, tbl, col in pk_rows:
        pks_by_key.setdefault((schema_n, tbl), set()).add(col)
    idxs_by_key: dict[tuple[str, str], set[str]] = {}
    for schema_n, tbl, col in idx_rows:
        idxs_by_key.setdefault((schema_n, tbl), set()).add(col)
    cols_by_key: dict[tuple[str, str], list[dict]] = {}
    for schema_n, tbl, name, dtype, max_len, prec, scale, nullable, _pos in col_rows:
        pks = pks_by_key.get((schema_n, tbl), set())
        idxs = idxs_by_key.get((schema_n, tbl), set())
        cols_by_key.setdefault((schema_n, tbl), []).append(
            {
                "name": name,
                "data_type": _sqlserver_type(dtype, max_len, prec, scale),
                "nullable": bool(nullable),
                "is_primary_key": name in pks,
                "is_indexed": name in idxs,
            }
        )

    skipped = 0
    batch: list[dict] = []
    for t in tables:
        key = (t["schema_name"], t["table_name"])
        batch.append({**t, "columns": cols_by_key.get(key, [])})
        if len(batch) >= _BATCH_SIZE:
            yield (batch, skipped)
            batch = []
            skipped = 0
    if batch or skipped:
        yield (batch, skipped)


async def _adapt_legacy_2tuple(
    gen: AsyncIterator[tuple[list[dict], int]],
) -> AsyncIterator[tuple[list[dict], int, list[dict], list[str]]]:
    """Wrap PG/MySQL/MSSQL (2-tuple yield) → 4-tuple uniform.

    Touched=[] vì các crawler đó luôn full-fetch mọi bảng (chưa có incremental).
    completed_schemas=[] → caller fallback global delete_stale (hành vi cũ).
    """
    async for batch, skipped in gen:
        yield (batch, skipped, [], [])


def crawl_source(
    conn: Connection,
    *,
    existing_ddl_map: dict[tuple[str, str], datetime | None] | None = None,
    index_scope: set[tuple[str, str]] | None = None,
) -> AsyncIterator[tuple[list[dict], int, list[dict], list[str]]]:
    """Dispatch crawler theo db_type. Raise rõ ràng nếu chưa support.

    Yield uniform 4-tuple: (records, skipped, touched, completed_schemas).
    `existing_ddl_map` chỉ Oracle dùng (incremental); crawler khác ignore.
    """
    if conn.db_type == "postgresql":
        return _adapt_legacy_2tuple(crawl_postgres(conn))
    if conn.db_type == "mysql":
        return _adapt_legacy_2tuple(crawl_mysql(conn))
    if conn.db_type == "oracle":
        return crawl_oracle(
            conn, existing_ddl_map=existing_ddl_map, index_scope=index_scope,
        )
    if conn.db_type == "sqlserver":
        return _adapt_legacy_2tuple(crawl_sqlserver(conn))
    raise NotImplementedError(
        f"catalog_crawler chưa support db_type={conn.db_type}; chỉ {_SUPPORTED}"
    )


async def crawl_with_timeout(
    conn: Connection,
    *,
    existing_ddl_map: dict[tuple[str, str], datetime | None] | None = None,
) -> AsyncIterator[tuple[list[dict], int, list[dict], list[str]]]:
    """Wrap `crawl_source` với asyncio timeout cho lần connect đầu."""
    try:
        async with asyncio.timeout(_PER_TABLE_TIMEOUT * 2):
            async for batch in crawl_source(conn, existing_ddl_map=existing_ddl_map):
                yield batch
    except TimeoutError:
        logger.error(
            "catalog_crawl_timeout",
            connection_id=str(conn.id),
            timeout_sec=_PER_TABLE_TIMEOUT * 2,
        )
        raise
