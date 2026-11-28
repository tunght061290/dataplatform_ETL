"""Query executor — chạy SQL trên datalake.

Hỗ trợ 2 dialect (settings.DATALAKE_DIALECT):
- "starrocks": aiomysql → StarRocks FE (MySQL wire, port 9030)
- "postgres":  asyncpg  → PostgreSQL datalake DB (legacy Phase 1-3)

Mở 1 connection mới mỗi lần execute (Phase 2.3 đơn giản; Phase 5+ có thể pool).
"""
import asyncio
import re
import time
from typing import Any
from app.core.starrocks_dsn import parse_starrocks_dsn

import structlog

from app.core.config import settings
from app.core.exceptions import ValidationException

logger = structlog.get_logger()

# [M11-C1 pre-tag round 3] Track active StarRocks queries so cancel endpoint
# can KILL QUERY <thread_id>. Key = cancel_key (user_id str), value = thread_id.
_active_sr_queries: dict[str, int] = {}

_TABLE_RE = re.compile(
    r"\b(?:from|join)\s+([a-zA-Z_][\w]*(?:\.[a-zA-Z_][\w]*){0,2})",
    re.IGNORECASE,
)


def extract_tables(sql: str) -> list[str]:
    """Best-effort: lấy tên bảng từ FROM/JOIN. KHÔNG perfect — chỉ phục vụ logging.

    [2026-06-11] Sau 63f6616, workspace expand `raw.t` → `iceberg_catalog.raw.t`
    TRƯỚC khi extract chạy; regex 2-segment cũ match nhầm `iceberg_catalog.raw`
    (access history ghi sai tên bảng). Giờ match tới 3 segment và chuẩn hoá
    `catalog.schema.table` → `schema.table` để giữ format history cũ.
    """
    seen: list[str] = []
    for m in _TABLE_RE.finditer(sql):
        name = m.group(1)
        parts = name.split(".")
        if len(parts) == 3:
            name = ".".join(parts[-2:])
        if name not in seen:
            seen.append(name)
    return seen


def _resolve_timeout(
    timeout_seconds: int | None, roles: list[str] | None
) -> int:
    """Module 11 P1-1 audit 2026-05-19: per-role timeout.

    Precedence:
      1) explicit `timeout_seconds` từ caller
      2) admin/de  → QUERY_TIMEOUT_ADMIN_SECONDS (300s default)
      3) khác      → QUERY_TIMEOUT_DEFAULT_SECONDS (60s default)
      4) fallback  → legacy QUERY_TIMEOUT_SECONDS
    """
    if timeout_seconds is not None:
        return timeout_seconds
    if roles and any(r in roles for r in ("admin", "de")):
        return settings.QUERY_TIMEOUT_ADMIN_SECONDS
    if roles is not None:
        return settings.QUERY_TIMEOUT_DEFAULT_SECONDS
    return settings.QUERY_TIMEOUT_SECONDS


async def execute_select(
    sql: str,
    *,
    timeout_seconds: int | None = None,
    roles: list[str] | None = None,
    cancel_key: str | None = None,
) -> tuple[list[str], list[str], list[list[Any]], int]:
    """Chạy SELECT trên datalake, trả (columns, types, rows, duration_ms).

    `roles` được dùng để pick timeout phù hợp khi `timeout_seconds` không set.
    `cancel_key` (typically user_id) enables cancel_active_query() to KILL QUERY.
    """
    if not sql or not sql.strip():
        raise ValidationException("SQL rỗng")

    resolved_timeout = _resolve_timeout(timeout_seconds, roles)
    if settings.DATALAKE_DIALECT == "starrocks":
        return await _execute_starrocks(sql, timeout_seconds=resolved_timeout, cancel_key=cancel_key)
    return await _execute_postgres(sql, timeout_seconds=resolved_timeout)


async def _execute_starrocks(
    sql: str, *, timeout_seconds: int | None = None, cancel_key: str | None = None,
) -> tuple[list[str], list[str], list[list[Any]], int]:
    import aiomysql

    timeout = timeout_seconds or settings.QUERY_TIMEOUT_SECONDS
    cfg = parse_starrocks_dsn(
        settings.STARROCKS_URL or "mysql+aiomysql://root:@starrocks-fe:9030"
    )

    start = time.monotonic()
    conn = await aiomysql.connect(
        **cfg.aiomysql_kwargs(include_db=True, connect_timeout=10),
    )
    try:
        # [M11-C1 pre-tag round 3] Register thread_id for cancel support.
        # aiomysql stores it as conn._reader.server_thread_id after handshake,
        # but the public way is SELECT CONNECTION_ID().
        if cancel_key:
            async with conn.cursor() as id_cur:
                await id_cur.execute("SELECT CONNECTION_ID()")
                row = await id_cur.fetchone()
                if row:
                    _active_sr_queries[cancel_key] = int(row[0])

        # [M11 P0-B deep re-audit 2026-05-19] Use fetchmany capped at
        # QUERY_MAX_ROWS_RETURNED+1 so a hostile inner LIMIT (e.g.
        # `SELECT * FROM (SELECT … LIMIT 10000000) t`) can't pull the entire
        # rowset into memory before the post-fetch slice trims it. The +1
        # lets the caller detect "result was capped" without a separate query.
        max_rows = settings.QUERY_MAX_ROWS_RETURNED + 1
        async with conn.cursor(aiomysql.DictCursor) as cur:
            await asyncio.wait_for(cur.execute(sql), timeout=timeout)
            rows_raw: list[dict[str, Any]] = await cur.fetchmany(max_rows)
    finally:
        if cancel_key:
            _active_sr_queries.pop(cancel_key, None)
        conn.close()
    duration_ms = int((time.monotonic() - start) * 1000)

    if not rows_raw:
        return [], [], [], duration_ms

    columns = list(rows_raw[0].keys())
    sample = rows_raw[0]
    types = [
        type(sample[c]).__name__ if sample[c] is not None else "unknown"
        for c in columns
    ]
    rows = [[r[c] for c in columns] for r in rows_raw]
    return columns, types, rows, duration_ms


async def _execute_postgres(
    sql: str, *, timeout_seconds: int | None = None
) -> tuple[list[str], list[str], list[list[Any]], int]:
    import asyncpg

    timeout = timeout_seconds or settings.QUERY_TIMEOUT_SECONDS

    start = time.monotonic()
    conn = await asyncpg.connect(
        host=settings.DATALAKE_HOST,
        port=settings.DATALAKE_PORT,
        user=settings.DATALAKE_USER,
        password=settings.DATALAKE_PASSWORD,
        database=settings.DATALAKE_DB,
    )
    try:
        records: list[asyncpg.Record] = await asyncio.wait_for(
            conn.fetch(sql), timeout=timeout
        )
    finally:
        await conn.close()
    duration_ms = int((time.monotonic() - start) * 1000)

    if not records:
        return [], [], [], duration_ms

    columns = list(records[0].keys())
    sample = records[0]
    types = [
        type(sample[c]).__name__ if sample[c] is not None else "unknown"
        for c in columns
    ]
    rows = [[r[c] for c in columns] for r in records]
    return columns, types, rows, duration_ms


# ─── Cancel support ────────────────────────────────────────────────────
async def cancel_active_query(cancel_key: str) -> bool:
    """[M11-C1 pre-tag round 3] Kill a running StarRocks query by cancel_key.

    Opens a separate management connection to StarRocks and runs
    `KILL QUERY <thread_id>`. Returns True if a query was found and killed.
    """
    thread_id = _active_sr_queries.pop(cancel_key, None)
    if thread_id is None:
        return False

    if settings.DATALAKE_DIALECT != "starrocks":
        return False

    import aiomysql

    cfg = parse_starrocks_dsn(
        settings.STARROCKS_URL or "mysql+aiomysql://root:@starrocks-fe:9030"
    )
    try:
        mgmt_conn = await aiomysql.connect(
            **cfg.aiomysql_kwargs(connect_timeout=5),
        )
        try:
            async with mgmt_conn.cursor() as cur:
                await cur.execute(f"KILL QUERY {thread_id}")
            logger.info("query_killed", thread_id=thread_id, cancel_key=cancel_key)
        finally:
            mgmt_conn.close()
        return True
    except Exception:
        logger.warning(
            "query_kill_failed",
            thread_id=thread_id,
            cancel_key=cancel_key,
            exc_info=True,
        )
        return False
