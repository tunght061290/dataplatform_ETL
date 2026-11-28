"""Pipeline source introspection (Phase 3.4).

Mục đích: trả `COUNT(*)` trên source table để FE hiển thị progress bar
`rows_written / source_count` trong khi run đang chạy. Best-effort:
- Hard timeout 5s (asyncio.wait_for) — KHÔNG block UI nếu DB chậm.
- Connection-failure / driver-unsupported → trả `count=None + error` chứ KHÔNG raise.
- Hiện chỉ support postgresql + mysql (đồng bộ với connection test).
- Identifier (schema/table) phải qua `_safe_ident()` để chặn SQL injection
  (chỉ alnum + underscore, độ dài hợp lệ).
"""
from __future__ import annotations

import asyncio
import re
import time
from typing import Any, Optional
from uuid import UUID

import structlog

from app.core.exceptions import NotFoundException, ValidationException
from app.core.security import decrypt_password
from app.repositories.connection_repository import ConnectionRepository
from app.repositories.pipeline_repository import PipelineRepository
from app.repositories.pipeline_table_repository import PipelineTableRepository

logger = structlog.get_logger()

_SUPPORTED = {"postgresql", "mysql"}
_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
_TIMEOUT_SEC = 5


def _safe_ident(value: str) -> str:
    if not value or not _IDENT_RE.match(value):
        raise ValidationException(f"Identifier không hợp lệ: {value!r}")
    return value


class PipelineSourceInspector:
    def __init__(
        self,
        pipe_repo: PipelineRepository,
        conn_repo: ConnectionRepository,
        table_repo: Optional[PipelineTableRepository] = None,
    ):
        self.pipe_repo = pipe_repo
        self.conn_repo = conn_repo
        self.table_repo = table_repo

    async def count_source_rows(self, pipeline_id: UUID) -> dict:
        """Trả `{count, elapsed_ms, error}`. Không bao giờ raise driver error.

        [BUG-FIX 2026-05-16 — Multi-table progress]
        Pre-fix: chỉ đếm `pipe.source_table` (field legacy = tables[0]) → với
        pipeline N-bảng, UI hiển thị progress 1,000,100% vì rows_written
        (tổng N bảng) / count (chỉ bảng đầu).
        Post-fix: nếu pipeline có >1 bảng trong `pipeline_tables`, trả
        `count=None + error='multi_table'` để FE ẨN progress bar. Không sum
        COUNT(*) qua N bảng vì (a) đắt — bảng triệu dòng × N = timeout, (b)
        approximate — source liên tục thay đổi nên tổng vô nghĩa.
        """
        pipe = await self.pipe_repo.get_by_id(pipeline_id)
        if not pipe:
            raise NotFoundException(f"Pipeline {pipeline_id} không tồn tại")

        conn = await self.conn_repo.get_by_id(pipe.source_connection_id)
        if not conn:
            raise NotFoundException(
                f"Source connection {pipe.source_connection_id} không tồn tại"
            )

        # Multi-table check (D-028) — ẩn progress nếu pipeline có nhiều bảng.
        if self.table_repo is not None:
            tables = await self.table_repo.list_by_pipeline(pipeline_id)
            if len(tables) > 1:
                return {
                    "count": None,
                    "elapsed_ms": 0,
                    "error": "multi_table",
                    "table_count": len(tables),
                }

        if conn.db_type not in _SUPPORTED:
            return {
                "count": None,
                "elapsed_ms": 0,
                "error": f"Driver '{conn.db_type}' chưa hỗ trợ count",
            }

        # Validate identifiers TRƯỚC khi build SQL
        try:
            table = _safe_ident(pipe.source_table)
            schema = _safe_ident(pipe.source_schema) if pipe.source_schema else None
        except ValidationException as e:
            return {"count": None, "elapsed_ms": 0, "error": e.message}

        password = decrypt_password(conn.encrypted_password, conn.password_iv)
        start = time.monotonic()
        try:
            if conn.db_type == "postgresql":
                count = await asyncio.wait_for(
                    _count_postgresql(
                        conn.host, conn.port, conn.database_name,
                        conn.username, password, conn.ssl_enabled,
                        schema, table,
                    ),
                    timeout=_TIMEOUT_SEC,
                )
            else:  # mysql
                count = await asyncio.wait_for(
                    _count_mysql(
                        conn.host, conn.port, conn.database_name,
                        conn.username, password, conn.ssl_enabled,
                        schema, table,
                    ),
                    timeout=_TIMEOUT_SEC,
                )
            elapsed = int((time.monotonic() - start) * 1000)
            return {"count": int(count), "elapsed_ms": elapsed, "error": None}
        except asyncio.TimeoutError:
            return {
                "count": None,
                "elapsed_ms": _TIMEOUT_SEC * 1000,
                "error": f"Timeout sau {_TIMEOUT_SEC}s — table quá lớn",
            }
        except Exception as e:  # noqa: BLE001
            logger.warning(
                "source_count_failed",
                pipeline_id=str(pipeline_id),
                db_type=conn.db_type,
                error=str(e),
            )
            return {
                "count": None,
                "elapsed_ms": int((time.monotonic() - start) * 1000),
                "error": f"Count thất bại: {e}",
            }


# ─── Driver helpers ──────────────────────────────────────────────────────
async def _count_postgresql(
    host: str, port: int, database: str, user: str, password: str,
    ssl: bool, schema: Optional[str], table: str,
) -> int:
    import asyncpg

    # [P1-4 / 2026-05-28] dùng ssl.SSLContext tương đương _count_mysql thay
    # vì string "require" — asyncpg "require" chỉ encrypt mà KHÔNG verify CA
    # hostname. SSLContext default sẽ verify cert/hostname (banking grade).
    ssl_param: Any = False
    if ssl:
        import ssl as ssl_lib
        ssl_param = ssl_lib.create_default_context()

    conn = await asyncpg.connect(
        host=host, port=port, user=user, password=password,
        database=database, ssl=ssl_param,
    )
    try:
        if schema:
            sql = f'SELECT COUNT(*) FROM "{schema}"."{table}"'
        else:
            sql = f'SELECT COUNT(*) FROM "{table}"'
        val = await conn.fetchval(sql)
        return int(val or 0)
    finally:
        await conn.close()


async def _count_mysql(
    host: str, port: int, database: str, user: str, password: str,
    ssl: bool, schema: Optional[str], table: str,
) -> int:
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
            # MySQL: schema = database; nếu được pass thì dùng full qualify
            if schema:
                await cur.execute(f"SELECT COUNT(*) FROM `{schema}`.`{table}`")
            else:
                await cur.execute(f"SELECT COUNT(*) FROM `{table}`")
            row = await cur.fetchone()
            return int(row[0] if row else 0)
    finally:
        conn.close()
