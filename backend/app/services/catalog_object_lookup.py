"""Look up one Oracle table or view by name and cache it (13/10/2026).

Heavy sources are crawled once a night (BSS at 20:00, 3–56 min), so an
object created after the crawl — the view ``QLSC.V_BC_SUCO_CSHT`` at 22:29 on
12/10 — stays out of the table picker for up to a day. Like an AWS DMS
``explicit`` selection rule, the operator names the object and this reads it
straight from the dictionary.

This is a bounded probe, not a crawl (D-035 keeps crawls out of the API, see
D-127): a handful of dictionary queries on one object (0.1 s on BSS),
``call_timeout`` per query and a hard wall time. Index health is checked for
this one table only, never with the database-wide UNUSABLE scan.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import structlog
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import NotFoundException, ValidationException
from app.models.catalog import SourceTableCache
from app.models.connection import Connection
from app.repositories.catalog_repository import SourceTableCacheRepository
from app.services.oracle_index_health import index_rows_for_schema
from app.services.catalog_oracle_views import (
    VIEW,
    assemble_view_records,
    view_columns_sql,
    view_record,
)

logger = structlog.get_logger()

_CALL_TIMEOUT_MS = 10_000
_WALL_TIMEOUT_SEC = 20


@dataclass
class LookupOutcome:
    row: SourceTableCache
    # The nightly crawl will not refresh (or drop) it: its schema is outside
    # the crawl filter, or it is a view on a connection that does not crawl
    # views.
    outside_crawl_scope: bool


class _Missing(Exception):
    def __init__(self, synonym_target: str | None = None):
        self.synonym_target = synonym_target


class _Rejected(Exception):
    pass


def normalize_identifier(raw: str) -> str:
    """Oracle folds unquoted names to upper case; a quoted name is exact."""
    text = (raw or "").strip()
    if len(text) >= 2 and text[0] == text[-1] == '"':
        return text[1:-1]
    return text.upper()


def _privilege_ok(cur, owner: str, name: str) -> bool:
    cur.execute(
        "SELECT 1 FROM dual WHERE :o = USER "
        "UNION ALL "
        "SELECT 1 FROM all_tab_privs "
        "WHERE table_schema = :o AND table_name = :n "
        "AND privilege IN ('SELECT', 'READ') "
        "AND (grantee = USER OR grantee = 'PUBLIC' "
        "     OR grantee IN (SELECT granted_role FROM user_role_privs))",
        {"o": owner, "n": name},
    )
    return cur.fetchone() is not None


def _read_object(conn: Connection, owner: str, name: str) -> dict[str, Any]:
    """SYNC: one cache record for OWNER.NAME, or raise _Missing / _Rejected."""
    from app.services.catalog_crawler import (
        _ORACLE_SYS_SCHEMAS,
        _ora_dt_to_utc,
        _oracle_assemble_batch,
        _oracle_fetch_columns_for_tables,
        _oracle_has_system_select_priv,
        _oracle_open_db,
    )

    db = _oracle_open_db(conn)
    try:
        db.call_timeout = _CALL_TIMEOUT_MS
        cur = db.cursor()
        cur.execute(
            "SELECT object_type, object_id, status, last_ddl_time FROM all_objects "
            "WHERE owner = :o AND object_name = :n "
            "AND object_type IN ('TABLE', 'VIEW')",
            {"o": owner, "n": name},
        )
        found = cur.fetchone()
        if found is None:
            cur.execute(
                "SELECT table_owner, table_name FROM all_synonyms "
                "WHERE owner IN (:o, 'PUBLIC') AND synonym_name = :n",
                {"o": owner, "n": name},
            )
            target = cur.fetchone()
            raise _Missing(f"{target[0]}.{target[1]}" if target else None)
        obj_type, object_id, status, ddl = found
        if owner in _ORACLE_SYS_SCHEMAS:
            raise _Rejected(f"{owner} là schema hệ thống của Oracle, không nạp dữ liệu từ đây.")
        grant_filter = (conn.crawl_filter or {}).get("include_only_granted", True)
        if grant_filter and not _oracle_has_system_select_priv(db):
            if not _privilege_ok(cur, owner, name):
                raise _Rejected(
                    f"Tài khoản {conn.username} thấy {owner}.{name} nhưng không có "
                    "quyền SELECT trên nó — pipeline sẽ không đọc được."
                )
        ddl_at = _ora_dt_to_utc(ddl)
        if obj_type == VIEW:
            if status != "VALID":
                raise _Rejected(
                    f"View {owner}.{name} đang {status} ở nguồn. Oracle sẽ biên dịch lại "
                    "khi view được dùng; nếu vẫn lỗi, nhờ DBA kiểm tra (ALTER VIEW … COMPILE)."
                )
            cur.execute(view_columns_sql(":o", "(:n)"), {"o": owner, "n": name})
            records = assemble_view_records(
                [view_record(owner, name, ddl_at, object_id, status)], cur.fetchall(),
            )
        else:
            cur.execute(
                "SELECT NVL(num_rows, 0), NVL(blocks, 0) * 8192 FROM all_tables "
                "WHERE owner = :o AND table_name = :n",
                {"o": owner, "n": name},
            )
            rows_est, size_est = cur.fetchone() or (0, 0)
            sys_in = ", ".join(f"'{s}'" for s in _ORACLE_SYS_SCHEMAS)
            # This table's indexes only — never the database-wide scan.
            index_rows = index_rows_for_schema(db, owner, [name])
            fetched = _oracle_fetch_columns_for_tables(
                db, owner, False, sys_in, [name], index_rows=index_rows,
            )
            records = _oracle_assemble_batch(
                [{
                    "schema_name": owner, "table_name": name,
                    "row_count_est": int(rows_est or 0),
                    "size_bytes_est": int(size_est or 0),
                    "last_ddl_at": ddl_at,
                    "object_type": "TABLE",
                    "source_object_id": int(object_id),
                    "source_object_status": status,
                }],
                *fetched,
            )
            checked = datetime.now(timezone.utc).isoformat()
            for col in (records[0]["columns"] if records else []):
                col.update(index_health="verified", index_checked_at=checked)
        if not records or not records[0]["columns"]:
            raise _Rejected(f"Oracle không trả về cột nào của {owner}.{name}.")
        return records[0]
    finally:
        db.close()


def _outside_crawl_scope(conn: Connection, schema: str, table: str, obj_type: str) -> bool:
    from app.services.catalog_crawler import _match_crawl_filter

    cf = conn.crawl_filter or {}
    includes = [s.upper() for s in cf.get("schema_includes", [])]
    excludes = {s.upper() for s in cf.get("schema_excludes", [])}
    if (includes and schema not in includes) or schema in excludes:
        return True
    if (cf.get("table_includes") or cf.get("table_excludes")) and not _match_crawl_filter(
        schema, table, cf,
    ):
        return True
    return obj_type == VIEW and not cf.get("include_views")


async def lookup_source_object(
    session: AsyncSession, conn: Connection, schema: str, name: str,
) -> LookupOutcome:
    if conn.db_type != "oracle":
        raise ValidationException(
            "Tra theo tên hiện chỉ hỗ trợ nguồn Oracle. Với nguồn khác, bấm "
            "\"Làm mới\" catalog của kết nối."
        )
    owner, obj = normalize_identifier(schema), normalize_identifier(name)
    if not owner or not obj:
        raise ValidationException("Cần nhập đủ schema và tên bảng/view, vd QLSC.V_BC_SUCO_CSHT.")
    started = datetime.now()
    try:
        record = await asyncio.wait_for(
            asyncio.to_thread(_read_object, conn, owner, obj), timeout=_WALL_TIMEOUT_SEC,
        )
    except _Missing as miss:
        hint = (
            f" {owner}.{obj} là synonym trỏ tới {miss.synonym_target} — hãy tra tên đó."
            if miss.synonym_target else ""
        )
        raise NotFoundException(
            f"Không thấy bảng/view {owner}.{obj} mà tài khoản {conn.username} nhìn thấy "
            f"trên {conn.name}.{hint}"
        ) from None
    except _Rejected as rej:
        raise ValidationException(str(rej)) from None
    except TimeoutError:
        raise ValidationException(
            f"Nguồn {conn.name} không trả lời trong {_WALL_TIMEOUT_SEC} giây. "
            "Thử lại sau, hoặc chờ lần crawl kế tiếp."
        ) from None
    except Exception as exc:  # noqa: BLE001 — driver errors become a readable 422
        logger.warning(
            "catalog_lookup_failed", connection_id=str(conn.id),
            object=f"{owner}.{obj}", error=str(exc)[:300],
        )
        raise ValidationException(
            f"Không đọc được {owner}.{obj} từ nguồn: {str(exc).splitlines()[0][:200]}"
        ) from None

    repo = SourceTableCacheRepository(session)
    await repo.upsert_batch(conn.id, [record])
    rows = await repo.list_by_pairs(conn.id, [(owner, obj)])
    logger.info(
        "catalog_lookup_cached", connection_id=str(conn.id), object=f"{owner}.{obj}",
        object_type=record["object_type"], columns=len(record["columns"]),
        elapsed_ms=int((datetime.now() - started).total_seconds() * 1000),
    )
    return LookupOutcome(
        row=rows[0],
        outside_crawl_scope=_outside_crawl_scope(conn, owner, obj, record["object_type"]),
    )
