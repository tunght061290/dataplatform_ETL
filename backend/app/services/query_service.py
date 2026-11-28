"""Query service — orchestrator cho M4 SQL Workspace.

Workflow `execute`:
  1) validate role-based (SELECT cho DA/Business)
  2) auto LIMIT cho DA/Business nếu thiếu
  3) execute trên datalake
  4) PII mask theo role (mock list từ settings — D-020)
  5) ghi history (success/failed) + trim 100 record gần nhất / user

Workflow `save_query`:
  - INSERT mới nếu chưa có name; nếu trùng → version += 1, push bản cũ vào
    previous_versions (giữ 5 bản).
"""
from __future__ import annotations

import uuid as _uuid
from typing import TYPE_CHECKING
from uuid import UUID

import structlog

if TYPE_CHECKING:
    from app.models.user import User

from app.core.config import settings
from app.core.exceptions import (
    AppException,
    ConflictException,
    ForbiddenException,
    NotFoundException,
)


class QueryExecutionException(AppException):
    """Lỗi khi chạy SQL trên datalake (driver/syntax/permission)."""

    status_code = 400
    error_code = "query_execution_error"
from app.models.query import QueryHistory, SavedQuery
from app.repositories.query_repository import (
    QueryHistoryRepository,
    SavedQueryRepository,
)
from app.schemas.query import (
    QueryColumn,
    QueryExecuteRequest,
    QueryExecuteResponse,
    SavedQueryCreate,
    SavedQueryUpdate,
)
from app.services import pii_mask_service, sql_validator
from app.services.query_executor import execute_select, extract_tables

logger = structlog.get_logger()

# Module 11 P0-4 audit 2026-05-19 (D-Module11-A): bumped 100→settings driven.
# NHNN TT09 §5 yêu cầu 5 năm retention; v1.0 stopgap = 5000/user. v1.1 sẽ
# partition + Dagster archive ra MinIO cold.
_SAVED_VERSIONS_KEEP = 5       # spec: giữ 5 version cũ trong previous_versions


class QueryService:
    def __init__(
        self,
        history_repo: QueryHistoryRepository,
        saved_repo: SavedQueryRepository,
    ):
        self.history_repo = history_repo
        self.saved_repo = saved_repo

    # ─── Execute ─────────────────────────────────────────────────────────
    async def execute(
        self,
        payload: QueryExecuteRequest,
        *,
        user_id: UUID,
        roles: list[str],
        user: "User | None" = None,
        unsafe_no_limit: bool = False,
    ) -> QueryExecuteResponse:
        """Execute SQL trên datalake.

        Module 11 P0-3 audit 2026-05-19: `unsafe_no_limit=True` bỏ cap
        `QUERY_MAX_ROWS_RETURNED` — CHỈ admin được dùng. Non-admin sẽ bị
        ForbiddenException ngay đầu. Mỗi lần admin dùng → emit
        QUERY_EXECUTE_UNSAFE_NO_LIMIT audit event (severity=warning).
        """
        is_admin = "admin" in roles
        if unsafe_no_limit and not is_admin:
            raise ForbiddenException(
                "Chỉ admin được phép bỏ giới hạn số dòng trả về"
            )
        # 2026-06-11 — "Xem với vai" (role simulation). Admin-only: validator,
        # auto-limit, tag masking và PII mask chạy theo `as_role`; audit/history
        # vẫn ghi role THẬT (kèm metadata simulated_role) để không làm sai lệch
        # access log. PermissionEnforcer + shadow engine giữ role thật vì chúng
        # tra quyền theo user object, không theo roles list.
        simulated_role: "str | None" = None
        if payload.as_role:
            if not is_admin:
                raise ForbiddenException("Chỉ admin được dùng 'Xem với vai'")
            simulated_role = payload.as_role
        effective_roles = [simulated_role] if simulated_role else roles
        # T1.6 (2026-05-16) — Translate Snowflake-style AT()/BEFORE() syntax to
        # StarRocks FOR TIMESTAMP|VERSION AS OF before any downstream parsing.
        # rewrite_time_travel is a no-op when the SQL doesn't contain time-travel
        # syntax, so the existing validator + enforcer paths are unaffected.
        from app.services.lake_identifier_case import resolve_identifier_case
        from app.services.time_travel_service import rewrite_time_travel
        from app.services.lake_sql_refs import expand_short_iceberg_refs
        # [2026-09-26] `raw.BI_X` → real Iceberg spelling (SR matches table
        # names case-sensitively; the lake holds both UPPER and lower names).
        rewritten_sql = await resolve_identifier_case(payload.sql)
        # [2026-06-11] Workspace cho gõ/insert ngắn `raw.x` (đồng nhất UI) →
        # expand `iceberg_catalog.raw.x` để StarRocks resolve (raw ở external
        # catalog). `mart.x` đã chạy được vì default_catalog là current.
        rewritten_sql = expand_short_iceberg_refs(rewritten_sql)
        rewritten_sql = rewrite_time_travel(rewritten_sql)

        # 1) validate
        sql_validator.validate_for_role(rewritten_sql, effective_roles)

        # 2) auto LIMIT cho DA/Business
        is_admin_or_de = any(r in effective_roles for r in ("admin", "de"))
        if is_admin_or_de:
            final_sql, auto_limit_applied = rewritten_sql, False
        else:
            final_sql, auto_limit_applied = sql_validator.inject_auto_limit(
                rewritten_sql, settings.QUERY_AUTO_LIMIT
            )

        # No row-level permission rewrite or tag masking in the batch
        # platform: access to the lake is by role (validator above + LIMIT).
        applied_policies: list[str] = []

        tables_accessed = extract_tables(final_sql)

        # 2.7) [M11 P0-B deep re-audit 2026-05-19] Hard outer-LIMIT defence.
        # `inject_auto_limit` only adds LIMIT when no LIMIT exists anywhere
        # in the text — a hostile inner LIMIT (`… (SELECT * FROM t LIMIT
        # 10000000) …`) bypasses it. enforce_outer_limit AST-wraps the SQL
        # with a guaranteed outermost LIMIT QUERY_MAX_ROWS_RETURNED so the
        # planner never returns more than that to the driver. Admins using
        # unsafe_no_limit opt out (same gate as the post-fetch row cap).
        if not unsafe_no_limit:
            final_sql = sql_validator.enforce_outer_limit(
                final_sql, settings.QUERY_MAX_ROWS_RETURNED,
            )

        # 3) execute
        try:
            # Module 11 P1-1 — pass roles để executor pick per-role timeout
            # (admin/de: 300s, others: 60s).
            columns, types, rows, duration_ms = await execute_select(
                final_sql, roles=effective_roles, cancel_key=str(user_id),
            )
        except Exception as e:  # noqa: BLE001 — capture mọi lỗi driver / SQL
            # Module 11 P0-2 audit 2026-05-19: sanitize exception. Log full
            # stack server-side với error_id; client nhận message đã parse
            # (SQL errors: tên cột/bảng sai + dòng/cột; infra errors: mô tả
            # chung không leak connection details).
            from app.core.error_messages import humanize_build_error
            error_id = _uuid.uuid4().hex[:8]
            logger.exception(
                "query_execute_failed",
                user_id=str(user_id),
                error_id=error_id,
            )
            safe_msg = humanize_build_error(str(e), action="Chạy truy vấn")
            sanitized = f"{safe_msg} (mã lỗi: {error_id})"
            await self._record_history(
                user_id=user_id,
                sql_text=payload.sql,
                database_name=payload.database,
                status="failed",
                error_message=sanitized,
                row_count=None,
                duration_ms=None,
                tables_accessed=tables_accessed,
                pii_columns_accessed=[],
            )
            # Commit history TRƯỚC khi raise — exception sẽ làm get_db rollback,
            # nên cần persist record failed ngay.
            await self.history_repo.session.commit()
            # Wrap thành AppException để đi qua `app_exception_handler` (BaseHTTPMiddleware
            # quirk: raw Exception bị re-raise bypass general handler).
            raise QueryExecutionException(sanitized) from e

        # Module 11 P0-3 audit 2026-05-19: global row cap cho mọi role.
        # Admin có thể bypass qua `?unsafe_no_limit=true` (emit audit event).
        row_cap_applied = False
        if not unsafe_no_limit and len(rows) > settings.QUERY_MAX_ROWS_RETURNED:
            rows = rows[: settings.QUERY_MAX_ROWS_RETURNED]
            row_cap_applied = True

        # 4) PII mask
        masked_rows, pii_columns_accessed = pii_mask_service.mask_rows(
            columns, rows, effective_roles
        )
        pii_masked = bool(pii_columns_accessed) and pii_mask_service.should_mask(
            effective_roles
        )

        # 5) history — [BUGFIX 2026-06-02] fail-soft. Query CHẠY XONG rồi mới ghi
        # history; nếu query chạy lâu (vd introspect/analytical nặng) PG conn của
        # request có thể bị đóng (idle-in-transaction timeout) → INSERT raise
        # "connection is closed". TRƯỚC đây lỗi này nổi lên thành HTTP 500 DÙ
        # query đã thành công. Giờ nuốt lỗi + log: kết quả query vẫn trả về,
        # history/audit best-effort (như audit + access_logger bên dưới).
        try:
            history_row = await self._record_history(
                user_id=user_id,
                sql_text=payload.sql,
                database_name=payload.database,
                status="success",
                error_message=None,
                row_count=len(masked_rows),
                duration_ms=duration_ms,
                tables_accessed=tables_accessed,
                pii_columns_accessed=pii_columns_accessed,
            )
        except Exception:  # noqa: BLE001 — history fail-soft, KHÔNG fail query
            logger.warning(
                "query_history_record_failed",
                user_id=str(user_id),
                duration_ms=duration_ms,
                exc_info=True,
            )
            history_row = None
            # Session có thể hỏng (closed conn) → rollback để audit/access
            # blocks bên dưới không vỡ theo PendingRollbackError.
            try:
                await self.history_repo.session.rollback()
            except Exception:  # noqa: BLE001
                pass

        # Module 11 P0-5 audit 2026-05-19: emit QUERY_EXECUTE audit event từ
        # service layer với `resource_id=query_history.id` để auditor join được
        # audit_log ↔ query_history. Middleware QUERY_EXECUTE rule giờ là
        # no-op (vẫn để lại cho failure path đi qua middleware fallback).
        try:
            from app.modules.audit.schemas import CreateAuditLog
            from app.modules.audit.service import AuditService

            qid = str(history_row.id) if history_row else None
            metadata = {
                "row_count": len(masked_rows),
                "duration_ms": duration_ms,
                "tables_accessed": tables_accessed,
                "auto_limit_applied": auto_limit_applied,
                "row_cap_applied": row_cap_applied,
                "unsafe_no_limit": unsafe_no_limit,
                "pii_masked": pii_masked,
                "simulated_role": simulated_role,
            }
            await AuditService(self.history_repo.session).log(
                CreateAuditLog(
                    event_type="QUERY_EXECUTE",
                    status="success",
                    user_id=user_id,
                    user_roles=roles,
                    resource_type="query_history",
                    resource_id=qid,
                    metadata=metadata,
                )
            )
            # Module 11 P0-3: emit elevated event khi admin override row cap
            if unsafe_no_limit and is_admin:
                await AuditService(self.history_repo.session).log(
                    CreateAuditLog(
                        event_type="QUERY_EXECUTE_UNSAFE_NO_LIMIT",
                        status="success",
                        user_id=user_id,
                        user_roles=roles,
                        resource_type="query_history",
                        resource_id=qid,
                        message="Admin bỏ row cap (QUERY_MAX_ROWS_RETURNED)",
                        metadata={
                            "row_count": len(masked_rows),
                            "tables_accessed": tables_accessed,
                        },
                    )
                )
        except Exception:  # noqa: BLE001 — audit emit fail-soft
            logger.warning(
                "query_execute_audit_emit_failed",
                user_id=str(user_id),
                query_id=str(history_row.id) if history_row else None,
            )

        # T2.8 (2026-05-16) — Access History table-level. Best-effort, fail-soft
        # so logging never breaks the request. PG row is the durable record;
        # T1.2/T2.8 also push to ES via the Arq queue for the admin UI.
        try:
            from app.services.access_logger import record_access
            await record_access(
                self.history_repo.session,
                query_id=history_row.id if history_row else None,
                user_id=user_id,
                sql=final_sql,
            )
        except Exception as exc:  # pragma: no cover — logging path
            logger.warning("access_log_failed", error=str(exc))

        # T1.2 + T2.8 — Enqueue ES indexing. Fail-soft: if the Arq pool isn't
        # initialized (queue down, image not rebuilt) we just skip and the
        # request still returns. PG remains the source of truth.
        try:
            from app.queue.pool import get_pool
            from app.services.access_logger import detect_operation
            pool = get_pool()
            ts_iso = history_row.created_at.isoformat() if history_row and history_row.created_at else None
            qid = str(history_row.id) if history_row else None
            await pool.enqueue_job(
                "index_query_log",
                {
                    "query_id": qid,
                    "user_id": str(user_id),
                    "role": roles[0] if roles else None,
                    "status": "success",
                    "started_at": ts_iso,
                    "ended_at": ts_iso,
                    "duration_ms": duration_ms,
                    "rows_returned": len(masked_rows),
                    "sql_text": payload.sql,
                    "ts": ts_iso,
                },
            )
            await pool.enqueue_job(
                "index_access_log",
                {
                    "query_id": qid,
                    "user_id": str(user_id),
                    "role": roles[0] if roles else None,
                    "tables_accessed": tables_accessed,
                    "operation": detect_operation(final_sql),
                    "ts": ts_iso,
                },
            )
        except Exception as exc:  # noqa: BLE001 — queue is best-effort
            # Module 11 P1-8 audit 2026-05-19: ES indexing failure giờ log
            # warning với query_id để admin search UI bị stale data có thể
            # trace. PG vẫn là source of truth — request flow không đổi.
            logger.warning(
                "query_history_es_index_failed",
                query_id=str(history_row.id) if history_row else None,
                error=str(exc),
            )

        columns_meta = [
            QueryColumn(
                name=name,
                type=typ,
                is_pii=pii_mask_service.is_pii_column(name),
            )
            for name, typ in zip(columns, types)
        ]

        return QueryExecuteResponse(
            columns=columns_meta,
            rows=masked_rows,
            row_count=len(masked_rows),
            duration_ms=duration_ms,
            auto_limit_applied=auto_limit_applied,
            pii_masked=pii_masked,
            tables_accessed=tables_accessed,
            pii_columns_accessed=pii_columns_accessed,
            simulated_role=simulated_role,
            masking_policies_applied=applied_policies,
        )

    async def _record_history(
        self,
        *,
        user_id: UUID,
        sql_text: str,
        database_name: str,
        status: str,
        error_message: str | None,
        row_count: int | None,
        duration_ms: int | None,
        tables_accessed: list[str],
        pii_columns_accessed: list[str],
    ) -> QueryHistory:
        item = QueryHistory(
            user_id=user_id,
            sql_text=sql_text,
            database_name=database_name,
            status=status,
            error_message=error_message,
            row_count=row_count,
            duration_ms=duration_ms,
            tables_accessed=tables_accessed or None,
            pii_columns_accessed=pii_columns_accessed or None,
        )
        created = await self.history_repo.create(item)
        # Module 11 P0-4 audit 2026-05-19 / D-Module11-A: trim theo
        # `QUERY_HISTORY_KEEP_PER_USER` (default 5000, was hard-coded 100).
        # v1.1 sẽ partition + Dagster archive (xem D-Module11-A).
        await self.history_repo.trim_user_history(
            user_id, settings.QUERY_HISTORY_KEEP_PER_USER
        )
        return created if created is not None else item

    # ─── Export plain SQL (returns rows; serialization ở layer API) ──────
    async def execute_for_export(
        self,
        sql: str,
        *,
        user_id: UUID,
        roles: list[str],
        unsafe_no_limit: bool = False,
    ) -> tuple[list[str], list[list], int]:
        """Trả (columns_with_pii_aware_names, masked_rows, duration_ms).

        RBAC:
          - business                    → 403
          - non-admin                   → cap QUERY_MAX_ROWS_RETURNED rows (50k default)
          - admin + unsafe_no_limit=True → uncapped (emit QUERY_EXECUTE_UNSAFE_NO_LIMIT)
        Module 11 P0-3 audit 2026-05-19: was DA-only cap; nay áp dụng cho mọi
        role để chặn admin/DE export 1M rows làm browser OOM + audit bloat.
        """
        if "business" in roles and not any(r in roles for r in ("admin", "de", "da")):
            raise ForbiddenException("Vai trò Business không được phép export")

        is_admin = "admin" in roles
        if unsafe_no_limit and not is_admin:
            raise ForbiddenException(
                "Chỉ admin được phép bỏ giới hạn số dòng export"
            )

        # Same reference spelling as the execute path.
        from app.services.lake_identifier_case import resolve_identifier_case
        from app.services.lake_sql_refs import expand_short_iceberg_refs
        sql = await resolve_identifier_case(sql)
        sql = expand_short_iceberg_refs(sql)  # [2026-06-11] raw.x → iceberg_catalog.raw.x

        sql_validator.validate_for_role(sql, roles)

        max_rows = settings.QUERY_MAX_ROWS_RETURNED
        if unsafe_no_limit:
            final_sql = sql
        else:
            # Inject LIMIT để cap row count. User đặt LIMIT > max vẫn bị cắt
            # cứng ở dưới sau fetch.
            final_sql, _ = sql_validator.inject_auto_limit(sql, max_rows)
            # [M11 P0-B deep re-audit 2026-05-19] Same outer-LIMIT defence
            # on export — inner LIMIT bypass is identical here.
            final_sql = sql_validator.enforce_outer_limit(final_sql, max_rows)

        try:
            columns, _types, rows, duration_ms = await execute_select(
                final_sql, roles=roles
            )
        except Exception as e:  # noqa: BLE001
            # Module 11 P0-2: sanitize driver/SQL exception trên export path.
            from app.core.error_messages import humanize_build_error
            error_id = _uuid.uuid4().hex[:8]
            logger.exception(
                "query_export_failed",
                user_id=str(user_id),
                error_id=error_id,
            )
            safe_msg = humanize_build_error(str(e), action="Export truy vấn")
            raise QueryExecutionException(
                f"{safe_msg} (mã lỗi: {error_id})"
            ) from e

        # Cap rows cứng (đề phòng user đặt LIMIT > max hoặc dialect bỏ qua LIMIT)
        if not unsafe_no_limit and len(rows) > max_rows:
            rows = rows[:max_rows]

        # Module 11 P0-3: audit elevated action khi admin bỏ cap
        if unsafe_no_limit and is_admin:
            try:
                from app.modules.audit.schemas import CreateAuditLog
                from app.modules.audit.service import AuditService

                await AuditService(self.history_repo.session).log(
                    CreateAuditLog(
                        event_type="QUERY_EXECUTE_UNSAFE_NO_LIMIT",
                        status="success",
                        user_id=user_id,
                        user_roles=roles,
                        message="Admin bỏ row cap khi export",
                        metadata={"row_count": len(rows)},
                    )
                )
            except Exception:  # noqa: BLE001
                logger.warning(
                    "query_export_audit_emit_failed", user_id=str(user_id)
                )

        # PII mask
        masked_rows, _pii_cols = pii_mask_service.mask_rows(columns, rows, roles)
        return columns, masked_rows, duration_ms

    # ─── History ─────────────────────────────────────────────────────────
    async def list_history(
        self,
        user_id: UUID,
        skip: int,
        limit: int,
        *,
        status: str | None = None,
        sql_contains: str | None = None,
    ):
        return await self.history_repo.list_by_user(
            user_id, skip=skip, limit=limit, status=status, sql_contains=sql_contains,
        )

    # ─── Saved queries ───────────────────────────────────────────────────
    async def list_saved(self, user_id: UUID, skip: int, limit: int):
        return await self.saved_repo.list_accessible(user_id, skip=skip, limit=limit)

    async def get_saved(self, sq_id: UUID, user_id: UUID) -> SavedQuery:
        sq = await self.saved_repo.get_by_id(sq_id)
        if not sq:
            raise NotFoundException(f"Saved query {sq_id} không tồn tại")
        if sq.user_id != user_id and sq.visibility != "shared":
            raise ForbiddenException("Không có quyền xem query này")
        return sq

    async def create_saved(
        self, payload: SavedQueryCreate, user_id: UUID
    ) -> SavedQuery:
        existing = await self.saved_repo.get_by_user_and_name(user_id, payload.name)
        if existing:
            raise ConflictException(
                f"Bạn đã có saved query tên '{payload.name}'. Hãy đổi tên hoặc Update."
            )
        item = SavedQuery(
            user_id=user_id,
            name=payload.name,
            description=payload.description,
            sql_text=payload.sql_text,
            folder=payload.folder,
            visibility=payload.visibility,
            version=1,
            previous_versions=[],
        )
        return await self.saved_repo.create(item)

    async def update_saved(
        self, sq_id: UUID, payload: SavedQueryUpdate, user_id: UUID
    ) -> SavedQuery:
        sq = await self.saved_repo.get_by_id(sq_id)
        if not sq:
            raise NotFoundException(f"Saved query {sq_id} không tồn tại")
        if sq.user_id != user_id:
            raise ForbiddenException("Chỉ chủ sở hữu mới được sửa")

        # Nếu sql_text đổi → bump version + lưu bản cũ.
        if payload.sql_text is not None and payload.sql_text != sq.sql_text:
            prev = list(sq.previous_versions or [])
            prev.append(
                {
                    "version": sq.version,
                    "sql_text": sq.sql_text,
                    "saved_at": sq.updated_at.isoformat() if sq.updated_at else None,
                }
            )
            sq.previous_versions = prev[-_SAVED_VERSIONS_KEEP:]
            sq.version = sq.version + 1
            sq.sql_text = payload.sql_text

        if payload.name is not None and payload.name != sq.name:
            dup = await self.saved_repo.get_by_user_and_name(user_id, payload.name)
            if dup and dup.id != sq.id:
                raise ConflictException(
                    f"Bạn đã có saved query tên '{payload.name}'"
                )
            sq.name = payload.name

        if payload.description is not None:
            sq.description = payload.description
        if payload.folder is not None:
            sq.folder = payload.folder
        if payload.visibility is not None:
            sq.visibility = payload.visibility

        return await self.saved_repo.update(sq)

    async def delete_saved(self, sq_id: UUID, user_id: UUID) -> None:
        sq = await self.saved_repo.get_by_id(sq_id)
        if not sq:
            raise NotFoundException(f"Saved query {sq_id} không tồn tại")
        if sq.user_id != user_id:
            raise ForbiddenException("Chỉ chủ sở hữu mới được xóa")
        await self.saved_repo.delete(sq)
