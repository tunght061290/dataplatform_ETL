"""Query endpoints (M4 — SQL Workspace).

RBAC tóm tắt:
  /query/execute   → tất cả role authenticated (DA/Business chỉ SELECT + PII masked)
  /query/export    → admin/de/da (Business 403)
  /query/history   → user xem history của chính mình
  /query/saved     → user CRUD saved query của mình; thấy `shared` của người khác
"""
from datetime import datetime, timezone
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request, Response, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.permissions import get_current_user, require_roles
from app.middleware.rate_limit import limiter
from app.models.user import User
from app.repositories.query_repository import (
    QueryHistoryRepository,
    SavedQueryRepository,
)
from app.schemas.query import (
    QueryExecuteRequest,
    QueryExecuteResponse,
    QueryExportRequest,
    QueryHistoryListResponse,
    SavedQueryCreate,
    SavedQueryListResponse,
    SavedQueryResponse,
    SavedQueryUpdate,
)
from app.services import query_export
from app.services.query_executor import cancel_active_query
from app.services.query_service import QueryService

router = APIRouter(prefix="/query", tags=["query"])


def _svc(db: AsyncSession) -> QueryService:
    return QueryService(
        history_repo=QueryHistoryRepository(db),
        saved_repo=SavedQueryRepository(db),
    )


# ─── Execute ─────────────────────────────────────────────────────────────
# Module 11 P0-1 audit 2026-05-19: rate-limit `/query/execute`. StarRocks
# thread pool dễ exhaust nếu user submit query mỗi giây × heavy load. 15/min
# là single conservative cap chung cho mọi role (per-role differentiation
# defer v1.1 — slowapi role-aware key cần custom key_func, không scale ngon
# với roles list). Admin có thể tăng qua env nếu false-positive.
@router.post("/execute", response_model=QueryExecuteResponse)
@limiter.limit("15/minute")
async def execute_query(
    request: Request,
    body: QueryExecuteRequest,
    unsafe_no_limit: bool = Query(
        False,
        description=(
            "Admin-only: bỏ giới hạn QUERY_MAX_ROWS_RETURNED. "
            "Non-admin → 403. Audit event QUERY_EXECUTE_UNSAFE_NO_LIMIT."
        ),
    ),
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    return await _svc(db).execute(
        body,
        user_id=user.id,
        roles=user.roles,
        user=user,
        unsafe_no_limit=unsafe_no_limit,
    )


# ─── Cancel ─────────────────────────────────────────────────────────────
# [M11-C1 pre-tag round 3] Kill running StarRocks query when user clicks
# Cancel in the SQL Workspace. FE calls this AFTER aborting the HTTP
# request (AbortController). The cancel_key = user.id so each user can
# only cancel their own query.
# [M11-NEW-1 2026-05-20] Rate-limit added — endpoint is fire-and-forget
# and hits a Redis lookup + StarRocks KILL on every call; spamming would
# fill backend logs and burn StarRocks FE cycles.
@router.post("/cancel")
@limiter.limit("30/minute")
async def cancel_query(
    request: Request,
    user: User = Depends(get_current_user),
):
    killed = await cancel_active_query(str(user.id))
    return {"cancelled": killed}


# ─── Export ──────────────────────────────────────────────────────────────
@router.post("/export")
@limiter.limit("15/minute")
async def export_query(
    request: Request,
    body: QueryExportRequest,
    unsafe_no_limit: bool = Query(
        False,
        description="Admin-only: bỏ row cap khi export.",
    ),
    db: AsyncSession = Depends(get_db),
    user: User = Depends(require_roles("admin", "de", "da")),
):
    columns, rows, _duration = await _svc(db).execute_for_export(
        body.sql,
        user_id=user.id,
        roles=user.roles,
        unsafe_no_limit=unsafe_no_limit,
    )
    content, mime, ext = query_export.serialize(columns, rows, body.format)
    ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    # Module 11 P1-10: filename là internal-generated (timestamp + ext), không
    # nhận user input → no traversal vector ở endpoint hiện tại. Helper
    # `_safe_filename` đã sẵn trong `query_export.py` cho call site tương lai
    # khi UI cho phép user đặt tên file (e.g. saved-query export).
    filename = query_export._safe_filename(
        f"query_{ts}.{ext}", fallback=f"query_{ts}.{ext}"
    )
    return Response(
        content=content,
        media_type=mime,
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


# ─── History ─────────────────────────────────────────────────────────────
@router.get("/history", response_model=QueryHistoryListResponse)
async def list_history(
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=200),
    status: str | None = Query(None, max_length=32),
    q: str | None = Query(None, max_length=500, description="SQL contains (case-insensitive)"),
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    items, total = await _svc(db).list_history(
        user.id,
        skip=(page - 1) * page_size,
        limit=page_size,
        status=status or None,
        sql_contains=(q or '').strip() or None,
    )
    pages = (total + page_size - 1) // page_size if total else 0
    return QueryHistoryListResponse(items=items, total=total, page=page, pages=pages)


# ─── Saved queries ───────────────────────────────────────────────────────
@router.get("/saved", response_model=SavedQueryListResponse)
async def list_saved(
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=200),
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    items, total = await _svc(db).list_saved(
        user.id, skip=(page - 1) * page_size, limit=page_size
    )
    pages = (total + page_size - 1) // page_size if total else 0
    return SavedQueryListResponse(items=items, total=total, page=page, pages=pages)


@router.post(
    "/saved", response_model=SavedQueryResponse, status_code=status.HTTP_201_CREATED
)
async def create_saved(
    body: SavedQueryCreate,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    return await _svc(db).create_saved(body, user.id)


@router.get("/saved/{sq_id}", response_model=SavedQueryResponse)
async def get_saved(
    sq_id: UUID,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    return await _svc(db).get_saved(sq_id, user.id)


@router.put("/saved/{sq_id}", response_model=SavedQueryResponse)
async def update_saved(
    sq_id: UUID,
    body: SavedQueryUpdate,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    return await _svc(db).update_saved(sq_id, body, user.id)


@router.delete("/saved/{sq_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_saved(
    sq_id: UUID,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    await _svc(db).delete_saved(sq_id, user.id)
    return None
