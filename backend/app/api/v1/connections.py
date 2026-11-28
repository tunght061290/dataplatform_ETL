"""Connection endpoints: /connections (M1).

RBAC theo docs/03_RBAC_VA_API_CONTRACT.md:
- Admin + DE: full CRUD + test.
- DA + Business: không có quyền.
"""
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.database import get_db
from app.core.permissions import require_roles
from app.middleware.rate_limit import limiter
from app.models.user import User
from app.repositories.connection_repository import ConnectionRepository
from app.schemas.connection import (
    ConnectionCreate,
    ConnectionListResponse,
    ConnectionResponse,
    ConnectionTestInline,
    ConnectionTestResponse,
    ConnectionUpdate,
    InferSchemaResponse,
    PreviewDataResponse,
)
from app.services.connection_service import ConnectionService

router = APIRouter(prefix="/connections", tags=["connections"])


def _svc(db: AsyncSession) -> ConnectionService:
    return ConnectionService(ConnectionRepository(db))


@router.get("", response_model=ConnectionListResponse)
async def list_connections(
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=200),
    db_type: str | None = Query(None),
    role: str | None = Query(None, pattern="^(source|sink)$"),
    search: str | None = Query(None, max_length=100),
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    items, total = await _svc(db).list(
        skip=(page - 1) * page_size,
        limit=page_size,
        db_type=db_type,
        role=role,
        search=search,
    )
    pages = (total + page_size - 1) // page_size if total else 0
    return ConnectionListResponse(items=items, total=total, page=page, pages=pages)


@router.post("", response_model=ConnectionResponse, status_code=status.HTTP_201_CREATED)
async def create_connection(
    body: ConnectionCreate,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(require_roles("admin", "de")),
):
    return await _svc(db).create(body, user.id)


@router.post("/test", response_model=ConnectionTestResponse)
@limiter.limit(settings.RATE_LIMIT_CONNECTION_TEST)
async def test_connection_inline(
    request: Request,
    body: ConnectionTestInline,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    """Test connection bằng payload trực tiếp (chưa save).

    [P1-8 2026-05-19] Rate-limited via slowapi: endpoint mở TCP socket tới host
    do user nhập → DOS + port-scan vector. `Request` param required cho
    slowapi key_func.
    """
    return await _svc(db).test_inline(body)


@router.get("/{connection_id}", response_model=ConnectionResponse)
async def get_connection(
    connection_id: UUID,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    return await _svc(db).get(connection_id)


@router.put("/{connection_id}", response_model=ConnectionResponse)
async def update_connection(
    connection_id: UUID,
    body: ConnectionUpdate,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    return await _svc(db).update(connection_id, body)


@router.delete("/{connection_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_connection(
    connection_id: UUID,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    await _svc(db).delete(connection_id)
    return None


@router.post("/{connection_id}/test", response_model=ConnectionTestResponse)
@limiter.limit(settings.RATE_LIMIT_CONNECTION_TEST)
async def test_connection_by_id(
    request: Request,
    connection_id: UUID,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    return await _svc(db).test_by_id(connection_id)


@router.post(
    "/{connection_id}/infer-schema",
    response_model=InferSchemaResponse,
    summary="Dò schema từ sample file/API (CSV header / JSON keys) — prefill wizard.",
)
@limiter.limit(settings.RATE_LIMIT_CONNECTION_TEST)
async def infer_schema(
    request: Request,
    connection_id: UUID,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    """Đọc sample nguồn file/rest_api → suy luận danh sách cột + kiểu (SeaTunnel
    type) để FE prefill Step khai báo schema. Chỉ áp dụng file/rest_api."""
    return await _svc(db).infer_schema(connection_id)


@router.post(
    "/{connection_id}/preview",
    response_model=PreviewDataResponse,
    summary="Xem dữ liệu mẫu (file/API) — kiểm trước khi tạo pipeline.",
)
@limiter.limit(settings.RATE_LIMIT_CONNECTION_TEST)
async def preview_data(
    request: Request,
    connection_id: UUID,
    limit: int = Query(20, ge=1, le=100),
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    """Trả tối đa `limit` dòng đầu của nguồn file/rest_api để user xem trước."""
    return await _svc(db).preview_data(connection_id, limit=limit)
