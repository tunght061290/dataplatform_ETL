"""Catalog endpoints — Phase 3.6 (D-032, D-033, D-035).

Tất cả endpoint ở đây CHỈ đọc cache hoặc trigger Dagster job. KHÔNG bao giờ
hit source DB realtime (D-035 worker isolation).

RBAC: admin + de (giống connections — DE quản lý nguồn).
"""
from typing import Literal
from uuid import UUID

from fastapi import APIRouter, Body, Depends, Query, Request, status
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.middleware.rate_limit import limiter
from app.core.permissions import require_roles
from app.models.user import User
from app.repositories.catalog_repository import (
    CatalogCrawlRunRepository,
    SourceTableCacheRepository,
)
from app.repositories.connection_repository import ConnectionRepository
from app.schemas.catalog import (
    CatalogCrawlRunListResponse,
    CatalogCrawlRunResponse,
    CatalogFreshnessResponse,
    CatalogPatternPreview,
    CatalogRefreshResponse,
    CatalogSchemasResponse,
    SourceTableCacheListResponse,
    SourceTableCacheResponse,
)
from app.schemas.connection import CrawlFilter
from app.services.catalog_service import (
    DEFAULT_CACHE_TTL_SECONDS,
    CatalogService,
    preview_pattern,
)

router = APIRouter(prefix="/connections", tags=["catalog"])


def _service(db: AsyncSession) -> CatalogService:
    return CatalogService(
        conn_repo=ConnectionRepository(db),
        cache_repo=SourceTableCacheRepository(db),
        run_repo=CatalogCrawlRunRepository(db),
    )


async def _verify_connection(
    connection_id: UUID, db: AsyncSession = Depends(get_db)
) -> None:
    """[BUGFIX 2026-06-02] Browse endpoints trước đây trả 200/empty cho
    connection KHÔNG tồn tại → FE không phân biệt 'chưa cache' vs 'connection
    sai/đã xoá'. Dependency này 404 rõ ràng."""
    if await ConnectionRepository(db).get_by_id(connection_id) is None:
        from app.core.exceptions import NotFoundException

        raise NotFoundException(f"Connection {connection_id} không tồn tại")


# ─── Refresh (trigger Dagster, không await — D-035) ─────────────────────────
@router.post(
    "/{connection_id}/catalog/refresh",
    response_model=CatalogRefreshResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
@limiter.limit("10/minute")
async def refresh_catalog(
    request: Request,
    connection_id: UUID,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    """Trigger Dagster `catalog_sync_job`. Trả ngay, KHÔNG chờ crawl xong.

    [SAFETY #3 2026-06-02] Rate-limit 10/phút — phòng thủ lớp HTTP, kết hợp
    cooldown 60s + dedup-running ở service (chống spam crawl đụng nguồn)."""
    run = await _service(db).trigger_refresh(connection_id, trigger_source="manual")
    await db.commit()
    # Trả status THỰC TẾ — nếu Dagster launch lỗi, trigger_refresh đã mark
    # run.status='failed' và set error_message. FE check status để chọn toast.
    return CatalogRefreshResponse(
        run_id=run.id,
        status=run.status if run.status in ("pending", "failed") else "pending",
        dagster_run_id=run.dagster_run_id,
        error_message=run.error_message,
    )


@router.get(
    "/{connection_id}/catalog/runs",
    response_model=CatalogCrawlRunListResponse,
)
async def list_crawl_runs(
    connection_id: UUID,
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=50),
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    items, total = await CatalogCrawlRunRepository(db).list_for_connection(
        connection_id,
        skip=(page - 1) * page_size,
        limit=page_size,
    )
    pages = (total + page_size - 1) // page_size if total else 0
    return CatalogCrawlRunListResponse(
        items=[CatalogCrawlRunResponse.model_validate(i) for i in items],
        total=total,
        page=page,
        pages=pages,
    )


@router.get(
    "/{connection_id}/catalog/runs/{run_id}",
    response_model=CatalogCrawlRunResponse,
)
async def get_crawl_run(
    connection_id: UUID,
    run_id: UUID,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    run = await CatalogCrawlRunRepository(db).get_by_id(run_id)
    if not run or run.connection_id != connection_id:
        from app.core.exceptions import NotFoundException

        raise NotFoundException(f"Crawl run {run_id} không tồn tại")
    return CatalogCrawlRunResponse.model_validate(run)


# ─── Browse cache (server-side filter, KHÔNG hit nguồn — D-032) ─────────────
@router.get(
    "/{connection_id}/catalog/schemas",
    response_model=CatalogSchemasResponse,
)
async def list_schemas(
    connection_id: UUID,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
    __: None = Depends(_verify_connection),
):
    repo = SourceTableCacheRepository(db)
    schemas = await repo.list_schemas(connection_id)
    total = await repo.count_for_connection(connection_id)
    return CatalogSchemasResponse(
        connection_id=connection_id, schemas=schemas, cache_total=total
    )


@router.get(
    "/{connection_id}/catalog/tables",
    response_model=SourceTableCacheListResponse,
)
async def list_tables(
    connection_id: UUID,
    schema: str | None = Query(None, max_length=255),
    search: str | None = Query(None, max_length=100),
    # CDC pickers ask for TABLE only — LogMiner cannot capture a view.
    object_type: Literal["TABLE", "VIEW"] | None = Query(None),
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=200),
    # [2026-05-28 Layer 1] Lazy refresh: nếu cache stale (> ttl_seconds) và
    # không có crawl đang chạy → trigger background refresh trước khi trả
    # cache hiện tại. FE poll /freshness để biết khi crawl xong.
    auto_refresh: bool = Query(False),
    ttl_seconds: int = Query(
        DEFAULT_CACHE_TTL_SECONDS, ge=30, le=604800
    ),
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
    __: None = Depends(_verify_connection),
):
    if auto_refresh:
        try:
            await _service(db).trigger_refresh_if_stale(
                connection_id,
                ttl_seconds=ttl_seconds,
                trigger_source="auto_lazy",
            )
            await db.commit()
        except Exception:  # noqa: BLE001  — never block list on refresh fail
            await db.rollback()

    items, total = await SourceTableCacheRepository(db).list_paginated(
        connection_id,
        schema=schema,
        search=search,
        object_type=object_type,
        skip=(page - 1) * page_size,
        limit=page_size,
    )
    pages = (total + page_size - 1) // page_size if total else 0
    return SourceTableCacheListResponse(
        items=[SourceTableCacheResponse.model_validate(i) for i in items],
        total=total,
        page=page,
        pages=pages,
    )


# ─── Freshness probe (Layer 1) ──────────────────────────────────────────────
@router.get(
    "/{connection_id}/catalog/freshness",
    response_model=CatalogFreshnessResponse,
)
async def get_freshness(
    connection_id: UUID,
    ttl_seconds: int = Query(DEFAULT_CACHE_TTL_SECONDS, ge=30, le=604800),
    trigger_if_stale: bool = Query(False),
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
    __: None = Depends(_verify_connection),
):
    """[2026-05-28 lazy refresh] Trả độ tươi cache cho FE.

    Nếu `trigger_if_stale=true` + cache stale + chưa có crawl chạy → tự
    fire 1 crawl run (`trigger_source=auto_lazy`). FE bật cờ này khi mở
    wizard Step 2. Khi user bấm Refresh thủ công thì gọi
    `POST /catalog/refresh` riêng.
    """
    svc = _service(db)
    fresh = await svc.get_freshness(connection_id, ttl_seconds=ttl_seconds)
    auto_triggered = False
    if trigger_if_stale and fresh.is_stale and not fresh.is_refreshing:
        try:
            run = await svc.trigger_refresh(
                connection_id, trigger_source="auto_lazy"
            )
            await db.commit()
            auto_triggered = True
            fresh.is_refreshing = True
            fresh.refreshing_run_id = run.id
        except Exception:  # noqa: BLE001
            await db.rollback()
    return CatalogFreshnessResponse(
        connection_id=fresh.connection_id,
        last_crawled_at=fresh.last_crawled_at,
        age_seconds=fresh.age_seconds,
        is_stale=fresh.is_stale,
        is_refreshing=fresh.is_refreshing,
        total_tables=fresh.total_tables,
        refreshing_run_id=fresh.refreshing_run_id,
        ttl_seconds=ttl_seconds,
        auto_refresh_triggered=auto_triggered,
    )


# ─── Pattern preview (lazy expand — D-033) ──────────────────────────────────
class PatternPreviewBody(BaseModel):
    schema_name: str = Field(..., max_length=255)
    pattern: str = Field(..., min_length=1, max_length=255)
    exclude: list[str] = Field(default_factory=list, max_length=20)


@router.post(
    "/{connection_id}/catalog/preview-pattern",
    response_model=CatalogPatternPreview,
)
async def preview_pattern_endpoint(
    connection_id: UUID,
    body: PatternPreviewBody,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
    __: None = Depends(_verify_connection),
):
    result = await preview_pattern(
        SourceTableCacheRepository(db),
        connection_id=connection_id,
        schema=body.schema_name,
        pattern=body.pattern,
        exclude=body.exclude,
    )
    return CatalogPatternPreview(**result)


# ─── Crawl filter (D-037) ───────────────────────────────────────────────────
@router.put(
    "/{connection_id}/crawl-filter",
    response_model=CrawlFilter,
)
async def update_crawl_filter(
    connection_id: UUID,
    body: CrawlFilter = Body(...),
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    repo = ConnectionRepository(db)
    conn = await repo.get_by_id(connection_id)
    if not conn:
        from app.core.exceptions import NotFoundException

        raise NotFoundException(f"Connection {connection_id} không tồn tại")
    conn.crawl_filter = body.model_dump()
    await repo.update(conn)
    await db.commit()
    return body
