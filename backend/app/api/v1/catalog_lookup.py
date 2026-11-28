"""Single-object catalog lookup — `POST /connections/{id}/catalog/lookup`.

Reads one Oracle table or view by name and caches it, for objects created
after the nightly crawl. A bounded probe (seconds, one object), not a crawl —
see D-127 and `app/services/catalog_object_lookup.py`.
"""
from uuid import UUID

from fastapi import APIRouter, Depends, Request
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.exceptions import NotFoundException
from app.core.permissions import require_roles
from app.middleware.rate_limit import limiter
from app.models.user import User
from app.repositories.connection_repository import ConnectionRepository
from app.schemas.catalog import (
    CatalogLookupRequest,
    CatalogLookupResponse,
    SourceTableCacheResponse,
)
from app.services.catalog_object_lookup import lookup_source_object

router = APIRouter(prefix="/connections", tags=["catalog"])


@router.post(
    "/{connection_id}/catalog/lookup",
    response_model=CatalogLookupResponse,
)
@limiter.limit("20/minute")
async def lookup_catalog_object(
    request: Request,
    connection_id: UUID,
    body: CatalogLookupRequest,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    conn = await ConnectionRepository(db).get_by_id(connection_id)
    if not conn:
        raise NotFoundException(f"Connection {connection_id} không tồn tại")
    outcome = await lookup_source_object(db, conn, body.schema_name, body.object_name)
    await db.commit()
    return CatalogLookupResponse(
        item=SourceTableCacheResponse.model_validate(outcome.row),
        outside_crawl_scope=outcome.outside_crawl_scope,
    )
