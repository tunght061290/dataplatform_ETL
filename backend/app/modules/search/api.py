"""Global search API — /search/global?q=..."""
from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.permissions import get_current_user
from app.models.user import User
from app.modules.search.schemas import GlobalSearchResponse
from app.modules.search.service import GlobalSearchService

router = APIRouter(prefix="/search", tags=["search"])


@router.get("/global", response_model=GlobalSearchResponse)
async def global_search(
    q: str = Query("", min_length=0, max_length=200),
    limit: int = Query(5, ge=1, le=20),
    db: AsyncSession = Depends(get_db),
    _: User = Depends(get_current_user),
) -> GlobalSearchResponse:
    # Audit BE-1: short/empty queries return empty (no DoS via full-index dump).
    # `q` already capped to max_length=200 above; here we enforce a 2-char floor
    # so palette typing doesn't fire ES queries on the very first keystroke.
    if not q or len(q.strip()) < 2:
        return GlobalSearchResponse(
            assets=[], pipelines=[], connections=[], transforms=[],
            saved_queries=[], columns=[], users=[],
        )
    svc = GlobalSearchService(db=db)
    return await svc.search(q=q, limit_per_category=limit)
