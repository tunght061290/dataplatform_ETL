"""T1.2 — Account-wide Query History (admin endpoint).

Storage is Elasticsearch (`query-history` alias) — populated by the Arq
worker `index_query_log` task. PG `query_history` is kept as durable backup
and as the dev fallback when ES is down (cluster outage / disabled in env).

Filter parity with PG path: status / user_id / time range / sql contains /
min duration. Pagination cap 500/page per roadmap T1.2 DoD.
"""
from __future__ import annotations

from datetime import datetime
from typing import Optional
from uuid import UUID

import structlog
from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel
from sqlalchemy import select, func
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.permissions import require_roles
from app.integrations.es_client import get_es_client
from app.models.query import QueryHistory
from app.models.user import User

logger = structlog.get_logger(__name__)

router = APIRouter(prefix="/queries/admin", tags=["queries", "admin"])


class QueryHistoryItem(BaseModel):
    id: Optional[UUID] = None
    user_id: Optional[UUID] = None
    sql_text: str
    status: str
    error_message: Optional[str] = None
    row_count: Optional[int] = None
    duration_ms: Optional[int] = None
    tables_accessed: Optional[list[str]] = None
    created_at: Optional[datetime] = None

    class Config:
        from_attributes = True


class QueryHistoryListResponse(BaseModel):
    items: list[QueryHistoryItem]
    total: int
    page: int
    page_size: int
    source: str  # "elasticsearch" | "postgres"


def _build_es_query(
    *,
    status: Optional[str],
    user_id: Optional[UUID],
    sql_contains: Optional[str],
    min_duration_ms: Optional[int],
    after: Optional[datetime],
    before: Optional[datetime],
) -> dict:
    must: list[dict] = []
    if status:
        must.append({"term": {"status": status}})
    if user_id:
        must.append({"term": {"user_id": str(user_id)}})
    if sql_contains:
        must.append({"match": {"sql_text": sql_contains}})
    if min_duration_ms is not None:
        must.append({"range": {"duration_ms": {"gte": min_duration_ms}}})
    ts_range: dict = {}
    if after:
        ts_range["gte"] = after.isoformat()
    if before:
        ts_range["lte"] = before.isoformat()
    if ts_range:
        must.append({"range": {"started_at": ts_range}})
    if not must:
        return {"match_all": {}}
    return {"bool": {"must": must}}


async def _read_from_es(
    es,
    *,
    page: int,
    page_size: int,
    query: dict,
) -> Optional[QueryHistoryListResponse]:
    """Returns response when ES has the index; None when index is missing
    (worker hasn't created the rollover alias yet) so caller can fall back."""
    try:
        exists = await es.indices.exists_alias(name="query-history")
        if not exists:
            return None
        res = await es.search(
            index="query-history",
            query=query,
            sort=[{"started_at": {"order": "desc"}}],
            from_=(page - 1) * page_size,
            size=page_size,
            track_total_hits=True,
        )
    except Exception as exc:
        logger.warning("es_query_history_search_failed", error=str(exc))
        return None
    hits = res.get("hits", {})
    total = int(hits.get("total", {}).get("value", 0))
    items = []
    for h in hits.get("hits", []):
        src = h.get("_source", {})
        items.append(
            QueryHistoryItem(
                id=src.get("query_id"),
                user_id=src.get("user_id"),
                sql_text=src.get("sql_text", ""),
                status=src.get("status", "unknown"),
                error_message=src.get("error_message"),
                row_count=src.get("rows_returned"),
                duration_ms=src.get("duration_ms"),
                tables_accessed=None,  # not stored in query-history mapping (lives in access-history)
                created_at=src.get("started_at"),
            )
        )
    return QueryHistoryListResponse(
        items=items, total=total, page=page, page_size=page_size, source="elasticsearch"
    )


@router.get("/history", response_model=QueryHistoryListResponse)
async def list_global_history(
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=500),
    status: Optional[str] = None,
    user_id: Optional[UUID] = None,
    sql_contains: Optional[str] = Query(None, max_length=200),
    min_duration_ms: Optional[int] = Query(None, ge=0),
    after: Optional[datetime] = None,
    before: Optional[datetime] = None,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
) -> QueryHistoryListResponse:
    """List all queries (account-wide). Filters compose with AND.

    Tries Elasticsearch first; falls back to PG `query_history` if ES is
    unreachable or the rollover alias hasn't been provisioned yet.
    """
    es = await get_es_client()
    if es is not None:
        es_query = _build_es_query(
            status=status, user_id=user_id, sql_contains=sql_contains,
            min_duration_ms=min_duration_ms, after=after, before=before,
        )
        es_resp = await _read_from_es(es, page=page, page_size=page_size, query=es_query)
        if es_resp is not None:
            return es_resp

    # PG fallback
    stmt = select(QueryHistory).order_by(QueryHistory.created_at.desc())
    count_stmt = select(func.count(QueryHistory.id))

    conds = []
    if status:
        conds.append(QueryHistory.status == status)
    if user_id:
        conds.append(QueryHistory.user_id == user_id)
    if sql_contains:
        conds.append(QueryHistory.sql_text.ilike(f"%{sql_contains}%"))
    if min_duration_ms is not None:
        conds.append(QueryHistory.duration_ms >= min_duration_ms)
    if after:
        conds.append(QueryHistory.created_at >= after)
    if before:
        conds.append(QueryHistory.created_at <= before)

    for c in conds:
        stmt = stmt.where(c)
        count_stmt = count_stmt.where(c)

    total_result = await db.execute(count_stmt)
    total = int(total_result.scalar() or 0)

    stmt = stmt.offset((page - 1) * page_size).limit(page_size)
    result = await db.execute(stmt)
    rows = list(result.scalars().all())

    return QueryHistoryListResponse(
        items=[QueryHistoryItem.model_validate(r) for r in rows],
        total=total,
        page=page,
        page_size=page_size,
        source="postgres",
    )
