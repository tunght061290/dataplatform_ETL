"""T2.8 — Admin endpoint for table-level Access History.

Routes:
- GET /admin/access-history  — list with filter (table_fqn, user_id, time range, operation)

Storage = Elasticsearch (`access-history` alias) populated by the Arq worker
`index_access_log` task. PG `access_history` is the durable backup and the
fallback when ES is down.
"""
from __future__ import annotations

import uuid
from datetime import datetime
from typing import Optional

import structlog
from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel
from sqlalchemy import select, func
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.permissions import require_roles
from app.integrations.es_client import get_es_client
from app.models.compliance import AccessHistory
from app.models.user import User

logger = structlog.get_logger(__name__)

router = APIRouter(prefix="/admin/access-history", tags=["admin", "audit"])


class AccessHistoryItem(BaseModel):
    id: Optional[uuid.UUID] = None
    query_id: Optional[uuid.UUID] = None
    user_id: Optional[uuid.UUID] = None
    tables_accessed: list[str] = []
    operation: Optional[str] = None
    created_at: Optional[datetime] = None

    class Config:
        from_attributes = True


class AccessHistoryListResponse(BaseModel):
    items: list[AccessHistoryItem]
    total: int
    page: int
    page_size: int
    source: str  # "elasticsearch" | "postgres"


def _build_es_query(
    *,
    table_fqn: Optional[str],
    user_id: Optional[uuid.UUID],
    operation: Optional[str],
    after: Optional[datetime],
    before: Optional[datetime],
) -> dict:
    must: list[dict] = []
    if table_fqn:
        must.append({"term": {"tables_accessed": table_fqn}})
    if user_id:
        must.append({"term": {"user_id": str(user_id)}})
    if operation:
        must.append({"term": {"operation": operation}})
    ts_range: dict = {}
    if after:
        ts_range["gte"] = after.isoformat()
    if before:
        ts_range["lte"] = before.isoformat()
    if ts_range:
        must.append({"range": {"ts": ts_range}})
    if not must:
        return {"match_all": {}}
    return {"bool": {"must": must}}


async def _read_from_es(
    es,
    *,
    page: int,
    page_size: int,
    query: dict,
) -> Optional[AccessHistoryListResponse]:
    try:
        exists = await es.indices.exists_alias(name="access-history")
        if not exists:
            return None
        res = await es.search(
            index="access-history",
            query=query,
            sort=[{"ts": {"order": "desc"}}],
            from_=(page - 1) * page_size,
            size=page_size,
            track_total_hits=True,
        )
    except Exception as exc:
        logger.warning("es_access_history_search_failed", error=str(exc))
        return None
    hits = res.get("hits", {})
    total = int(hits.get("total", {}).get("value", 0))
    items = []
    for h in hits.get("hits", []):
        src = h.get("_source", {})
        items.append(
            AccessHistoryItem(
                id=None,
                query_id=src.get("query_id"),
                user_id=src.get("user_id"),
                tables_accessed=src.get("tables_accessed") or [],
                operation=src.get("operation"),
                created_at=src.get("ts"),
            )
        )
    return AccessHistoryListResponse(
        items=items, total=total, page=page, page_size=page_size, source="elasticsearch"
    )


@router.get("", response_model=AccessHistoryListResponse)
async def list_access_history(
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=500),
    table_fqn: Optional[str] = None,
    user_id: Optional[uuid.UUID] = None,
    operation: Optional[str] = None,
    after: Optional[datetime] = None,
    before: Optional[datetime] = None,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin")),
) -> AccessHistoryListResponse:
    """List access events with composable filters. Newest first.

    Tries Elasticsearch first; falls back to PG when ES is unreachable or
    the alias hasn't been created yet.
    """
    es = await get_es_client()
    if es is not None:
        es_query = _build_es_query(
            table_fqn=table_fqn, user_id=user_id, operation=operation,
            after=after, before=before,
        )
        es_resp = await _read_from_es(es, page=page, page_size=page_size, query=es_query)
        if es_resp is not None:
            return es_resp

    # PG fallback
    stmt = select(AccessHistory).order_by(AccessHistory.created_at.desc())
    count_stmt = select(func.count(AccessHistory.id))

    conds = []
    if table_fqn:
        conds.append(AccessHistory.tables_accessed.any(table_fqn))
    if user_id:
        conds.append(AccessHistory.user_id == user_id)
    if operation:
        conds.append(AccessHistory.operation == operation)
    if after:
        conds.append(AccessHistory.created_at >= after)
    if before:
        conds.append(AccessHistory.created_at <= before)

    for c in conds:
        stmt = stmt.where(c)
        count_stmt = count_stmt.where(c)

    total_result = await db.execute(count_stmt)
    total = int(total_result.scalar() or 0)

    stmt = stmt.offset((page - 1) * page_size).limit(page_size)
    result = await db.execute(stmt)
    rows = list(result.scalars().all())

    return AccessHistoryListResponse(
        items=[AccessHistoryItem.model_validate(r) for r in rows],
        total=total,
        page=page,
        page_size=page_size,
        source="postgres",
    )
