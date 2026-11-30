"""Global search (Ctrl+K palette): pipelines, connections and saved queries.

Every category is searched in PostgreSQL, in parallel and fail-soft: one slow
or failing category returns empty instead of failing the palette. The response
keeps its earlier shape (assets, transforms, columns, users are always empty)
so the API contract does not change.
"""
from __future__ import annotations

import structlog
from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.connection import Connection
from app.models.pipeline import Pipeline
from app.models.query import SavedQuery
from app.modules.search.schemas import (
    ConnectionHit,
    GlobalSearchResponse,
    PipelineHit,
    SavedQueryHit,
)

logger = structlog.get_logger(__name__)


class GlobalSearchService:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def search(self, q: str, limit_per_category: int = 5) -> GlobalSearchResponse:
        if not q or not q.strip():
            return GlobalSearchResponse(
                assets=[], pipelines=[], connections=[], transforms=[],
                saved_queries=[], columns=[], users=[],
            )
        # Sequential on purpose: the three queries share one AsyncSession,
        # which does not allow concurrent operations. Under asyncio.gather the
        # first search of every request lost two categories to "concurrent
        # operations are not permitted", swallowed by the fail-soft handling.
        pipelines = await self._soft(self._search_pipelines(q, limit_per_category))
        connections = await self._soft(self._search_connections(q, limit_per_category))
        saved_queries = await self._soft(self._search_saved_queries(q, limit_per_category))
        return GlobalSearchResponse(
            assets=[],
            pipelines=pipelines if isinstance(pipelines, list) else [],
            connections=connections if isinstance(connections, list) else [],
            transforms=[],
            saved_queries=saved_queries if isinstance(saved_queries, list) else [],
            columns=[],
            users=[],
        )

    async def _soft(self, coro):
        """One failing category returns empty instead of failing the palette."""
        try:
            return await coro
        except Exception as exc:  # noqa: BLE001
            logger.warning("global_search_category_failed", error=str(exc)[:200])
            try:
                await self.db.rollback()
            except Exception:  # noqa: BLE001
                pass
            return exc

    async def _search_pipelines(self, q: str, limit: int) -> list[PipelineHit]:
        from app.repositories.pipeline_repository import (
            matched_table_labels,
            pipeline_search_clause,
        )
        from app.repositories.pipeline_table_repository import PipelineTableRepository

        stmt = (
            select(Pipeline)
            .where(pipeline_search_clause(q))
            .order_by(Pipeline.updated_at.desc())
            .limit(limit)
        )
        result = await self.db.execute(stmt)
        rows = result.scalars().all()
        # A hit on a table rather than the name says which table — that is
        # the question ("which pipeline loads X?").
        needle = q.strip().lower()
        by_table = [p.id for p in rows if needle not in p.name.lower()]
        tables = (
            await PipelineTableRepository(self.db).list_for_pipelines(by_table)
            if by_table
            else {}
        )
        return [
            PipelineHit(
                id=str(p.id),
                name=p.name,
                sink_table=p.sink_table,
                status=p.status,
                matched_tables=matched_table_labels(tables.get(p.id, []), q),
            )
            for p in rows
        ]

    async def _search_connections(self, q: str, limit: int) -> list[ConnectionHit]:
        pattern = f"%{q.strip()}%"
        # Operators look a source up by where it lives as often as by its
        # name: host, database/service name, slug, prefix or type
        # ("<oracle-host>", "govdb", "postgres").
        stmt = (
            select(Connection)
            .where(
                or_(
                    Connection.name.ilike(pattern),
                    Connection.slug.ilike(pattern),
                    Connection.sink_table_prefix.ilike(pattern),
                    Connection.host.ilike(pattern),
                    Connection.database_name.ilike(pattern),
                    Connection.db_type.ilike(pattern),
                )
            )
            .order_by(Connection.updated_at.desc())
            .limit(limit)
        )
        result = await self.db.execute(stmt)
        rows = result.scalars().all()
        return [
            ConnectionHit(id=str(c.id), name=c.name, db_type=c.db_type) for c in rows
        ]

    async def _search_saved_queries(self, q: str, limit: int) -> list[SavedQueryHit]:
        """T1.9 — saved SQL workspace queries by name or description."""
        pattern = f"%{q}%"
        stmt = (
            select(SavedQuery)
            .where(
                (SavedQuery.name.ilike(pattern))
                | (SavedQuery.description.ilike(pattern))
            )
            .order_by(SavedQuery.updated_at.desc())
            .limit(limit)
        )
        result = await self.db.execute(stmt)
        rows = result.scalars().all()
        return [
            SavedQueryHit(id=str(s.id), name=s.name, description=s.description)
            for s in rows
        ]
