"""Query repositories — query_history + saved_queries.

DB-only methods. Business logic ở service.
"""
from __future__ import annotations

from datetime import datetime, timezone
from uuid import UUID

from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.query import QueryHistory, SavedQuery


class QueryHistoryRepository:
    def __init__(self, session: AsyncSession):
        self.session = session

    async def create(self, item: QueryHistory) -> QueryHistory:
        self.session.add(item)
        await self.session.flush()
        await self.session.refresh(item)
        return item

    async def list_by_user(
        self,
        user_id: UUID,
        skip: int = 0,
        limit: int = 20,
        *,
        status: str | None = None,
        sql_contains: str | None = None,
    ) -> tuple[list[QueryHistory], int]:
        # Filters run in SQL so paging counts the filtered set (the UI used
        # to filter one page client-side and reported "no results").
        conds = [QueryHistory.user_id == user_id]
        if status:
            conds.append(QueryHistory.status == status)
        if sql_contains:
            conds.append(QueryHistory.sql_text.ilike(f"%{sql_contains}%"))
        base = select(QueryHistory).where(*conds)
        count = await self.session.execute(
            select(func.count(QueryHistory.id)).where(*conds)
        )
        total = count.scalar_one()
        result = await self.session.execute(
            base.order_by(QueryHistory.created_at.desc()).offset(skip).limit(limit)
        )
        return list(result.scalars().all()), total

    async def trim_user_history(self, user_id: UUID, keep_n: int) -> int:
        """Giữ N record mới nhất, xóa phần còn lại. Trả về số rows đã xóa."""
        subq = (
            select(QueryHistory.id)
            .where(QueryHistory.user_id == user_id)
            .order_by(QueryHistory.created_at.desc())
            .offset(keep_n)
        )
        result = await self.session.execute(
            delete(QueryHistory).where(QueryHistory.id.in_(subq))
        )
        await self.session.flush()
        return result.rowcount or 0


class SavedQueryRepository:
    def __init__(self, session: AsyncSession):
        self.session = session

    async def get_by_id(self, sq_id: UUID) -> SavedQuery | None:
        result = await self.session.execute(
            select(SavedQuery).where(SavedQuery.id == sq_id)
        )
        return result.scalar_one_or_none()

    async def get_by_user_and_name(
        self, user_id: UUID, name: str
    ) -> SavedQuery | None:
        result = await self.session.execute(
            select(SavedQuery).where(
                SavedQuery.user_id == user_id, SavedQuery.name == name
            )
        )
        return result.scalar_one_or_none()

    async def create(self, item: SavedQuery) -> SavedQuery:
        self.session.add(item)
        await self.session.flush()
        await self.session.refresh(item)
        return item

    async def update(self, item: SavedQuery) -> SavedQuery:
        item.updated_at = datetime.now(timezone.utc)
        await self.session.flush()
        await self.session.refresh(item)
        return item

    async def delete(self, item: SavedQuery) -> None:
        await self.session.delete(item)
        await self.session.flush()

    async def list_accessible(
        self, user_id: UUID, skip: int = 0, limit: int = 20
    ) -> tuple[list[SavedQuery], int]:
        """User thấy: của chính mình + tất cả query 'shared'."""
        cond = (SavedQuery.user_id == user_id) | (SavedQuery.visibility == "shared")
        base = select(SavedQuery).where(cond)
        count = await self.session.execute(select(func.count(SavedQuery.id)).where(cond))
        total = count.scalar_one()
        result = await self.session.execute(
            base.order_by(SavedQuery.updated_at.desc()).offset(skip).limit(limit)
        )
        return list(result.scalars().all()), total
