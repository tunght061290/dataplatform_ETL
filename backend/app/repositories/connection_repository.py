"""Connection repository — DB queries ONLY. KHÔNG có business logic."""
# `from __future__` — stringify annotations so `list[UUID]` on `pipeline_counts`
# doesn't collide with the sibling `list()` method at class-creation time.
from __future__ import annotations

from uuid import UUID

from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.connection import Connection
from app.models.pipeline import Pipeline


class ConnectionRepository:
    def __init__(self, session: AsyncSession):
        self.session = session

    async def get_by_id(self, connection_id: UUID) -> Connection | None:
        result = await self.session.execute(
            select(Connection).where(Connection.id == connection_id)
        )
        return result.scalar_one_or_none()

    async def get_by_id_for_update(
        self, connection_id: UUID
    ) -> Connection | None:
        """[Module3 pre-tag round 4] Row-lock variant — dùng cho test_by_id.

        Hai admin cùng lúc click Edit/Test → save chồng nhau: Admin A snapshot
        row (last_test_status='untested'), Admin B chạy test xong cập nhật
        last_test_status='success', A save lại từ snapshot → ghi đè stale.
        FOR UPDATE serialize 2 transaction → A đợi B xong rồi mới read snapshot
        mới. Banks không chịu stale test status hiển thị > 1 phút.
        """
        result = await self.session.execute(
            select(Connection)
            .where(Connection.id == connection_id)
            .with_for_update()
        )
        return result.scalar_one_or_none()

    async def get_by_name(self, name: str) -> Connection | None:
        result = await self.session.execute(
            select(Connection).where(Connection.name == name)
        )
        return result.scalar_one_or_none()

    async def get_by_slug(self, slug: str) -> Connection | None:
        """[C1 2026-05-18] Slug uniqueness check ở service layer (DB UNIQUE
        constraint là backstop). Slug immutable trên UPDATE."""
        result = await self.session.execute(
            select(Connection).where(Connection.slug == slug)
        )
        return result.scalar_one_or_none()

    async def create(self, conn: Connection) -> Connection:
        self.session.add(conn)
        await self.session.flush()
        await self.session.refresh(conn)
        return conn

    async def update(self, conn: Connection) -> Connection:
        await self.session.flush()
        await self.session.refresh(conn)
        return conn

    async def delete(self, conn: Connection) -> None:
        await self.session.delete(conn)
        await self.session.flush()

    async def list(
        self,
        skip: int = 0,
        limit: int = 20,
        db_type: str | None = None,
        role: str | None = None,
        search: str | None = None,
    ) -> tuple[list[Connection], int]:
        """List với filter: db_type (exact), role (membership trong ARRAY), search (ILIKE name)."""
        base = select(Connection)
        count_base = select(func.count(Connection.id))

        if db_type:
            base = base.where(Connection.db_type == db_type)
            count_base = count_base.where(Connection.db_type == db_type)

        if role:
            # role nằm trong ARRAY roles. PG: roles @> ARRAY['source']
            base = base.where(Connection.roles.contains([role]))
            count_base = count_base.where(Connection.roles.contains([role]))

        if search:
            pattern = f"%{search}%"
            base = base.where(Connection.name.ilike(pattern))
            count_base = count_base.where(Connection.name.ilike(pattern))

        total = (await self.session.execute(count_base)).scalar_one()
        result = await self.session.execute(
            base.order_by(Connection.created_at.desc()).offset(skip).limit(limit)
        )
        return list(result.scalars().all()), total

    async def mark_heavy_if_unset(self, connection_id: UUID) -> bool:
        """Atomic 1-way idempotent: set `crawl_filter.auto_crawl_disabled=true`
        nếu key CHƯA tồn tại trong JSONB. Tôn trọng admin override: nếu admin
        đã set explicit (True OR False), không overwrite.

        Dùng `jsonb_set` với raw SQL để tránh race với `PUT /crawl-filter` —
        SQLAlchemy managed object có thể stale, raw UPDATE đi thẳng DB. Trả True
        nếu thực sự set (1 row affected), False nếu key đã tồn tại.
        """
        result = await self.session.execute(
            text(
                """
                UPDATE connections
                SET crawl_filter = jsonb_set(
                    COALESCE(crawl_filter, '{}'::jsonb),
                    '{auto_crawl_disabled}',
                    'true'::jsonb,
                    true
                )
                WHERE id = :id
                  AND NOT (COALESCE(crawl_filter, '{}'::jsonb) ? 'auto_crawl_disabled')
                """
            ),
            {"id": connection_id},
        )
        return result.rowcount > 0

    async def pipeline_counts(self, connection_ids: list[UUID]) -> dict[UUID, int]:
        """Count pipelines per connection id (group-by). Missing ids → not present in dict.

        Single query covers the whole page; callers fill in 0 for misses.
        """
        if not connection_ids:
            return {}
        q = (
            select(Pipeline.source_connection_id, func.count(Pipeline.id))
            .where(Pipeline.source_connection_id.in_(connection_ids))
            .group_by(Pipeline.source_connection_id)
        )
        result = await self.session.execute(q)
        return {row[0]: row[1] for row in result.all()}
