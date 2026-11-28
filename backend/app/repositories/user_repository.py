"""User repository — DB queries ONLY. KHÔNG có business logic."""
from uuid import UUID

from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.user import User


class UserRepository:
    def __init__(self, session: AsyncSession):
        self.session = session

    async def get_by_id(self, user_id: UUID) -> User | None:
        result = await self.session.execute(select(User).where(User.id == user_id))
        return result.scalar_one_or_none()

    async def get_by_username(self, username: str) -> User | None:
        # [Case-insensitive login 2026-07-20] User báo phải gõ username đúng
        # y hệt case đã tạo mới login được — mọi hệ thống enterprise VN đều
        # coi username là case-insensitive. Normalize input + so sánh
        # LOWER(username). Dùng .limit(1) + order_by(created_at) để nếu
        # historic data có 2 rows chỉ khác case (UNIQUE hiện tại là case-
        # sensitive) thì luôn trả row cũ nhất, không MultipleResultsFound.
        normalized = (username or "").strip().lower()
        if not normalized:
            return None
        result = await self.session.execute(
            select(User)
            .where(func.lower(User.username) == normalized)
            .order_by(User.created_at.asc())
            .limit(1)
        )
        return result.scalar_one_or_none()

    async def get_by_email(self, email: str) -> User | None:
        result = await self.session.execute(select(User).where(User.email == email))
        return result.scalar_one_or_none()

    async def create(self, user: User) -> User:
        self.session.add(user)
        await self.session.flush()
        await self.session.refresh(user)
        return user

    async def update(self, user: User) -> User:
        await self.session.flush()
        await self.session.refresh(user)
        return user

    async def delete(self, user: User) -> None:
        await self.session.delete(user)
        await self.session.flush()

    async def count_active_admins(self) -> int:
        """[M10 P0-2 deep re-audit 2026-05-19] Count active users that have
        'admin' in their roles array. Used by the service-layer guard that
        prevents removing the very last admin (disable / delete / drop role).
        """
        stmt = (
            select(func.count(User.id))
            .where(User.is_active.is_(True))
            .where(User.roles.contains(["admin"]))
        )
        result = await self.session.execute(stmt)
        return int(result.scalar_one() or 0)

    async def list(
        self,
        skip: int = 0,
        limit: int = 100,
        q: str | None = None,
    ) -> tuple[list[User], int]:
        # 2026-05-18 Search Audit FE-B1: server-side `q` filter against
        # username/email/full_name so banks with 500+ users can find a row.
        # Migration 041 provides pg_trgm GIN indices on these 3 columns so
        # ILIKE '%q%' is index-driven, not seq-scan.
        filters = []
        if q and q.strip():
            pattern = f"%{q.strip()}%"
            filters.append(
                or_(
                    User.username.ilike(pattern),
                    User.email.ilike(pattern),
                    User.full_name.ilike(pattern),
                )
            )
        total_stmt = select(func.count(User.id))
        list_stmt = select(User).order_by(User.created_at.desc())
        for f in filters:
            total_stmt = total_stmt.where(f)
            list_stmt = list_stmt.where(f)
        total_result = await self.session.execute(total_stmt)
        total = total_result.scalar_one()
        result = await self.session.execute(list_stmt.offset(skip).limit(limit))
        return list(result.scalars().all()), total
