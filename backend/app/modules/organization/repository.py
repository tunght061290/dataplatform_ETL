"""Organization repository — recursive CTE for ancestor/descendant queries.

No LTREE (per D-ABAC-v1.1). Recursive CTE is fine for <10K nodes — upgrade
path deferred to v1.2 if prod metric shows tree size exceeding that.
"""
from __future__ import annotations

import uuid
from typing import Optional

from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.organization import Organization
from app.models.user import User

from .exceptions import OrgCodeConflict, OrgNotFoundException


class OrganizationRepository:
    def __init__(self, db: AsyncSession):
        self.db = db

    # ── Read ──────────────────────────────────────────────────────────────

    async def get(self, org_id: uuid.UUID) -> Optional[Organization]:
        return await self.db.get(Organization, org_id)

    async def get_or_404(self, org_id: uuid.UUID) -> Organization:
        org = await self.get(org_id)
        if org is None:
            raise OrgNotFoundException(f"Organization {org_id} not found")
        return org

    async def find_by_code(self, code: str) -> Optional[Organization]:
        stmt = select(Organization).where(Organization.code == code)
        return (await self.db.execute(stmt)).scalar_one_or_none()

    async def list_all(self) -> list[Organization]:
        stmt = select(Organization).order_by(Organization.code)
        return list((await self.db.execute(stmt)).scalars().all())

    async def get_descendants(
        self, root_id: uuid.UUID, include_self: bool = True
    ) -> list[Organization]:
        """All organizations under `root_id` in the tree (recursive CTE).

        Implements ancestor → descendant traversal without LTREE. Cycles are
        prevented by the application-layer assignment guard, not the DB.
        """
        sql = text(
            """
            WITH RECURSIVE subtree(id) AS (
                SELECT id FROM organizations WHERE id = :root
                UNION ALL
                SELECT o.id
                FROM organizations o
                JOIN subtree s ON o.parent_id = s.id
            )
            SELECT o.*
            FROM organizations o
            JOIN subtree s ON o.id = s.id
            """
        )
        rows = (await self.db.execute(sql, {"root": root_id})).mappings().all()
        # Hydrate ORM objects from mappings — keeps repo return type consistent.
        result = [Organization(**dict(r)) for r in rows]
        if not include_self:
            result = [o for o in result if o.id != root_id]
        return result

    async def get_descendant_codes(self, root_id: uuid.UUID) -> list[str]:
        """Used by UserContext.managed_org_codes — list shape for Jinja IN()."""
        sql = text(
            """
            WITH RECURSIVE subtree(id, code) AS (
                SELECT id, code FROM organizations WHERE id = :root
                UNION ALL
                SELECT o.id, o.code
                FROM organizations o
                JOIN subtree s ON o.parent_id = s.id
            )
            SELECT code FROM subtree ORDER BY code
            """
        )
        rows = (await self.db.execute(sql, {"root": root_id})).all()
        return [r[0] for r in rows]

    async def get_ancestors(
        self, org_id: uuid.UUID, include_self: bool = True
    ) -> list[Organization]:
        """Root-to-leaf path. Useful for `org_path` in UserContext."""
        sql = text(
            """
            WITH RECURSIVE ancestors(id, parent_id, depth) AS (
                SELECT id, parent_id, 0 FROM organizations WHERE id = :leaf
                UNION ALL
                SELECT o.id, o.parent_id, a.depth + 1
                FROM organizations o
                JOIN ancestors a ON o.id = a.parent_id
            )
            SELECT o.*
            FROM organizations o
            JOIN ancestors a ON o.id = a.id
            ORDER BY a.depth DESC
            """
        )
        rows = (await self.db.execute(sql, {"leaf": org_id})).mappings().all()
        result = [Organization(**dict(r)) for r in rows]
        if not include_self:
            result = [o for o in result if o.id != org_id]
        return result

    async def list_managed_org_ids(self, user_id: uuid.UUID) -> list[uuid.UUID]:
        """Org IDs the user manages either as `manager_user_id` or as parent of
        a sub-org whose manager_user_id is them. Returns DESCENDANTS too."""
        sql = text(
            """
            WITH RECURSIVE roots AS (
                SELECT id FROM organizations WHERE manager_user_id = :uid
            ),
            subtree(id) AS (
                SELECT id FROM roots
                UNION ALL
                SELECT o.id
                FROM organizations o
                JOIN subtree s ON o.parent_id = s.id
            )
            SELECT DISTINCT id FROM subtree
            """
        )
        rows = (await self.db.execute(sql, {"uid": user_id})).all()
        return [r[0] for r in rows]

    async def list_managed_org_codes(self, user_id: uuid.UUID) -> list[str]:
        """String codes — what Jinja `{{ user.managed_org_codes }}` resolves to."""
        sql = text(
            """
            WITH RECURSIVE roots AS (
                SELECT id, code FROM organizations WHERE manager_user_id = :uid
            ),
            subtree(id, code) AS (
                SELECT id, code FROM roots
                UNION ALL
                SELECT o.id, o.code
                FROM organizations o
                JOIN subtree s ON o.parent_id = s.id
            )
            SELECT DISTINCT code FROM subtree ORDER BY code
            """
        )
        rows = (await self.db.execute(sql, {"uid": user_id})).all()
        return [r[0] for r in rows]

    async def list_subordinate_user_ids(
        self, manager_user_id: uuid.UUID
    ) -> list[uuid.UUID]:
        """Recursive: direct reports + their reports."""
        sql = text(
            """
            WITH RECURSIVE subs(id) AS (
                SELECT id FROM users WHERE manager_id = :mgr
                UNION ALL
                SELECT u.id
                FROM users u
                JOIN subs s ON u.manager_id = s.id
            )
            SELECT DISTINCT id FROM subs
            """
        )
        rows = (await self.db.execute(sql, {"mgr": manager_user_id})).all()
        return [r[0] for r in rows]

    async def has_children(self, org_id: uuid.UUID) -> bool:
        stmt = select(Organization.id).where(Organization.parent_id == org_id).limit(1)
        return (await self.db.execute(stmt)).scalar_one_or_none() is not None

    async def has_assigned_users(self, org_id: uuid.UUID) -> bool:
        stmt = select(User.id).where(User.org_id == org_id).limit(1)
        return (await self.db.execute(stmt)).scalar_one_or_none() is not None

    # ── Write ─────────────────────────────────────────────────────────────

    async def create(
        self,
        *,
        code: str,
        name: str,
        type_: str,
        parent_id: Optional[uuid.UUID],
        manager_user_id: Optional[uuid.UUID],
    ) -> Organization:
        org = Organization(
            code=code,
            name=name,
            type=type_,
            parent_id=parent_id,
            manager_user_id=manager_user_id,
        )
        self.db.add(org)
        try:
            await self.db.flush()
        except IntegrityError as exc:
            await self.db.rollback()
            if "uq_organizations_code" in str(exc.orig):
                raise OrgCodeConflict(
                    f"Organization code '{code}' already exists"
                ) from exc
            raise
        await self.db.refresh(org)
        return org

    async def update(
        self,
        org: Organization,
        *,
        name: Optional[str] = None,
        manager_user_id: Optional[uuid.UUID] = None,
        parent_id: Optional[uuid.UUID] = None,
    ) -> Organization:
        if name is not None:
            org.name = name
        if manager_user_id is not None:
            org.manager_user_id = manager_user_id
        if parent_id is not None:
            org.parent_id = parent_id
        await self.db.flush()
        await self.db.refresh(org)
        return org

    async def delete(self, org: Organization) -> None:
        await self.db.delete(org)
        await self.db.flush()
