"""OrganizationService — Wave 1 business logic.

Enforces:
- Type/parent compatibility (HO has no parent; others must have).
- No circular reference on move (target must not be in subtree of source).
- Delete-safety (leaf only, no assigned users).
"""
from __future__ import annotations

import uuid
from typing import Optional

import structlog
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.organization import Organization

from .exceptions import (
    CircularOrgException,
    InvalidOrgTypeException,
    OrgHasChildrenException,
    OrgHasUsersException,
    OrgNotFoundException,
)
from .repository import OrganizationRepository
from .schemas import OrgCreate, OrgTreeNode, OrgUpdate

logger = structlog.get_logger(__name__)


_VALID_CHILD_TYPES = {
    "HO": {"REGION", "BRANCH", "DEPT"},
    "REGION": {"BRANCH", "DEPT"},
    "BRANCH": {"DEPT"},
    "DEPT": set(),
}


class OrganizationService:
    def __init__(self, db: AsyncSession):
        self.db = db
        self.repo = OrganizationRepository(db)

    async def list_tree(self) -> list[OrgTreeNode]:
        """Build nested tree from flat list. Single query, O(N) assembly."""
        orgs = await self.repo.list_all()
        nodes: dict[uuid.UUID, OrgTreeNode] = {
            o.id: OrgTreeNode.model_validate(o) for o in orgs
        }
        roots: list[OrgTreeNode] = []
        for o in orgs:
            node = nodes[o.id]
            if o.parent_id is None:
                roots.append(node)
            else:
                parent = nodes.get(o.parent_id)
                if parent is not None:
                    parent.children.append(node)
        return roots

    async def create(
        self, payload: OrgCreate, created_by: Optional[uuid.UUID] = None
    ) -> Organization:
        # HO root: no parent; non-HO must have parent.
        if payload.type == "HO" and payload.parent_id is not None:
            raise InvalidOrgTypeException("HO root cannot have a parent")
        if payload.type != "HO" and payload.parent_id is None:
            raise InvalidOrgTypeException(
                f"{payload.type} must have a parent organization"
            )

        if payload.parent_id is not None:
            parent = await self.repo.get_or_404(payload.parent_id)
            if payload.type not in _VALID_CHILD_TYPES.get(parent.type, set()):
                raise InvalidOrgTypeException(
                    f"{payload.type} cannot be a child of {parent.type}"
                )

        org = await self.repo.create(
            code=payload.code,
            name=payload.name,
            type_=payload.type,
            parent_id=payload.parent_id,
            manager_user_id=payload.manager_user_id,
        )
        logger.info(
            "org_created",
            org_id=str(org.id),
            code=org.code,
            type=org.type,
            actor=str(created_by) if created_by else None,
        )
        return org

    async def update(
        self,
        org_id: uuid.UUID,
        payload: OrgUpdate,
        actor: Optional[uuid.UUID] = None,
    ) -> Organization:
        org = await self.repo.get_or_404(org_id)
        org = await self.repo.update(
            org,
            name=payload.name,
            manager_user_id=payload.manager_user_id,
        )
        logger.info(
            "org_updated",
            org_id=str(org.id),
            actor=str(actor) if actor else None,
        )
        return org

    async def move(
        self,
        org_id: uuid.UUID,
        new_parent_id: uuid.UUID,
        actor: Optional[uuid.UUID] = None,
    ) -> Organization:
        if org_id == new_parent_id:
            raise CircularOrgException("Cannot make org its own parent")

        org = await self.repo.get_or_404(org_id)
        new_parent = await self.repo.get_or_404(new_parent_id)

        # Type check: new parent must accept this child type.
        if org.type not in _VALID_CHILD_TYPES.get(new_parent.type, set()):
            raise InvalidOrgTypeException(
                f"{org.type} cannot be a child of {new_parent.type}"
            )

        # Cycle check: new_parent must NOT be in subtree(org).
        descendant_ids = {
            d.id for d in await self.repo.get_descendants(org_id, include_self=True)
        }
        if new_parent_id in descendant_ids:
            raise CircularOrgException(
                "new_parent is in the subtree of the org being moved"
            )

        org = await self.repo.update(org, parent_id=new_parent_id)
        logger.info(
            "org_moved",
            org_id=str(org.id),
            new_parent=str(new_parent_id),
            actor=str(actor) if actor else None,
        )
        return org

    async def delete(
        self, org_id: uuid.UUID, actor: Optional[uuid.UUID] = None
    ) -> None:
        org = await self.repo.get_or_404(org_id)
        if org.type == "HO":
            # Protect the seeded root — deleting it would orphan every user.
            raise InvalidOrgTypeException("Cannot delete root HO org")
        if await self.repo.has_children(org_id):
            raise OrgHasChildrenException(
                "Organization has child orgs; move or delete them first"
            )
        if await self.repo.has_assigned_users(org_id):
            raise OrgHasUsersException(
                "Organization has assigned users; reassign them first"
            )
        await self.repo.delete(org)
        logger.info(
            "org_deleted",
            org_id=str(org_id),
            actor=str(actor) if actor else None,
        )

    async def get(self, org_id: uuid.UUID) -> Organization:
        return await self.repo.get_or_404(org_id)
