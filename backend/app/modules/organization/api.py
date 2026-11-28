"""Organizations API — Wave 1.3 (Proposal 001 v2).

Admin-only. Emits audit events ORG_CREATED, ORG_UPDATED, ORG_MOVED, ORG_DELETED.
"""
from __future__ import annotations

from uuid import UUID

from fastapi import APIRouter, Depends, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.permissions import require_roles
from app.models.user import User
from app.modules.audit.schemas import CreateAuditLog
from app.modules.audit.service import AuditService

from .repository import OrganizationRepository
from .schemas import OrgCreate, OrgMove, OrgResponse, OrgTreeNode, OrgUpdate
from .service import OrganizationService

router = APIRouter(prefix="/organizations", tags=["organizations"])
users_sub_router = APIRouter(prefix="/users", tags=["organizations-users"])


@router.get("", response_model=list[OrgTreeNode])
async def list_organizations(
    _: User = Depends(require_roles("admin")),
    db: AsyncSession = Depends(get_db),
):
    """Return the full org tree as a nested list (roots only at top level)."""
    return await OrganizationService(db).list_tree()


@router.get("/{org_id}", response_model=OrgResponse)
async def get_organization(
    org_id: UUID,
    _: User = Depends(require_roles("admin")),
    db: AsyncSession = Depends(get_db),
):
    return await OrganizationService(db).get(org_id)


@router.post("", response_model=OrgResponse, status_code=status.HTTP_201_CREATED)
async def create_organization(
    payload: OrgCreate,
    current_user: User = Depends(require_roles("admin")),
    db: AsyncSession = Depends(get_db),
):
    svc = OrganizationService(db)
    org = await svc.create(payload, created_by=current_user.id)
    await AuditService(db).log(
        CreateAuditLog(
            event_type="ORG_CREATED",
            user_id=current_user.id,
            username=current_user.username,
            user_roles=list(current_user.roles),
            resource_type="organization",
            resource_id=str(org.id),
            resource_name=org.code,
            message=f"Created {org.type} {org.code}",
            metadata={
                "code": org.code,
                "type": org.type,
                "parent_id": str(org.parent_id) if org.parent_id else None,
            },
        )
    )
    await db.commit()
    return org


@router.patch("/{org_id}", response_model=OrgResponse)
async def update_organization(
    org_id: UUID,
    payload: OrgUpdate,
    current_user: User = Depends(require_roles("admin")),
    db: AsyncSession = Depends(get_db),
):
    svc = OrganizationService(db)
    org = await svc.update(org_id, payload, actor=current_user.id)
    await AuditService(db).log(
        CreateAuditLog(
            event_type="ORG_UPDATED",
            user_id=current_user.id,
            username=current_user.username,
            user_roles=list(current_user.roles),
            resource_type="organization",
            resource_id=str(org.id),
            resource_name=org.code,
            message=f"Updated {org.code}",
            changes=payload.model_dump(exclude_unset=True),
        )
    )
    await db.commit()
    return org


@router.post("/{org_id}/move", response_model=OrgResponse)
async def move_organization(
    org_id: UUID,
    payload: OrgMove,
    current_user: User = Depends(require_roles("admin")),
    db: AsyncSession = Depends(get_db),
):
    svc = OrganizationService(db)
    org = await svc.move(org_id, payload.new_parent_id, actor=current_user.id)
    await AuditService(db).log(
        CreateAuditLog(
            event_type="ORG_MOVED",
            user_id=current_user.id,
            username=current_user.username,
            user_roles=list(current_user.roles),
            resource_type="organization",
            resource_id=str(org.id),
            resource_name=org.code,
            message=f"Moved {org.code} under {payload.new_parent_id}",
            metadata={"new_parent_id": str(payload.new_parent_id)},
        )
    )
    await db.commit()
    return org


@router.delete("/{org_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_organization(
    org_id: UUID,
    current_user: User = Depends(require_roles("admin")),
    db: AsyncSession = Depends(get_db),
):
    svc = OrganizationService(db)
    org = await svc.get(org_id)
    code = org.code
    await svc.delete(org_id, actor=current_user.id)
    await AuditService(db).log(
        CreateAuditLog(
            event_type="ORG_DELETED",
            user_id=current_user.id,
            username=current_user.username,
            user_roles=list(current_user.roles),
            resource_type="organization",
            resource_id=str(org_id),
            resource_name=code,
            message=f"Deleted {code}",
        )
    )
    await db.commit()


@users_sub_router.get("/{user_id}/subordinates", response_model=list[UUID])
async def list_subordinates(
    user_id: UUID,
    _: User = Depends(require_roles("admin")),
    db: AsyncSession = Depends(get_db),
):
    """Recursive descendants of `user_id` in the manager_id chain."""
    return await OrganizationRepository(db).list_subordinate_user_ids(user_id)
