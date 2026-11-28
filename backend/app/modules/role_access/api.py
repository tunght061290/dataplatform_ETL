from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Response, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.permissions import get_current_user, require_roles
from app.models.user import User
from app.modules.audit.schemas import CreateAuditLog
from app.modules.audit.service import AuditService

from .schemas import (
    CustomRoleCreate,
    CustomRoleOut,
    CustomRoleUpdate,
    MyModuleAccessOut,
    RoleAccessOut,
    RoleAccessUpdate,
)
from .service import (
    INHERITABLE_ROLES,
    MODULES,
    ROLE_LABELS,
    CustomRoleError,
    create_custom_role,
    defaults_copy,
    delete_custom_role,
    load_custom_roles,
    load_matrix,
    modules_for_user,
    save_matrix,
    update_custom_role,
)

router = APIRouter(prefix="/role-access", tags=["role-access"])


async def _definitions(db: AsyncSession, matrix: dict[str, list[str]]) -> RoleAccessOut:
    custom = await load_custom_roles(db)
    roles = [
        {"key": key, "label": ROLE_LABELS.get(key, key), "is_builtin": True}
        for key in ROLE_LABELS
    ]
    roles += [
        {
            "key": value["key"],
            "label": value["label"],
            "is_builtin": False,
            "base_role": value["base_role"],
        }
        for value in custom.values()
    ]
    return RoleAccessOut(
        roles=roles,
        modules=list(MODULES),
        matrix=matrix,
        defaults=defaults_copy(),
        custom_roles=[CustomRoleOut(**value) for value in custom.values()],
        inheritable_roles=[
            {"key": key, "label": ROLE_LABELS.get(key, key)}
            for key in ROLE_LABELS
            if key in INHERITABLE_ROLES
        ],
    )


async def _audit(
    db: AsyncSession,
    actor: User,
    *,
    resource_id: str,
    message: str,
    changes: dict,
) -> None:
    await AuditService(db).log(
        CreateAuditLog(
            event_type="ADMIN_SETTINGS_UPDATE",
            user_id=actor.id,
            username=actor.username,
            user_roles=list(actor.roles or []),
            resource_type="settings",
            resource_id=resource_id,
            resource_name="Role module access",
            message=message,
            changes=changes,
        )
    )


@router.get("/me", response_model=MyModuleAccessOut)
async def my_module_access(
    response: Response,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    response.headers["Cache-Control"] = "no-store, private"
    response.headers["Vary"] = "Cookie, Authorization"
    return MyModuleAccessOut(modules=await modules_for_user(db, user))


@router.get("", response_model=RoleAccessOut)
async def get_role_access(
    _: User = Depends(require_roles("admin")),
    db: AsyncSession = Depends(get_db),
):
    return await _definitions(db, await load_matrix(db))


@router.put("", response_model=RoleAccessOut)
async def update_role_access(
    payload: RoleAccessUpdate,
    actor: User = Depends(require_roles("admin")),
    db: AsyncSession = Depends(get_db),
):
    before = await load_matrix(db)
    matrix = await save_matrix(db, payload.matrix, updated_by=actor.id)
    await _audit(
        db,
        actor,
        resource_id="role_module_matrix",
        message="Updated visible application modules by role",
        changes={"before": before, "after": matrix},
    )
    await db.commit()
    return await _definitions(db, matrix)


@router.post(
    "/custom-roles",
    response_model=CustomRoleOut,
    status_code=status.HTTP_201_CREATED,
)
async def create_role(
    payload: CustomRoleCreate,
    actor: User = Depends(require_roles("admin")),
    db: AsyncSession = Depends(get_db),
):
    try:
        created = await create_custom_role(
            db,
            key=payload.key.strip().lower(),
            label=payload.label,
            description=payload.description,
            base_role=payload.base_role,
            modules=payload.modules,
            created_by=actor.id,
        )
    except CustomRoleError as exc:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, str(exc)) from exc

    await _audit(
        db,
        actor,
        resource_id=f"custom_role:{created['key']}",
        message=f"Created custom role {created['key']}",
        changes={"after": created},
    )
    await db.commit()
    return CustomRoleOut(**created)


@router.put("/custom-roles/{key}", response_model=CustomRoleOut)
async def edit_role(
    key: str,
    payload: CustomRoleUpdate,
    actor: User = Depends(require_roles("admin")),
    db: AsyncSession = Depends(get_db),
):
    existing = (await load_custom_roles(db)).get(key)
    if existing is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND, f"Không tìm thấy vai trò '{key}'."
        )
    try:
        updated = await update_custom_role(
            db,
            key,
            label=payload.label,
            description=payload.description,
            base_role=payload.base_role,
            modules=payload.modules,
        )
    except CustomRoleError as exc:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, str(exc)) from exc

    await _audit(
        db,
        actor,
        resource_id=f"custom_role:{key}",
        message=f"Updated custom role {key}",
        changes={"before": existing, "after": updated},
    )
    await db.commit()
    return CustomRoleOut(**updated)


@router.delete("/custom-roles/{key}", status_code=status.HTTP_204_NO_CONTENT)
async def remove_role(
    key: str,
    actor: User = Depends(require_roles("admin")),
    db: AsyncSession = Depends(get_db),
):
    existing = (await load_custom_roles(db)).get(key)
    if existing is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND, f"Không tìm thấy vai trò '{key}'."
        )
    try:
        await delete_custom_role(db, key)
    except CustomRoleError as exc:
        # Still assigned to accounts — removing it would strip their access.
        raise HTTPException(status.HTTP_409_CONFLICT, str(exc)) from exc

    await _audit(
        db,
        actor,
        resource_id=f"custom_role:{key}",
        message=f"Deleted custom role {key}",
        changes={"before": existing},
    )
    await db.commit()
    return Response(status_code=status.HTTP_204_NO_CONTENT)
