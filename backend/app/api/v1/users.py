"""User endpoints: /users/me + admin CRUD."""
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Response, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.exceptions import ValidationException
from app.core.permissions import get_current_user, require_roles
from app.models.user import User
from app.modules.role_access.service import known_role_keys, resolve_effective_roles
from app.repositories.user_repository import UserRepository
from app.schemas.user import (
    AdminPasswordSetRequest,
    PasswordChangeRequest,
    UserCreate,
    UserListResponse,
    UserResponse,
    UserUpdate,
)
from app.services.user_access_events import publish_user_access_changed
from app.services.user_service import UserService

router = APIRouter(prefix="/users", tags=["users"])


# ─── Authenticated user — own profile ────────────────────────────────────
@router.get("/me", response_model=UserResponse)
async def get_me(
    response: Response,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    # Never let a browser/proxy reuse one account's profile after a cookie is
    # replaced by another login in the same browser profile.
    response.headers["Cache-Control"] = "no-store, private"
    response.headers["Vary"] = "Cookie, Authorization"
    # The UI gates menus and buttons on the effective set; sending only the
    # assignment would hide everything a custom role inherits.
    payload = UserResponse.model_validate(user)
    payload.effective_roles = await resolve_effective_roles(db, user.roles)
    return payload


@router.put("/me/password", status_code=status.HTTP_204_NO_CONTENT)
async def change_my_password(
    body: PasswordChangeRequest,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    svc = UserService(UserRepository(db))
    await svc.change_password(user, body.current_password, body.new_password)
    return None


# ─── Admin only — user management ────────────────────────────────────────
@router.get("", response_model=UserListResponse)
async def list_users(
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=200),
    q: str | None = Query(None, max_length=200,
                          description="Search by username, email, or full_name"),
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin")),
):
    repo = UserRepository(db)
    svc = UserService(repo)
    items, total = await svc.list(
        skip=(page - 1) * page_size, limit=page_size, q=q,
    )
    # ISS-42: include server-wide active admin count so FE can correctly
    # determine "last admin" regardless of pagination slice.
    active_admin_count = await repo.count_active_admins()
    pages = (total + page_size - 1) // page_size if total else 0
    return UserListResponse(
        items=items, total=total, page=page, pages=pages,
        active_admin_count=active_admin_count,
    )


async def _reject_unknown_roles(db: AsyncSession, roles: list[str] | None) -> None:
    """Roles must exist. Checked here, not in the schema, because custom roles
    live in the database and a per-process cache would drift between workers."""
    if roles is None:
        return
    known = await known_role_keys(db)
    unknown = sorted(set(roles) - known)
    if unknown:
        raise ValidationException(
            f"Vai trò không tồn tại: {', '.join(unknown)}. "
            f"Cho phép: {', '.join(sorted(known))}."
        )


@router.post("", response_model=UserResponse, status_code=status.HTTP_201_CREATED)
async def create_user(
    body: UserCreate,
    db: AsyncSession = Depends(get_db),
    # [P0-3 audit 2026-05-19] actor needed for privilege escalation gate
    # (only configured super-admins may create accounts with role=admin).
    actor: User = Depends(require_roles("admin")),
):
    await _reject_unknown_roles(db, body.roles)
    svc = UserService(UserRepository(db))
    created = await svc.create(body, actor=actor)
    # get_db's yield teardown may run after the response is sent.  Commit here
    # so the mutation response can never race the frontend's immediate refetch.
    await db.commit()
    await db.refresh(created)
    return created


@router.put("/{user_id}", response_model=UserResponse)
async def update_user(
    user_id: UUID,
    body: UserUpdate,
    db: AsyncSession = Depends(get_db),
    # [P0-3 audit 2026-05-19] actor needed for privilege escalation gate
    # (only configured super-admins may reassign roles to include admin).
    actor: User = Depends(require_roles("admin")),
):
    await _reject_unknown_roles(db, body.roles)
    svc = UserService(UserRepository(db))
    old_roles: list[str] | None = None
    if body.roles is not None:
        target = await UserRepository(db).get_by_id(user_id)
        if target is not None:
            old_roles = list(target.roles or [])
    updated = await svc.update(user_id, body, actor=actor)

    # Commit before returning.  Otherwise React Query can receive HTTP 200,
    # refetch /users or /users/me, and still observe the pre-update roles.
    await db.commit()
    await db.refresh(updated)
    roles_changed = (
        old_roles is not None
        and set(old_roles) != set(updated.roles or [])
    )
    if roles_changed:
        await publish_user_access_changed(
            updated,
            previous_roles=old_roles,
            reason="roles_updated",
        )
    return updated


@router.post("/{user_id}/disable", response_model=UserResponse)
async def disable_user(
    user_id: UUID,
    db: AsyncSession = Depends(get_db),
    # [M10 P0-2 deep re-audit 2026-05-19] actor needed for self-disable +
    # last-admin guards in the service layer.
    actor: User = Depends(require_roles("admin")),
):
    svc = UserService(UserRepository(db))
    updated = await svc.set_active(user_id, False, actor=actor)
    await db.commit()
    await db.refresh(updated)
    await publish_user_access_changed(updated, reason="account_disabled")
    return updated


@router.post("/{user_id}/enable", response_model=UserResponse)
async def enable_user(
    user_id: UUID,
    db: AsyncSession = Depends(get_db),
    # [P1-1 / 2026-05-28] khớp pattern của disable/delete/update — service
    # layer dùng actor cho audit log + last-admin guard. Trước đây thiếu nên
    # USER_ENABLE audit event mất trường actor_id.
    actor: User = Depends(require_roles("admin")),
):
    svc = UserService(UserRepository(db))
    updated = await svc.set_active(user_id, True, actor=actor)
    await db.commit()
    await db.refresh(updated)
    await publish_user_access_changed(updated, reason="account_enabled")
    return updated


@router.post("/{user_id}/password", response_model=UserResponse)
async def admin_reset_password(
    user_id: UUID,
    body: AdminPasswordSetRequest,
    db: AsyncSession = Depends(get_db),
    actor: User = Depends(require_roles("admin")),
):
    """Admin reset password cho user khác (local account only)."""
    svc = UserService(UserRepository(db))
    updated = await svc.admin_set_password(actor, user_id, body.new_password)
    await db.commit()
    await db.refresh(updated)
    return updated


@router.delete("/{user_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_user(
    user_id: UUID,
    db: AsyncSession = Depends(get_db),
    # [M10 P0-2 deep re-audit 2026-05-19] actor needed for self-delete +
    # last-admin guards in the service layer.
    actor: User = Depends(require_roles("admin")),
):
    svc = UserService(UserRepository(db))
    await svc.delete(user_id, actor=actor)
    await db.commit()
    return None
