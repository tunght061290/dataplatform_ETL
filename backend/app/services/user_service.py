"""User service — CRUD business logic (M9 Admin)."""
from uuid import UUID

import structlog
from sqlalchemy.exc import IntegrityError

from app.core.config import settings
from app.core.exceptions import (
    ConflictException,
    ForbiddenException,
    NotFoundException,
    UnauthorizedException,
    ValidationException,
)
from app.core.security import hash_password, validate_password_strength, verify_password
from app.models.user import User
from app.repositories.user_repository import UserRepository
from app.schemas.user import UserCreate, UserUpdate
from app.services.token_revocation import revoke_user_tokens

logger = structlog.get_logger()


class UserService:
    def __init__(self, user_repo: UserRepository):
        self.user_repo = user_repo

    @staticmethod
    def _assert_can_grant_admin(actor: User | None) -> None:
        """[P0-3 audit 2026-05-19 / D-Module10-B] Whitelist gate for granting
        the `admin` role. Pre-tag v1.0 stopgap until proper super_admin role
        + separation-of-duty UI lands in v1.1. Actor is the authenticated
        admin issuing the call; we only allow it if their username is in
        the configured `SUPER_ADMIN_USERNAMES` list.
        """
        actor_username = getattr(actor, "username", None) if actor is not None else None
        if actor_username not in settings.SUPER_ADMIN_USERNAMES:
            raise ForbiddenException(
                "Chỉ super-admin được cấu hình mới có thể gán vai trò 'admin'. "
                "Liên hệ ops để thay đổi SUPER_ADMIN_USERNAMES."
            )

    async def create(self, payload: UserCreate, actor: User | None = None) -> User:
        if await self.user_repo.get_by_username(payload.username):
            raise ConflictException(f"Username '{payload.username}' đã tồn tại")
        if await self.user_repo.get_by_email(payload.email):
            raise ConflictException(f"Email '{payload.email}' đã tồn tại")

        # [P1-1 audit 2026-05-19] NHNN TT09 baseline cho local accounts.
        validate_password_strength(payload.password)

        # [P0-3 audit 2026-05-19 / D-Module10-B] Privilege escalation gate.
        # Even at user-create time, only super-admins (configured username list)
        # may grant the `admin` role.
        roles = payload.roles or ["da"]
        if "admin" in roles:
            self._assert_can_grant_admin(actor)

        user = User(
            username=payload.username,
            email=payload.email,
            full_name=payload.full_name,
            hashed_password=hash_password(payload.password),
            roles=roles,
            note=payload.note,
            is_active=True,
        )
        created = await self.user_repo.create(user)
        logger.info("user_created", user_id=str(created.id), username=created.username)
        return created

    async def get(self, user_id: UUID) -> User:
        user = await self.user_repo.get_by_id(user_id)
        if not user:
            raise NotFoundException(f"User {user_id} không tồn tại")
        return user

    async def update(
        self, user_id: UUID, payload: UserUpdate, actor: User | None = None,
    ) -> User:
        user = await self.get(user_id)

        if payload.email is not None and payload.email != user.email:
            existing = await self.user_repo.get_by_email(payload.email)
            if existing and existing.id != user.id:
                raise ConflictException(f"Email '{payload.email}' đã tồn tại")
            user.email = payload.email

        if payload.full_name is not None:
            user.full_name = payload.full_name
        if payload.roles is not None:
            # [P0-3 audit 2026-05-19 / D-Module10-B] Privilege escalation gate.
            # Block role reassignment that would grant `admin` to someone who
            # didn't already have it, unless the actor is a configured
            # super-admin. Don't block no-op writes (admin → admin).
            granting_admin = "admin" in payload.roles and "admin" not in (user.roles or [])
            if granting_admin:
                self._assert_can_grant_admin(actor)
            # [M10 P0-2 deep re-audit 2026-05-19] Self-demote + last-admin guard.
            # FE blocks the call, but BE accepted it → admin could lock everyone
            # out of the platform. Reject both: actor dropping admin off themselves,
            # and any update that would leave zero active admins.
            losing_admin = "admin" in (user.roles or []) and "admin" not in payload.roles
            if losing_admin:
                if actor is not None and actor.id == user.id:
                    raise ForbiddenException(
                        "Admin không tự gỡ vai trò 'admin' của chính mình."
                    )
                remaining = await self.user_repo.count_active_admins()
                # Subtract 1 if this user is currently counted as an active admin.
                if user.is_active and remaining - 1 < 1:
                    raise ForbiddenException(
                        "Không thể gỡ admin cuối cùng — phải còn ít nhất 1 admin đang hoạt động."
                    )
            user.roles = payload.roles
        if payload.is_active is not None:
            # [M10 P0-2 deep re-audit 2026-05-19] Same guard for is_active.
            if payload.is_active is False:
                if actor is not None and actor.id == user.id:
                    raise ForbiddenException(
                        "Admin không tự vô hiệu hoá tài khoản của chính mình."
                    )
                if "admin" in (user.roles or []) and user.is_active:
                    remaining = await self.user_repo.count_active_admins()
                    if remaining - 1 < 1:
                        raise ForbiddenException(
                            "Không thể vô hiệu hoá admin cuối cùng đang hoạt động."
                        )
            user.is_active = payload.is_active
        if payload.note is not None:
            user.note = payload.note
        if "org_id" in payload.model_fields_set:
            user.org_id = payload.org_id
        if payload.clearance_level is not None:
            user.clearance_level = payload.clearance_level

        updated = await self.user_repo.update(user)
        if payload.is_active is False:
            # A disabled user's tokens stop working at once, not at expiry.
            # Role changes need no revocation: roles are read from the
            # database on every request and pushed to open sessions.
            await revoke_user_tokens(updated.id)
        logger.info("user_updated", user_id=str(updated.id))
        return updated

    async def set_active(
        self, user_id: UUID, active: bool, actor: User | None = None,
    ) -> User:
        user = await self.get(user_id)
        # [M10 P0-2 deep re-audit 2026-05-19] BE guard mirrors FE: admin can't
        # disable themselves; can't disable the last active admin.
        if active is False:
            if actor is not None and actor.id == user.id:
                raise ForbiddenException(
                    "Admin không tự vô hiệu hoá tài khoản của chính mình."
                )
            if "admin" in (user.roles or []) and user.is_active:
                remaining = await self.user_repo.count_active_admins()
                if remaining - 1 < 1:
                    raise ForbiddenException(
                        "Không thể vô hiệu hoá admin cuối cùng đang hoạt động."
                    )
        user.is_active = active
        updated = await self.user_repo.update(user)
        if not active:
            await revoke_user_tokens(updated.id)
        logger.info(
            "user_active_changed",
            user_id=str(updated.id),
            is_active=active,
        )
        return updated

    async def delete(self, user_id: UUID, actor: User | None = None) -> None:
        """Hard delete — xóa record khỏi DB.

        Phase 1: an toàn vì chưa có FK reference user_id.
        Phase 5+ (audit_events có FK user_id): phải thêm ON DELETE SET NULL
        hoặc reject nếu user đã có activity.

        [M10 P0-2 deep re-audit 2026-05-19] BE guard: actor can't delete self;
        can't delete the last active admin.
        """
        user = await self.get(user_id)
        if actor is not None and actor.id == user.id:
            raise ForbiddenException(
                "Admin không tự xoá tài khoản của chính mình."
            )
        if "admin" in (user.roles or []) and user.is_active:
            remaining = await self.user_repo.count_active_admins()
            if remaining - 1 < 1:
                raise ForbiddenException(
                    "Không thể xoá admin cuối cùng đang hoạt động."
                )
        # [BUGFIX 2026-06-02] User có FK con (query_history.user_id, audit...) →
        # hard-delete raise IntegrityError → HTTP 500 thô. Bắt FK violation và
        # trả 409 actionable: audit trail PHẢI giữ (bank), nên hướng dẫn vô hiệu
        # hoá thay vì xoá cứng.
        try:
            await self.user_repo.delete(user)
            await revoke_user_tokens(user_id)
        except IntegrityError:
            raise ConflictException(
                "User đã có lịch sử query/audit nên không thể xoá cứng "
                "(audit trail phải giữ). Hãy vô hiệu hoá tài khoản "
                "(is_active=false) thay vì xoá."
            )
        logger.info("user_deleted", user_id=str(user_id))

    async def list(
        self,
        skip: int = 0,
        limit: int = 100,
        q: str | None = None,
    ) -> tuple[list[User], int]:
        return await self.user_repo.list(skip=skip, limit=limit, q=q)

    async def change_password(
        self, user: User, current_password: str, new_password: str
    ) -> None:
        if not verify_password(current_password, user.hashed_password):
            raise UnauthorizedException("Mật khẩu hiện tại không đúng")
        # [P1-1 audit 2026-05-19] Áp cho self-service đổi password.
        validate_password_strength(new_password)
        user.hashed_password = hash_password(new_password)
        await self.user_repo.update(user)
        # Sessions opened with the old password end (this one logs in again).
        await revoke_user_tokens(user.id)
        logger.info("password_changed", user_id=str(user.id))

    async def admin_set_password(
        self, actor: User, target_user_id: UUID, new_password: str
    ) -> User:
        """Admin reset password cho user khác.

        Guard rails:
        - Admin KHÔNG dùng endpoint này để đổi pass của chính mình
          (phải đi qua /users/me/password với current_password) — tránh
          bypass current_password check.
        - User có auth_source != 'local' (LDAP/AD) sẽ bị reject — password
          quản lý ở directory service, set ở DB không có tác dụng + dễ
          gây lệch state.
        """
        if actor.id == target_user_id:
            raise ValidationException(
                "Admin không tự reset password qua endpoint này — dùng /users/me/password"
            )
        target = await self.get(target_user_id)
        if target.auth_source != "local":
            raise ValidationException(
                f"Không reset được — account dùng {target.auth_source}, "
                "đổi password ở directory service"
            )
        # [P1-1 audit 2026-05-19] Áp cho admin reset password.
        validate_password_strength(new_password)
        target.hashed_password = hash_password(new_password)
        updated = await self.user_repo.update(target)
        await revoke_user_tokens(target.id)
        logger.warning(
            "password_reset_by_admin",
            actor_id=str(actor.id),
            actor_username=actor.username,
            target_id=str(target.id),
            target_username=target.username,
        )
        return updated
