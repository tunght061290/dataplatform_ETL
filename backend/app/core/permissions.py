"""Auth dependencies: get_current_user + require_roles(*roles) factory.

Hỗ trợ 2 loại token:
- JWT RS256 (login) — payload.type == "access"
- PAT (dp_pat_*) — SHA-256 hash lookup trong personal_access_tokens
"""
from __future__ import annotations

import hashlib
from datetime import datetime, timezone
from typing import TYPE_CHECKING
from uuid import UUID

from fastapi import Depends, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.database import get_db
from app.core.exceptions import ForbiddenException, UnauthorizedException
from app.core.security import JWTError, decode_token
from app.modules.role_access.service import resolve_effective_roles
from app.services.token_revocation import is_token_revoked

if TYPE_CHECKING:
    from app.models.user import User

bearer = HTTPBearer(auto_error=False)

PAT_PREFIX = "dp_pat_"


async def _resolve_pat(token: str, db: AsyncSession) -> "User":
    """Resolve a PAT token → User. Updates last_used_at."""
    from app.models.pat import PersonalAccessToken
    from app.models.user import User

    token_hash = hashlib.sha256(token.encode()).hexdigest()
    stmt = select(PersonalAccessToken).where(
        PersonalAccessToken.token_hash == token_hash
    )
    pat = (await db.execute(stmt)).scalar_one_or_none()
    if not pat:
        raise UnauthorizedException("Token không hợp lệ")

    if pat.expires_at and pat.expires_at < datetime.now(timezone.utc):
        raise UnauthorizedException("Token đã hết hạn")

    await db.execute(
        update(PersonalAccessToken)
        .where(PersonalAccessToken.id == pat.id)
        .values(last_used_at=datetime.now(timezone.utc))
    )

    user = (await db.execute(
        select(User).where(User.id == pat.user_id)
    )).scalar_one_or_none()
    if not user:
        raise UnauthorizedException("Tài khoản không tồn tại")
    if not user.is_active:
        raise UnauthorizedException("Tài khoản đã bị vô hiệu hóa")
    return user


async def get_current_user(
    request: Request,
    creds: HTTPAuthorizationCredentials | None = Depends(bearer),
    db: AsyncSession = Depends(get_db),
) -> "User":
    from app.models.user import User

    # [P0-1 audit 2026-05-19] Đọc Bearer header trước (PAT/non-browser); fallback
    # access cookie cho browser sessions (httpOnly cookie migration). PAT bắt
    # buộc qua Bearer header — cookie chỉ chứa JWT từ /auth/login.
    token: str | None = creds.credentials if creds is not None else None
    is_cookie_token = False
    if token is None:
        token = request.cookies.get(settings.AUTH_COOKIE_NAME_ACCESS)
        is_cookie_token = token is not None

    if not token:
        raise UnauthorizedException("Thiếu access token")

    if token.startswith(PAT_PREFIX) and not is_cookie_token:
        # [BUG-FIX 2026-05-18] Stash resolved user on request.state so
        # AuditMiddleware can populate audit_logs.user_id. Without this all
        # rows had user_id=NULL → "filter by user" in the audit UI returned
        # zero results. Same fix repeated below for the JWT branch.
        user = await _resolve_pat(token, db)
        # Snapshot identity fields onto request.state — the ORM instance is
        # detached from `db` once the request closes its session, so the
        # audit middleware (which runs *after* response) cannot lazy-load
        # attributes. Snapshotting also avoids cross-test session leaks.
        request.state.current_user = user
        request.state.current_user_id = user.id
        request.state.current_username = user.username
        request.state.current_user_roles = list(user.roles or [])
        request.state.effective_roles = await resolve_effective_roles(db, user.roles)
        return user

    try:
        payload = decode_token(token)
    except JWTError:
        raise UnauthorizedException("Phiên đăng nhập đã hết hạn")

    if payload.get("type") != "access":
        raise UnauthorizedException("Loại token không hợp lệ")

    # Logout blacklists this token's jti; disabling a user, changing their
    # roles or password revokes every token issued before that moment.
    if await is_token_revoked(payload, raw_token=token):
        raise UnauthorizedException("Phiên đăng nhập đã bị thu hồi")

    sub = payload.get("sub")
    if not sub:
        raise UnauthorizedException("Token không có subject")

    try:
        user_id = UUID(sub)
    except (TypeError, ValueError):
        raise UnauthorizedException("Token subject không hợp lệ")

    result = await db.execute(select(User).where(User.id == user_id))
    user = result.scalar_one_or_none()
    if not user:
        raise UnauthorizedException("Tài khoản không tồn tại")
    if not user.is_active:
        raise UnauthorizedException("Tài khoản đã bị vô hiệu hóa")
    request.state.current_user = user
    request.state.current_user_id = user.id
    request.state.current_username = user.username
    request.state.current_user_roles = list(user.roles or [])
    request.state.effective_roles = await resolve_effective_roles(db, user.roles)
    return user


def require_roles(*allowed_roles: str):
    """RBAC dependency factory — user phải có ít nhất 1 role trong allowed."""

    async def _check(
        request: Request, user: "User" = Depends(get_current_user)
    ) -> "User":
        # Effective, so a custom role is judged by the builtin it inherits —
        # a guard has never heard of a key like `de_1`.
        held = getattr(request.state, "effective_roles", None) or list(user.roles or [])
        if not any(r in held for r in allowed_roles):
            raise ForbiddenException(
                f"Cần quyền: {', '.join(allowed_roles)}. Bạn có: {', '.join(user.roles)}"
            )
        return user

    return _check
