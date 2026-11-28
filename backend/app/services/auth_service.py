"""Auth service — login, refresh, logout. Business logic only."""
import asyncio
from datetime import datetime, timezone
import hashlib
import json
import time

import redis.asyncio as redis_async
import structlog

from app.core.config import settings
from app.core.exceptions import UnauthorizedException
from app.core.security import (
    JWTError,
    create_access_token,
    create_refresh_token,
    decode_token,
    hash_password,
    verify_password,
)
from app.services.token_revocation import blacklist_access_token, is_token_revoked
from app.models.user import User
from app.repositories.user_repository import UserRepository

logger = structlog.get_logger()

# ─── Redis blacklist key prefix ─────────────────────────────────────────────
BLACKLIST_PREFIX = "auth:blacklist:refresh:"
REFRESH_GRACE_SECONDS = 5
_PUBLISH_ROTATION_LUA = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  redis.call('SET', KEYS[1], ARGV[2], 'EX', ARGV[3])
  return 1
end
return 0
"""


def _refresh_state_key(refresh_token: str) -> str:
    """Do not expose bearer tokens in Redis key listings."""
    digest = hashlib.sha256(refresh_token.encode("utf-8")).hexdigest()
    return f"{BLACKLIST_PREFIX}{digest}"


async def _get_redis() -> redis_async.Redis:
    return redis_async.from_url(settings.REDIS_URL, decode_responses=True)


_DUMMY_HASH_CACHE: str | None = None


def _dummy_bcrypt_hash() -> str:
    global _DUMMY_HASH_CACHE
    if _DUMMY_HASH_CACHE is None:
        _DUMMY_HASH_CACHE = hash_password("DummyTimingGuard#2026!")
    return _DUMMY_HASH_CACHE


class AuthService:
    def __init__(self, user_repo: UserRepository):
        self.user_repo = user_repo

    # ─── LOGIN ───────────────────────────────────────────────────────────
    async def login(self, username: str, password: str, ip: str | None) -> dict:
        user = await self.user_repo.get_by_username(username)

        # Constant time: bcrypt runs even for an unknown username, so the
        # response time does not tell which usernames exist.
        password_ok = verify_password(
            password, user.hashed_password if user else _dummy_bcrypt_hash()
        )

        if not user or not password_ok:
            logger.warning("login_failed", username=username, ip=ip)
            raise UnauthorizedException("Sai tên đăng nhập hoặc mật khẩu")

        if not user.is_active:
            logger.warning("login_inactive", username=username, ip=ip)
            raise UnauthorizedException("Tài khoản đã bị vô hiệu hóa")

        user.last_login_at = datetime.now(timezone.utc)
        user.last_login_ip = ip
        await self.user_repo.update(user)

        logger.info("login_success", user_id=str(user.id), username=username, ip=ip)
        return self._build_token_response(user)

    # ─── REFRESH ─────────────────────────────────────────────────────────
    async def refresh(self, refresh_token: str) -> dict:
        try:
            payload = decode_token(refresh_token)
        except JWTError:
            raise UnauthorizedException("Refresh token đã hết hạn, vui lòng đăng nhập lại")

        if payload.get("type") != "refresh":
            raise UnauthorizedException("Token không hợp lệ")

        # User-level revocation (password change, role update, disable) is
        # enforced before the rotation grace — no leeway on a revoke.
        if await is_token_revoked(payload):
            raise UnauthorizedException("Phiên đăng nhập đã bị thu hồi")

        # Atomic rotation with a short replay grace window. Two browser tabs
        # can receive the same expired-access response and refresh at nearly
        # the same time; both must receive the exact same rotated token pair
        # instead of the second tab logging the user out.
        r = await _get_redis()
        try:
            key = _refresh_state_key(refresh_token)
            # Backward compatibility for raw-token blacklist keys written by
            # releases before token keys were hashed.
            legacy_blacklisted = await r.get(
                f"{BLACKLIST_PREFIX}{refresh_token}"
            )
            if legacy_blacklisted:
                raise UnauthorizedException("Token không hợp lệ")

            sub = payload.get("sub")
            if not sub:
                raise UnauthorizedException("Token không hợp lệ")

            from uuid import UUID

            user = await self.user_repo.get_by_id(UUID(sub))
            if not user or not user.is_active:
                raise UnauthorizedException("Tài khoản không tồn tại hoặc đã bị vô hiệu hóa")

            ttl = settings.JWT_REFRESH_TOKEN_EXPIRE_DAYS * 24 * 3600
            existing = await r.get(key)
            if existing:
                cached = self._cached_rotation_response(existing, user)
                if cached:
                    return cached
                if existing == "rotating":
                    cached = await self._wait_for_rotation(r, key, user)
                    if cached:
                        return cached
                raise UnauthorizedException("Token không hợp lệ")

            claimed = await r.set(key, "rotating", ex=ttl, nx=True)
            if not claimed:
                cached = await self._wait_for_rotation(r, key, user)
                if cached:
                    return cached
                raise UnauthorizedException("Token không hợp lệ")

            response = self._build_token_response(user)
            state = {
                "grace_until": time.time() + REFRESH_GRACE_SECONDS,
                "access_token": response["access_token"],
                "refresh_token": response["refresh_token"],
                "token_type": response["token_type"],
                "expires_in": response["expires_in"],
            }
            published = await r.eval(
                _PUBLISH_ROTATION_LUA,
                1,
                key,
                "rotating",
                json.dumps(state),
                ttl,
            )
            if not published:
                # Logout/revocation may have replaced the claim while the new
                # pair was being built. Never overwrite that revocation.
                raise UnauthorizedException("Token không hợp lệ")
        finally:
            await r.aclose()

        logger.info("token_refresh", user_id=str(user.id))
        return response

    # ─── LOGOUT ──────────────────────────────────────────────────────────
    async def logout(
        self, refresh_token: str | None, user: User | None, access_token: str | None = None,
    ) -> None:
        # The access token stops working at once, not when it expires.
        await blacklist_access_token(access_token)
        if refresh_token:
            r = await _get_redis()
            try:
                ttl = settings.JWT_REFRESH_TOKEN_EXPIRE_DAYS * 24 * 3600
                await r.setex(_refresh_state_key(refresh_token), ttl, "1")
            finally:
                await r.aclose()
        logger.info(
            "logout",
            user_id=str(user.id) if user else None,
            username=user.username if user else None,
        )

    def _cached_rotation_response(self, state: str, user: User) -> dict | None:
        try:
            cached = json.loads(state)
        except (TypeError, json.JSONDecodeError):
            return None
        if not isinstance(cached, dict):
            return None
        if float(cached.get("grace_until", 0)) < time.time():
            return None
        required = (
            "access_token",
            "refresh_token",
            "token_type",
            "expires_in",
        )
        if not all(cached.get(key) is not None for key in required):
            return None
        return {
            **{key: cached[key] for key in required},
            "user": user,
        }

    async def _wait_for_rotation(
        self, redis: redis_async.Redis, key: str, user: User
    ) -> dict | None:
        """Wait up to one second for the tab that owns rotation to publish."""
        for _ in range(20):
            await asyncio.sleep(0.05)
            state = await redis.get(key)
            if state and state != "rotating":
                return self._cached_rotation_response(state, user)
        return None

    # ─── Helper ──────────────────────────────────────────────────────────
    def _build_token_response(self, user: User) -> dict:
        access = create_access_token({"sub": str(user.id), "roles": user.roles})
        refresh = create_refresh_token({"sub": str(user.id)})
        return {
            "access_token": access,
            "refresh_token": refresh,
            "token_type": "bearer",
            "expires_in": settings.JWT_ACCESS_TOKEN_EXPIRE_MINUTES * 60,
            "user": user,
        }
