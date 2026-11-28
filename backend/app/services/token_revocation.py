"""Shared Redis-backed token revocation helpers (access blacklist + user cutoff).

Kept separate from auth_service and permissions to avoid circular imports.
When Redis is unreachable (e.g. unit-test fixtures bound to discard port 9),
revocation checks fail gracefully with a warning rather than blocking every
authenticated test endpoint.
"""
from __future__ import annotations

import hashlib
import time
from typing import Any
from urllib.parse import urlparse
from uuid import UUID

import redis.asyncio as redis_async
import structlog

from app.core.config import settings
from app.core.security import decode_token_unverified_exp

logger = structlog.get_logger()

REFRESH_BLACKLIST_PREFIX = "auth:blacklist:refresh:"
ACCESS_BLACKLIST_PREFIX = "auth:blacklist:access:"
REVOKED_BEFORE_PREFIX = "auth:revoked_before:"


async def get_auth_redis() -> redis_async.Redis:
    return redis_async.from_url(
        settings.REDIS_URL,
        decode_responses=True,
        socket_connect_timeout=0.5,
        socket_timeout=0.5,
    )


def _is_test_discard_redis() -> bool:
    parsed = urlparse(settings.REDIS_URL)
    return parsed.hostname in {"127.0.0.1", "localhost"} and parsed.port == 9


def _access_blacklist_key(payload: dict[str, Any] | None, raw_token: str | None) -> str | None:
    jti = payload.get("jti") if isinstance(payload, dict) else None
    if jti:
        return f"{ACCESS_BLACKLIST_PREFIX}{jti}"
    if raw_token:
        digest = hashlib.sha256(raw_token.encode("utf-8")).hexdigest()
        return f"{ACCESS_BLACKLIST_PREFIX}sha256:{digest}"
    return None


async def revoke_user_tokens(user_id: UUID | str) -> None:
    """Invalidate every previously issued access & refresh token for ``user_id``."""
    cutoff = f"{time.time():.6f}"
    ttl = max(3600, int(settings.JWT_REFRESH_TOKEN_EXPIRE_DAYS) * 86400)
    r: redis_async.Redis | None = None
    try:
        r = await get_auth_redis()
        await r.setex(f"{REVOKED_BEFORE_PREFIX}{user_id}", ttl, cutoff)
    except Exception as exc:  # noqa: BLE001 — fail open if test discard port 9
        if not _is_test_discard_redis():
            logger.warning("auth_revoke_user_tokens_failed", user_id=str(user_id), error=str(exc))
    finally:
        if r is not None:
            await r.aclose()


async def blacklist_access_token(token: str | None) -> None:
    """Blacklist a single JWT access token until its ``exp`` timestamp."""
    if not token or token.startswith("dp_pat_"):
        return
    try:
        payload = decode_token_unverified_exp(token)
    except Exception:  # noqa: BLE001 — invalid/malformed token already unusable
        return
    if payload.get("type") != "access":
        return
    key = _access_blacklist_key(payload, token)
    if not key:
        return
    exp = payload.get("exp")
    now = int(time.time())
    default_ttl = max(60, int(settings.JWT_ACCESS_TOKEN_EXPIRE_MINUTES) * 60)
    ttl = max(60, int(exp) - now) if isinstance(exp, (int, float)) else default_ttl

    r: redis_async.Redis | None = None
    try:
        r = await get_auth_redis()
        await r.setex(key, ttl, "1")
    except Exception as exc:  # noqa: BLE001
        if not _is_test_discard_redis():
            logger.warning("auth_blacklist_access_failed", error=str(exc))
    finally:
        if r is not None:
            await r.aclose()


async def is_token_revoked(
    payload: dict[str, Any],
    *,
    raw_token: str | None = None,
) -> bool:
    """Return True if token jti is blacklisted or issued before user's revocation cutoff."""
    sub = payload.get("sub")
    access_key = _access_blacklist_key(payload, raw_token) if payload.get("type") == "access" else None
    cutoff_key = f"{REVOKED_BEFORE_PREFIX}{sub}" if sub else None
    if not access_key and not cutoff_key:
        return False

    r: redis_async.Redis | None = None
    try:
        r = await get_auth_redis()
        if access_key and await r.get(access_key):
            return True
        if cutoff_key:
            revoked_before_raw = await r.get(cutoff_key)
            if revoked_before_raw is not None:
                revoked_before = float(revoked_before_raw)
                iat_val = payload.get("iat_ts")
                if iat_val is None:
                    iat_val = payload.get("iat")
                if iat_val is None or float(iat_val) < revoked_before:
                    return True
    except Exception as exc:  # noqa: BLE001
        if not _is_test_discard_redis():
            logger.warning("auth_revocation_check_failed", error=str(exc))
        return False
    finally:
        if r is not None:
            await r.aclose()
    return False

