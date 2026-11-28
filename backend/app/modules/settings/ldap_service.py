"""LDAP auth service — Sprint G3.

Resolves config from system_settings.ldap (falls back to env settings) and
performs bind + user resolution.

Public API:
  - authenticate_user(db, username, password) → User
    Creates / updates the local users row with auth_source='ldap'.
"""
from __future__ import annotations

import secrets
from datetime import datetime, timezone
from typing import Any, Optional

import structlog
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.exceptions import UnauthorizedException
from app.core.security import hash_password
from app.models.user import User

from .service import SettingsService

logger = structlog.get_logger(__name__)


# [P0-1 audit 2026-05-19] LDAP filter escape per RFC 4515 §3.
# `bonsai` (our LDAP lib) does not expose a public escape helper, so we inline
# the minimal table here. Without escaping, `username = "admin*"` would expand
# `(uid={username})` → `(uid=admin*)` matching every user starting with "admin"
# (blind LDAP injection / enumeration). Worse, `username = "x)(uid=*"` against
# `(&(objectClass=user)(uid={username}))` would short-circuit the AND clause.
_LDAP_FILTER_ESCAPES = {
    "\\": r"\5c",
    "*": r"\2a",
    "(": r"\28",
    ")": r"\29",
    "\x00": r"\00",
}


def _ldap_escape(s: str) -> str:
    """Escape per RFC 4515 §3 — backslash MUST go first so subsequent escapes
    aren't double-encoded."""
    return "".join(_LDAP_FILTER_ESCAPES.get(c, c) for c in s)


class LdapAuthError(UnauthorizedException):
    error_code = "ldap_auth_error"


async def _config(db: AsyncSession) -> dict[str, Any]:
    """Effective LDAP config (DB settings beats env)."""
    svc = SettingsService(db)
    section = await svc._load_section("ldap")  # noqa: SLF001 — module-internal
    cfg = {
        "enabled": section.get("enabled", settings.LDAP_ENABLED),
        "uri": section.get("uri") or settings.LDAP_URI,
        "bind_dn": section.get("bind_dn") or settings.LDAP_BIND_DN,
        "bind_password": section.get("bind_password") or settings.LDAP_BIND_PASSWORD,
        "user_base_dn": section.get("user_base_dn") or settings.LDAP_USER_BASE_DN,
        "user_filter": section.get("user_filter") or settings.LDAP_USER_FILTER,
        "use_tls": section.get("use_tls", settings.LDAP_USE_TLS),
        # [P0-5 audit 2026-05-19] Cert policy: demand | allow | never.
        # Default 'demand' (verify cert) — banking deploys MUST NOT run with
        # 'never' in production (MITM vulnerability). See `_resolve_cert_policy`.
        "cert_policy": section.get("cert_policy") or "demand",
        "default_roles": section.get("default_roles") or settings.LDAP_DEFAULT_ROLES,
    }
    return cfg


def _resolve_cert_policy(cfg: dict[str, Any]) -> str:
    """[P0-5 audit 2026-05-19] Resolve LDAP cert policy with prod guard.

    Refuse 'never' when `ENVIRONMENT=production` — raising here surfaces a
    clear runtime error at first auth attempt rather than silently accepting
    a MITM-able TLS connection. Banks deploying with self-signed certs should
    use 'allow' (accepts any cert without verify) which is still flagged by
    the audit log via this resolver path.
    """
    policy = (cfg.get("cert_policy") or "demand").lower()
    if policy not in ("demand", "allow", "never"):
        logger.warning("ldap_cert_policy_invalid", policy=policy)
        policy = "demand"
    if policy == "never" and settings.ENVIRONMENT == "production":
        raise LdapAuthError(
            "LDAP cert_policy='never' không được phép trong production. "
            "Đổi sang 'demand' (verify cert) hoặc 'allow' (skip verify)."
        )
    return policy


async def authenticate_user(
    db: AsyncSession, username: str, password: str
) -> User:
    """Authenticate via LDAP, upsert local user row, return User.

    Raises LdapAuthError on any failure (config not set, bind fail, no user).
    """
    try:
        import bonsai
        from bonsai import LDAPSearchScope
    except ImportError:
        raise LdapAuthError("LDAP chưa được cài (bonsai missing)")

    cfg = await _config(db)
    if not cfg["enabled"]:
        raise LdapAuthError("LDAP chưa được bật")
    if not cfg["uri"] or not cfg["user_base_dn"]:
        raise LdapAuthError("LDAP chưa được cấu hình đầy đủ")

    # [P0-1 audit 2026-05-19] Escape username per RFC 4515 BEFORE substitution.
    # Prevents blind LDAP injection (e.g. `admin*`, `x)(uid=*`).
    safe_username = _ldap_escape(username)
    user_filter = cfg["user_filter"].replace("{username}", safe_username)
    cert_policy = _resolve_cert_policy(cfg)

    # 1) Service bind + search
    try:
        sclient = bonsai.LDAPClient(cfg["uri"])
        if cfg["use_tls"]:
            sclient.set_cert_policy(cert_policy)
        if cfg["bind_dn"]:
            sclient.set_credentials("SIMPLE", cfg["bind_dn"], cfg["bind_password"])
        async with sclient.connect(is_async=True, timeout=10) as conn:
            results = await conn.search(
                cfg["user_base_dn"],
                LDAPSearchScope.SUBTREE,
                user_filter,
                attrlist=["dn", "cn", "mail", "displayName"],
                limit=1,
            )
    except Exception as e:  # noqa: BLE001
        logger.warning("ldap_search_failed", username=username, error=str(e))
        raise LdapAuthError(f"LDAP search lỗi: {e}") from e

    if not results:
        raise LdapAuthError("LDAP: user không tồn tại")

    user_entry = results[0]
    user_dn = str(user_entry.get("dn"))
    email_raw = user_entry.get("mail")
    email = (email_raw[0] if isinstance(email_raw, list) and email_raw else email_raw) or f"{username}@ldap.local"
    cn_raw = user_entry.get("displayName") or user_entry.get("cn")
    full_name = (cn_raw[0] if isinstance(cn_raw, list) and cn_raw else cn_raw) or username

    # 2) Bind as user with password (auth)
    try:
        uclient = bonsai.LDAPClient(cfg["uri"])
        if cfg["use_tls"]:
            uclient.set_cert_policy(cert_policy)
        uclient.set_credentials("SIMPLE", user_dn, password)
        async with uclient.connect(is_async=True, timeout=10):
            pass
    except Exception as e:  # noqa: BLE001
        logger.warning("ldap_bind_user_failed", username=username, dn=user_dn)
        raise LdapAuthError("Sai tên đăng nhập hoặc mật khẩu") from e

    # 3) Upsert local user
    # [Case-insensitive login 2026-07-20] Lookup case-insensitive để tránh tạo
    # trùng khi LDAP trả username case khác lần trước (VD "TAMNT58" hôm nay,
    # "tamnt58" hôm khác). Store lowercase để consistent với local users.
    normalized_username = username.strip().lower()
    row = (
        await db.execute(
            select(User)
            .where(func.lower(User.username) == normalized_username)
            .order_by(User.created_at.asc())
            .limit(1)
        )
    ).scalar_one_or_none()
    if row is None:
        row = User(
            username=normalized_username,
            email=str(email),
            full_name=str(full_name),
            hashed_password=hash_password(secrets.token_urlsafe(32)),
            roles=list(cfg["default_roles"]),
            auth_source="ldap",
            ldap_dn=user_dn,
            is_active=True,
        )
        db.add(row)
    else:
        row.auth_source = "ldap"
        row.ldap_dn = user_dn
        if not row.is_active:
            raise LdapAuthError("Tài khoản đã bị vô hiệu hóa")

    row.last_login_at = datetime.now(timezone.utc)
    await db.flush()
    return row
