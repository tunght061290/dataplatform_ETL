"""Auth cookie helpers — P0-1 audit 2026-05-19 (httpOnly migration).

Browser sessions store JWT in httpOnly cookies thay vì localStorage để chặn
JavaScript đọc token khi bị XSS. PAT (Bearer header) vẫn được hỗ trợ cho
non-browser clients qua get_current_user.

3 cookies set bởi /auth/login, /auth/refresh, /auth/ldap/login:
- {AUTH_COOKIE_NAME_ACCESS}  — JWT access token (path=/)
- {AUTH_COOKIE_NAME_REFRESH} — JWT refresh token (path=/api/v1/auth)
                                 path narrow để cookie không leak ra các API
                                 khác — chỉ /auth/refresh + /auth/logout đọc.

Clear bởi /auth/logout (set max_age=0).
"""
from __future__ import annotations

from fastapi import Response

from app.core.config import settings

# Path scope cho refresh cookie — narrow để không lộ refresh token cho mỗi API call.
_REFRESH_COOKIE_PATH = "/api/v1/auth"


def set_auth_cookies(response: Response, access_token: str, refresh_token: str) -> None:
    """Set 2 httpOnly cookies trên response. TTL match JWT settings."""
    # Token responses and their embedded user profile are account-specific.
    # A sequential login in the same browser must never reuse a cached body.
    response.headers["Cache-Control"] = "no-store, private"
    response.headers["Vary"] = "Cookie, Authorization"
    access_max_age = settings.JWT_ACCESS_TOKEN_EXPIRE_MINUTES * 60
    refresh_max_age = settings.JWT_REFRESH_TOKEN_EXPIRE_DAYS * 24 * 3600

    common: dict = {
        "httponly": True,
        "secure": settings.AUTH_COOKIE_SECURE,
        "samesite": settings.AUTH_COOKIE_SAMESITE,
    }
    if settings.AUTH_COOKIE_DOMAIN:
        common["domain"] = settings.AUTH_COOKIE_DOMAIN

    response.set_cookie(
        key=settings.AUTH_COOKIE_NAME_ACCESS,
        value=access_token,
        max_age=access_max_age,
        path="/",
        **common,
    )
    response.set_cookie(
        key=settings.AUTH_COOKIE_NAME_REFRESH,
        value=refresh_token,
        max_age=refresh_max_age,
        path=_REFRESH_COOKIE_PATH,
        **common,
    )


def clear_auth_cookies(response: Response) -> None:
    """Clear cả 2 auth cookies (logout). delete_cookie tự set max_age=0."""
    response.headers["Cache-Control"] = "no-store, private"
    response.headers["Vary"] = "Cookie, Authorization"
    domain = settings.AUTH_COOKIE_DOMAIN or None
    response.delete_cookie(
        key=settings.AUTH_COOKIE_NAME_ACCESS,
        path="/",
        domain=domain,
    )
    response.delete_cookie(
        key=settings.AUTH_COOKIE_NAME_REFRESH,
        path=_REFRESH_COOKIE_PATH,
        domain=domain,
    )
