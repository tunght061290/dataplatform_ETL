"""Auth endpoints: /login, /refresh, /logout."""
from fastapi import APIRouter, Cookie, Depends, Request, Response, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.cookie_auth import clear_auth_cookies, set_auth_cookies
from app.core.database import get_db
from app.core.exceptions import UnauthorizedException
from app.core.request_ip import get_client_ip
from app.middleware.rate_limit import limiter
from app.modules.role_access.service import resolve_effective_roles
from app.repositories.user_repository import UserRepository
from app.schemas.auth import LoginRequest, RefreshRequest, TokenResponse
from app.services.auth_service import AuthService

router = APIRouter(prefix="/auth", tags=["auth"])
bearer = HTTPBearer(auto_error=False)


# [BUG-FIX 2026-05-16] Dùng `get_client_ip` thay vì blindly trust X-Forwarded-For.
# Trước fix: client bất kỳ có thể inject `X-Forwarded-For: 8.8.8.8` để che dấu
# IP thật trong audit log + bypass IP-based throttle. get_client_ip chỉ tin XFF
# khi peer nằm trong `settings.TRUSTED_PROXIES`.
def _client_ip(request: Request) -> str | None:
    return get_client_ip(request)


@router.post("/login", response_model=TokenResponse)
# [P0-2 audit 2026-05-19] Brute-force protection — slowapi key_func dùng peer IP
# (KHÔNG XFF) nên không bypass được bằng header injection. Settings cho phép
# bank tune qua RATE_LIMIT_LOGIN env.
@limiter.limit(settings.RATE_LIMIT_LOGIN)
async def login(
    request: Request,
    response: Response,
    body: LoginRequest,
    db: AsyncSession = Depends(get_db),
):
    # Stash username on state so audit middleware can log AUTH_LOGIN_FAILED
    request.state.audit_login_username = body.username
    repo = UserRepository(db)
    svc = AuthService(repo)
    token_response = await svc.login(body.username, body.password, _client_ip(request))
    # [BUG-FIX 2026-05-18] Stash resolved user on state so AuditMiddleware
    # writes audit_logs.user_id for AUTH_LOGIN success. Without this the
    # login route never touches get_current_user, so user_id stayed NULL —
    # which broke the "filter by user" feature in the Audit UI.
    user = await repo.get_by_username(body.username)
    if user is not None:
        request.state.current_user = user
        # Snapshot identity fields — see note in core.permissions.get_current_user.
        request.state.current_user_id = user.id
        request.state.current_username = user.username
        request.state.current_user_roles = list(user.roles or [])
        # The client keeps this payload as its session identity and does not
        # re-fetch the profile, so a custom role would spend the whole session
        # without the builtin it inherits.
        token_response["user"].effective_roles = await resolve_effective_roles(
            db, user.roles
        )
    # [P0-1 audit 2026-05-19] Set httpOnly cookies cho browser sessions.
    # Body vẫn trả token cho backward compat (PAT/test/non-browser) — FE
    # browser sẽ ignore body tokens và dựa vào cookies.
    set_auth_cookies(
        response,
        token_response["access_token"],
        token_response["refresh_token"],
    )
    return token_response


@router.post("/refresh", response_model=TokenResponse)
async def refresh(
    response: Response,
    body: RefreshRequest | None = None,
    refresh_cookie: str | None = Cookie(
        default=None, alias=settings.AUTH_COOKIE_NAME_REFRESH
    ),
    db: AsyncSession = Depends(get_db),
):
    # [P0-1 audit 2026-05-19] Đọc refresh từ cookie trước (browser path);
    # fallback body cho PAT/test client cũ. Nếu cả 2 đều thiếu → 401.
    token = refresh_cookie or (body.refresh_token if body else None)
    if not token:
        raise UnauthorizedException("Thiếu refresh token")
    svc = AuthService(UserRepository(db))
    token_response = await svc.refresh(token)
    set_auth_cookies(
        response,
        token_response["access_token"],
        token_response["refresh_token"],
    )
    return token_response


@router.post("/logout", status_code=status.HTTP_204_NO_CONTENT)
async def logout(
    request: Request,
    response: Response,
    body: RefreshRequest | None = None,
    refresh_cookie: str | None = Cookie(
        default=None, alias=settings.AUTH_COOKIE_NAME_REFRESH
    ),
    creds: HTTPAuthorizationCredentials | None = Depends(bearer),
    db: AsyncSession = Depends(get_db),
):
    # [fix bảo mật] KHÔNG còn phụ thuộc get_current_user: trước đây nếu access
    # token đã hết hạn (30') trong khi refresh (1 ngày) còn hạn, /logout trả 401
    # TRƯỚC khi blacklist refresh + clear cookie → token KHÔNG bị thu hồi. Logout
    # giờ luôn revoke refresh token đang cầm + xoá cookie (idempotent, an toàn).
    svc = AuthService(UserRepository(db))
    refresh_token = refresh_cookie or (body.refresh_token if body else None)
    access_token = (creds.credentials if creds is not None else None) or request.cookies.get(
        settings.AUTH_COOKIE_NAME_ACCESS
    )
    await svc.logout(refresh_token, None, access_token=access_token)
    clear_auth_cookies(response)
    return None
