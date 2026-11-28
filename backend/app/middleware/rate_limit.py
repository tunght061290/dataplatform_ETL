"""SlowAPI rate limiter — global 100/min, AI 10/min (theo settings).

Usage:
    from app.middleware.rate_limit import limiter

    @router.post("/something")
    @limiter.limit(settings.RATE_LIMIT_DEFAULT)
    async def endpoint(request: Request, ...):
        ...
"""
import time

from slowapi import Limiter
from slowapi.errors import RateLimitExceeded
from slowapi.util import get_remote_address
from starlette.requests import Request
from starlette.responses import JSONResponse

from app.core.config import settings

limiter = Limiter(
    key_func=get_remote_address,
    default_limits=[settings.RATE_LIMIT_DEFAULT],
)


def _format_retry_after_vi(seconds: int) -> str:
    """Format seconds → 'X giây' / 'X phút Y giây' / 'X phút'."""
    if seconds < 60:
        return f"{seconds} giây"
    minutes, secs = divmod(seconds, 60)
    if secs == 0:
        return f"{minutes} phút"
    return f"{minutes} phút {secs} giây"


def _compute_retry_after(request: Request, exc: RateLimitExceeded) -> int:
    """Best-effort: precise via storage window stats, fallback via parsing limit string."""
    # Path 1 — slowapi 0.1.x sets request.state.view_rate_limit before raising.
    view_limit = getattr(request.state, "view_rate_limit", None)
    if view_limit:
        try:
            limit_obj, identifiers = view_limit[0], view_limit[1:]
            reset_at, _remaining = limiter.limiter.get_window_stats(
                limit_obj, *identifiers
            )
            return max(1, int(reset_at - time.time()))
        except Exception:
            pass
    # Path 2 — parse "5 per 1 minute" / "10 per 2 seconds" from exc.detail.
    detail = str(exc.detail or "").lower()
    parts = detail.split()
    try:
        n = int(parts[-2])
        unit = parts[-1].rstrip("s")
        multiplier = {"second": 1, "minute": 60, "hour": 3600, "day": 86400}.get(unit, 60)
        return max(1, n * multiplier)
    except (ValueError, IndexError):
        return 60


async def rate_limit_exceeded_handler(
    request: Request, exc: RateLimitExceeded
) -> JSONResponse:
    retry_after = _compute_retry_after(request, exc)
    pretty = _format_retry_after_vi(retry_after)
    return JSONResponse(
        status_code=429,
        headers={"Retry-After": str(retry_after)},
        content={
            "error": {
                "code": "rate_limit_exceeded",
                "message": f"Bạn đã vượt quá giới hạn request. Thử lại sau {pretty}.",
                "detail": {
                    "limit": str(exc.detail),
                    "retry_after_seconds": retry_after,
                },
            }
        },
    )
