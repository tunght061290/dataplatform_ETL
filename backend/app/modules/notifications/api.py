"""FastAPI routes /api/v1/notifications/* — Sprint F1.

User endpoints (any authenticated user):
  GET    /notifications/inbox            — paginated list
  POST   /notifications/{id}/read        — mark one as read
  POST   /notifications/read-all         — mark all as read
  DELETE /notifications/{id}             — dismiss
  GET    /notifications/subscription     — get my prefs
  PATCH  /notifications/subscription     — update my prefs
  POST   /notifications/telegram/request-verify
  POST   /notifications/telegram/verify
  POST   /notifications/watch            — watch a resource
  DELETE /notifications/watch/{rt}/{rid} — unwatch a resource
  POST   /notifications/mute             — mute a resource
  DELETE /notifications/mute/{rt}/{rid}  — unmute a resource

Admin endpoints (require admin role):
  GET   /notifications/admin/matrix
  PATCH /notifications/admin/matrix/{row_id}
  POST  /notifications/admin/matrix/bulk
"""
from __future__ import annotations

from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request, WebSocket, WebSocketDisconnect
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.database import AsyncSessionLocal, get_db
from app.core.permissions import get_current_user, require_roles
from app.core.security import JWTError, decode_token
from app.middleware.rate_limit import limiter
from app.models.user import User

from .dispatchers.channel_config import channels_ready
from .schemas import (
    ChannelStatusOut,
    InboxResponse,
    MatrixBulkUpdate,
    MatrixRowOut,
    MatrixRowUpdate,
    NotificationOut,
    SubscriptionOut,
    SubscriptionUpdate,
    VerifyTelegramResult,
    WatchEntry,
)
from .service import NotificationService
from .ws_manager import get_ws_manager

router = APIRouter(prefix="/notifications", tags=["notifications"])


# ── WebSocket inbox (P6) ────────────────────────────────────────────────


@router.websocket("/ws")
async def notifications_ws(
    ws: WebSocket,
    token: str | None = Query(None),
):
    """Real-time inbox channel.

    Auth: JWT access token read from the httpOnly cookie
    `settings.AUTH_COOKIE_NAME_ACCESS` (default `dp_access`). Browsers
    automatically attach same-origin cookies on the WebSocket handshake,
    so no JS read of the token is needed (post httpOnly migration —
    Module 1 P0-1 audit 2026-05-19).

    `token` query param is kept as a fallback ONLY for non-browser clients
    (server-side tests / future PAT-driven integrations). When both are
    present, the cookie wins. The token is opaque — we never log it.

    Lifecycle: server pushes JSON messages of shape
    `{type: "notification.created", id, event_type, severity, title}` whenever
    a new in-app row is dispatched for the connected user. Client should
    use this only as a refresh trigger; full message bodies still come from
    `/notifications/inbox` so we don't have to keep WS payloads in sync with
    schema changes.
    """
    # [M9 P0-A deep re-audit 2026-05-19] CSWSH defence: enforce Origin
    # allow-list against settings.cors_origins_list. Browsers send Origin
    # on the WS handshake; non-browser clients (tests, PAT integrations)
    # send no Origin header and are allowed through, but they still need a
    # valid token below. Reject on mismatch with WS code 4403 (forbidden).
    origin = ws.headers.get("origin")
    if origin and origin not in settings.cors_origins_list:
        await ws.close(code=4403)
        return

    # [P0-1 re-audit 2026-05-19] Read cookie first; query param is fallback.
    auth_token = ws.cookies.get(settings.AUTH_COOKIE_NAME_ACCESS) or token
    if not auth_token:
        await ws.close(code=4401)
        return
    try:
        payload = decode_token(auth_token)
        if payload.get("type") != "access":
            await ws.close(code=4401)
            return
        sub = payload.get("sub")
        if not sub:
            await ws.close(code=4401)
            return
        user_id = UUID(sub)
    except (JWTError, ValueError, TypeError):
        await ws.close(code=4401)
        return

    # Sanity-check the user is still active. We do NOT keep the session
    # open for the lifetime of the socket — just verify once at handshake.
    async with AsyncSessionLocal() as db:
        user_row = (await db.execute(
            select(User).where(User.id == user_id),
        )).scalar_one_or_none()
        if not user_row or not user_row.is_active:
            await ws.close(code=4401)
            return

    await ws.accept()
    mgr = get_ws_manager()
    await mgr.connect(user_id, ws)
    try:
        while True:
            # Ignore client payloads — the channel is server-push only.
            # `receive_text` raises WebSocketDisconnect on close, which we
            # treat as the only normal exit path.
            await ws.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        await mgr.disconnect(user_id, ws)


# ── Inbox ────────────────────────────────────────────────────────────────


@router.get("/inbox", response_model=InboxResponse)
async def get_inbox(
    unread_only: bool = False,
    event_type: str | None = None,
    severity: str | None = None,
    page: int = Query(1, ge=1),
    size: int = Query(20, ge=1, le=100),
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    svc = NotificationService(db)
    total, unread, rows = await svc.list_inbox(
        user.id,
        unread_only=unread_only,
        event_type=event_type,
        severity=severity,
        page=page,
        size=size,
    )
    return InboxResponse(
        total=total,
        unread=unread,
        page=page,
        size=size,
        data=[NotificationOut.model_validate(r) for r in rows],
    )


@router.post("/{notification_id}/read", status_code=204)
async def mark_read(
    notification_id: UUID,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    svc = NotificationService(db)
    await svc.mark_read(user.id, notification_id)


@router.post("/read-all")
async def mark_all_read(
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    svc = NotificationService(db)
    updated = await svc.mark_all_read(user.id)
    return {"updated": updated}


@router.delete("/{notification_id}", status_code=204)
async def dismiss(
    notification_id: UUID,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    svc = NotificationService(db)
    await svc.dismiss(user.id, notification_id)


# ── Subscription ─────────────────────────────────────────────────────────


@router.get("/subscription", response_model=SubscriptionOut)
async def get_subscription(
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    svc = NotificationService(db)
    return await svc.get_subscription(user.id)


@router.get("/channels", response_model=ChannelStatusOut)
async def get_channel_status(
    db: AsyncSession = Depends(get_db),
    _: User = Depends(get_current_user),
):
    """Whether the platform can send email / Telegram at all, so the settings
    page can say which channels will actually reach the user."""
    ready = await channels_ready(db)
    return ChannelStatusOut(email=ready["email"], telegram=ready["telegram"])


@router.patch("/subscription", response_model=SubscriptionOut)
async def update_subscription(
    payload: SubscriptionUpdate,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    svc = NotificationService(db)
    return await svc.update_subscription(user.id, payload)


# [Module9 P0-5 2026-05-19] Rate limit verify endpoints — without this an
# attacker có thể spam request-verify (flood Telegram API → bot bị rate-limit
# toàn org) hoặc brute-force 6-digit code (1M combos). slowapi key_func dùng
# peer IP, không bypass được bằng XFF header injection.
@router.post("/telegram/request-verify")
@limiter.limit("5/minute")
async def request_telegram_verify(
    request: Request,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    svc = NotificationService(db)
    await svc.request_telegram_verify(user.id)
    # Code is not returned to client — must come via Telegram.
    return {"sent": True}


@router.post("/telegram/verify", response_model=VerifyTelegramResult)
@limiter.limit("10/minute")
async def verify_telegram(
    request: Request,
    payload: dict,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    code = str(payload.get("code", "")).strip()
    svc = NotificationService(db)
    ok, err = await svc.verify_telegram(user.id, code)
    return VerifyTelegramResult(verified=ok, error=err)


# ── Watch / Mute ─────────────────────────────────────────────────────────


@router.post("/watch", response_model=SubscriptionOut)
async def watch(
    entry: WatchEntry,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    svc = NotificationService(db)
    return await svc.watch_resource(user.id, entry)


@router.delete("/watch/{resource_type}/{resource_id:path}", response_model=SubscriptionOut)
async def unwatch(
    resource_type: str,
    resource_id: str,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    # Path-based to dodge axios/proxy DELETE-body quirks (422 in earlier
    # iterations). resource_id is `:path` so OM-style FQNs with dots/slashes
    # survive the round-trip.
    svc = NotificationService(db)
    return await svc.unwatch_resource(user.id, resource_type, resource_id)


@router.post("/mute", response_model=SubscriptionOut)
async def mute(
    entry: WatchEntry,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    svc = NotificationService(db)
    return await svc.mute_resource(user.id, entry)


@router.delete("/mute/{resource_type}/{resource_id:path}", response_model=SubscriptionOut)
async def unmute(
    resource_type: str,
    resource_id: str,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    svc = NotificationService(db)
    return await svc.unmute_resource(user.id, resource_type, resource_id)


# ── Admin: Subscription Matrix ───────────────────────────────────────────


@router.get(
    "/admin/matrix",
    response_model=list[MatrixRowOut],
    dependencies=[Depends(require_roles("admin"))],
)
async def list_matrix(
    db: AsyncSession = Depends(get_db),
    _: User = Depends(get_current_user),
):
    svc = NotificationService(db)
    return await svc.list_matrix()


@router.patch(
    "/admin/matrix/{row_id}",
    response_model=MatrixRowOut,
    dependencies=[Depends(require_roles("admin"))],
)
async def update_matrix_row(
    row_id: UUID,
    payload: MatrixRowUpdate,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    svc = NotificationService(db)
    return await svc.update_matrix_row(row_id, payload, user.id)


@router.post(
    "/admin/matrix/bulk",
    response_model=list[MatrixRowOut],
    dependencies=[Depends(require_roles("admin"))],
)
async def bulk_update_matrix(
    payload: MatrixBulkUpdate,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    svc = NotificationService(db)
    return await svc.bulk_update_matrix(payload.rows, user.id)


# [P0 #6 2026-05-25] Replay failed notification dispatches.
#
# Customer ops workflow:
#   1. Outage: bot token revoked / SMTP creds rotated / chat blocked.
#      Dispatch retry loop tags channels_failed (Permanent errors no
#      longer waste 3× retries).
#   2. Ops fixes credentials in Settings UI.
#   3. Ops calls this endpoint with since_hours covering the outage
#      window — every still-failed channel is re-dispatched, with the
#      same retry-with-classify path used for fresh sends.
# Idempotent: already-dispatched channels are skipped, so calling this
# multiple times is safe.
@router.post(
    "/admin/replay-failed",
    dependencies=[Depends(require_roles("admin"))],
)
async def admin_replay_failed(
    since_hours: int = Query(24, ge=1, le=168, description="Look-back window"),
    limit: int = Query(200, ge=1, le=1000, description="Max notifications to replay"),
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
) -> dict[str, int]:
    """Re-dispatch notifications with channels_failed in the last N hours.

    Returns {"scanned", "retried", "ok", "still_failed"}.
    """
    svc = NotificationService(db)
    return await svc.replay_failed_dispatches(
        since_hours=since_hours, limit=limit
    )
