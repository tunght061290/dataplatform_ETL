"""Telegram dispatcher — Bot API via httpx.

Skips gracefully when TELEGRAM_BOT_TOKEN empty. Requires user's subscription
to have telegram_chat_id + telegram_verified = True (resolver enforces).
"""
from __future__ import annotations

import uuid

import httpx
import structlog
from sqlalchemy import select

from app.core.config import settings

from ..exceptions import DispatchError, PermanentDispatchError
from ..models import Notification, NotificationSubscription
from .base import BaseDispatcher
from .channel_config import resolve_telegram

logger = structlog.get_logger(__name__)


def _scrub_telegram(raw: str, extra_token: str = "") -> str:
    """Strip TELEGRAM_BOT_TOKEN from any string that may echo it back.

    [2026-05-31] extra_token: scrub thêm token resolve từ DB (có thể khác env).
    """
    out = raw or ""
    for token in (settings.TELEGRAM_BOT_TOKEN, extra_token):
        if token:
            out = out.replace(token, "***")
    return out[:200]


_SEVERITY_EMOJI = {
    "info": "ℹ️",
    "warning": "⚠️",
    "error": "❌",
    "critical": "🔥",
}

# [M9-M7 pre-tag round 3 / fix 2026-05-31] Escape MarkdownV2 special chars in
# user-generated text to prevent injection (bold/italic/link syntax). Telegram
# MarkdownV2 special chars: _ * [ ] ( ) ~ ` > # + - = | { } . !
# ⚠️ Bộ ký tự này LÀ của MarkdownV2 (V1 chỉ có _ * [ `). Trước đây gửi với
# parse_mode="Markdown" (V1) → V1 không coi . - ( ) ! = là special nên dấu
# escape `\` hiện literal trong tin (vd "dim\_cards", "đạt\."). Phải gửi
# parse_mode="MarkdownV2" để khớp với escaping này.
import re as _re

_MD_ESCAPE_RE = _re.compile(r"([_*\[\]()~`>#+\-=|{}.!\\])")


def _escape_md(text: str) -> str:
    """Escape Telegram MarkdownV2 special characters in user-generated text."""
    return _MD_ESCAPE_RE.sub(r"\\\1", text)


def _escape_md_url(url: str) -> str:
    """MarkdownV2 link destination chỉ cần escape `)` và `\\` (KHÔNG escape
    toàn bộ — sẽ làm hỏng URL như `?a=b.c`)."""
    return url.replace("\\", "\\\\").replace(")", "\\)")


def _render_text(notification: Notification) -> str:
    emoji = _SEVERITY_EMOJI.get(notification.severity, "•")
    # Title is always system-generated — escape anyway for defense-in-depth
    lines = [f"{emoji} *{_escape_md(notification.title)}*"]
    if notification.resource_name:
        lines.append(f"_{_escape_md(notification.resource_name)}_")
    if notification.body:
        lines.append("")
        lines.append(_escape_md(notification.body))
    if notification.action_url:
        url = notification.action_url
        if url.startswith("/"):
            url = settings.APP_BASE_URL.rstrip("/") + url
        lines.append("")
        lines.append(f"[Xem chi tiết]({_escape_md_url(url)})")
    return "\n".join(lines)


class TelegramDispatcher(BaseDispatcher):
    channel = "telegram"

    async def send(self, notification: Notification, user) -> None:
        # [2026-05-31] DB-first config (Settings UI) → fallback env. Trước đây chỉ
        # đọc env nên token cấu hình trong UI không được dùng khi gửi thật.
        cfg = await resolve_telegram(self.db)
        if not cfg.bot_token:
            logger.warning(
                "notif.dispatch.telegram.skipped_no_token",
                notification_id=str(notification.id),
            )
            # [P0 #6 2026-05-25] Missing token won't fix in 30s — Permanent.
            raise PermanentDispatchError(
                "Telegram bot not configured",
                detail={"reason": "bot_token empty"},
            )

        sub = (
            await self.db.execute(
                select(NotificationSubscription).where(
                    NotificationSubscription.user_id == user.id
                )
            )
        ).scalar_one_or_none()

        if not sub or not sub.telegram_chat_id or not sub.telegram_verified:
            # [P0 #6 2026-05-25] User hasn't verified — won't change on retry.
            raise PermanentDispatchError(
                "Telegram not verified for user",
                detail={"user_id": str(user.id)},
            )

        url = f"{cfg.api_base}/bot{cfg.bot_token}/sendMessage"
        payload = {
            "chat_id": sub.telegram_chat_id,
            "text": _render_text(notification),
            "parse_mode": "MarkdownV2",
            "disable_web_page_preview": True,
        }

        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                resp = await client.post(url, json=payload)
            if resp.status_code != 200 or not resp.json().get("ok"):
                # [Module9 P0-3 2026-05-19] Telegram API có thể echo bot token
                # khi 400 Bad Request với malformed request → KHÔNG log raw
                # resp.text. Scrub token, log via structlog với error_id;
                # caller chỉ thấy error_id + status code (không thấy body).
                error_id = uuid.uuid4().hex[:8]
                scrubbed = _scrub_telegram(resp.text or "", extra_token=cfg.bot_token)
                logger.warning(
                    "notif.dispatch.telegram.api_error",
                    notification_id=str(notification.id),
                    error_id=error_id,
                    status=resp.status_code,
                    body=scrubbed,
                )
                # [P0 #6 2026-05-25] Classify Bot API failures:
                #   400 = malformed (bad chat_id / markdown error) → Permanent
                #   401 = revoked token                            → Permanent
                #   403 = bot blocked by user / kicked from group  → Permanent
                #   404 = chat_id not found                        → Permanent
                #   429 = rate limit (retry after delay)           → transient
                #   5xx = Telegram side issue                      → transient
                if resp.status_code in (400, 401, 403, 404):
                    raise PermanentDispatchError(
                        f"Telegram API permanent error: status={resp.status_code} "
                        f"(error_id={error_id})"
                    )
                raise DispatchError(
                    f"Telegram API error: status={resp.status_code} "
                    f"(error_id={error_id})"
                )
        except DispatchError:
            raise
        except Exception as e:
            error_id = uuid.uuid4().hex[:8]
            scrubbed = _scrub_telegram(str(e), extra_token=cfg.bot_token)
            logger.warning(
                "notif.dispatch.telegram.failed",
                notification_id=str(notification.id),
                error_id=error_id,
                error=scrubbed,
            )
            raise DispatchError(
                f"Telegram send failed (error_id={error_id})"
            ) from e

        logger.info(
            "notif.dispatch.telegram.sent",
            notification_id=str(notification.id),
            chat_id=sub.telegram_chat_id,
        )
