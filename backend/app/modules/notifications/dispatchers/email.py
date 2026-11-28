"""Email dispatcher — aiosmtplib SMTP send.

Templates hardcoded in Vietnamese (MVP). Skips gracefully when SMTP_HOST empty.
"""
from __future__ import annotations

import uuid
from email.message import EmailMessage
from html import escape
from urllib.parse import quote

import aiosmtplib
import structlog

from app.core.config import settings

from ..exceptions import DispatchError, PermanentDispatchError
from ..models import Notification
from .base import BaseDispatcher
from .channel_config import resolve_smtp

logger = structlog.get_logger(__name__)


_SEVERITY_LABEL = {
    "info": "Thông tin",
    "warning": "Cảnh báo",
    "error": "Lỗi",
    "critical": "Nghiêm trọng",
}


# [Module9 P0-1 2026-05-19] HTML email XSS — user-controlled fields
# (title / body / resource_name / action_url) phải escape trước khi nhét vào
# template. Tên pipeline / alert do user nhập → có thể chứa `<script>...`.
# URL còn được quote() bảo vệ thuộc tính href.
def _render_html(notification: Notification) -> str:
    sev_html = escape(_SEVERITY_LABEL.get(notification.severity, notification.severity))
    title_html = escape(notification.title)
    body_html = escape(notification.body or "")
    resource_html = (
        f"<p><b>Đối tượng:</b> {escape(notification.resource_name)}</p>"
        if notification.resource_name
        else ""
    )
    action_html = ""
    if notification.action_url:
        url = notification.action_url
        if url.startswith("/"):
            url = settings.APP_BASE_URL.rstrip("/") + url
        # quote(safe=...) preserves the URL grammar while killing quotes/angles
        # that could break out of the href attribute.
        url_safe = quote(url, safe=":/?#[]@!$&'()*+,;=-._~%")
        action_html = (
            f'<p><a href="{url_safe}" style="display:inline-block;padding:8px 16px;'
            f'background:#2563eb;color:#fff;text-decoration:none;'
            f'border-radius:6px;">Xem chi tiết</a></p>'
        )
    return (
        f"<div style='font-family:Arial,sans-serif;max-width:600px;"
        f"margin:0 auto;'>"
        f"<h2 style='color:#111;'>{title_html}</h2>"
        f"<p><b>Mức độ:</b> {sev_html}</p>"
        f"{resource_html}"
        f"<p>{body_html}</p>"
        f"{action_html}"
        f"<hr><p style='color:#888;font-size:12px;'>Data Platform — "
        f"Thông báo tự động</p>"
        f"</div>"
    )


def _scrub_smtp_error(raw: str, extra_secrets: tuple = ()) -> str:
    """Strip SMTP_USER/SMTP_PASSWORD if they leaked into an exception string.

    [2026-05-31] extra_secrets: scrub thêm cred resolve từ DB (có thể khác env).
    """
    out = raw or ""
    for secret in (
        settings.SMTP_PASSWORD,
        settings.SMTP_USER,
        *extra_secrets,
    ):
        if secret:
            out = out.replace(secret, "***")
    return out[:200]


class EmailDispatcher(BaseDispatcher):
    channel = "email"

    async def send(self, notification: Notification, user) -> None:
        # [2026-05-31] Đọc config DB-first (Settings UI) rồi fallback env — xem
        # channel_config.resolve_smtp. Trước đây chỉ đọc env → user cấu hình SMTP
        # trong UI, Test pass nhưng alert thật không gửi.
        cfg = await resolve_smtp(self.db)
        if not cfg.host:
            logger.warning(
                "notif.dispatch.email.skipped_no_smtp",
                notification_id=str(notification.id),
            )
            # [P0 #6 2026-05-25] Missing config not retry-fixable in 30s.
            raise PermanentDispatchError(
                "SMTP not configured", detail={"reason": "SMTP host empty"}
            )
        if not user.email:
            # [P0 #6 2026-05-25] User has no email — won't change on retry.
            raise PermanentDispatchError(
                "User has no email", detail={"user_id": str(user.id)}
            )

        msg = EmailMessage()
        msg["From"] = cfg.from_addr
        msg["To"] = user.email
        msg["Subject"] = f"[{notification.severity.upper()}] {notification.title}"
        msg.set_content(notification.body or notification.title)
        msg.add_alternative(_render_html(notification), subtype="html")

        try:
            await aiosmtplib.send(
                msg,
                hostname=cfg.host,
                port=cfg.port,
                username=cfg.user or None,
                password=cfg.password or None,
                start_tls=cfg.use_tls,
                timeout=10.0,
            )
        except aiosmtplib.SMTPAuthenticationError as e:
            # [Module9 P0-2 2026-05-19] SMTPAuthenticationError có thể echo
            # "5.7.8 ... user=..." — KHÔNG log response body, chỉ log error_id +
            # status code để admin tra cứu.
            # [P0 #6 2026-05-25] Auth failure = Permanent — rotating creds is
            # an ops task, not a 30s retry. Burning SMTP quota retrying does
            # nothing but trigger relay rate limits.
            error_id = uuid.uuid4().hex[:8]
            logger.warning(
                "notif.dispatch.email.auth_failed",
                notification_id=str(notification.id),
                error_id=error_id,
                code=getattr(e, "code", None),
            )
            raise PermanentDispatchError(
                f"SMTP authentication failed (error_id={error_id})"
            ) from e
        except aiosmtplib.SMTPRecipientsRefused as e:
            # [P0 #6 2026-05-25] Recipient rejection (5xx user-not-found,
            # banned domain, mailbox full) — won't fix in 30s.
            error_id = uuid.uuid4().hex[:8]
            logger.warning(
                "notif.dispatch.email.recipient_refused",
                notification_id=str(notification.id),
                error_id=error_id,
                to=user.email,
            )
            raise PermanentDispatchError(
                f"SMTP recipient refused (error_id={error_id})"
            ) from e
        except Exception as e:
            # [Module9 P0-2 2026-05-19] str(e) thường KHÔNG chứa credentials
            # nhưng defensive scrub SMTP_USER/SMTP_PASSWORD trước khi log.
            # Surface chỉ trả error_id, full body ở structlog cho ELK.
            error_id = uuid.uuid4().hex[:8]
            scrubbed = _scrub_smtp_error(
                str(e), extra_secrets=(cfg.password, cfg.user)
            )
            logger.warning(
                "notif.dispatch.email.failed",
                notification_id=str(notification.id),
                error_id=error_id,
                error=scrubbed,
            )
            raise DispatchError(
                f"SMTP send failed (error_id={error_id})"
            ) from e

        logger.info(
            "notif.dispatch.email.sent",
            notification_id=str(notification.id),
            to=user.email,
        )
