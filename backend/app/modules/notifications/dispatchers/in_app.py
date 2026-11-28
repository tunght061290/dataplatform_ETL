"""InApp dispatcher — push a WS ping after the row is persisted.

The act of persisting the `Notification` row IS the in_app delivery; this
dispatcher fires a lightweight WS event so connected clients refresh
without waiting for the 30s polling fallback (P6, 2026-05-16).
"""
from __future__ import annotations

import structlog

from ..models import Notification
from ..ws_manager import get_ws_manager
from .base import BaseDispatcher

logger = structlog.get_logger(__name__)


class InAppDispatcher(BaseDispatcher):
    channel = "in_app"

    async def send(self, notification: Notification, user) -> None:
        logger.debug(
            "notif.dispatch.in_app",
            notification_id=str(notification.id),
            user_id=str(notification.user_id),
        )
        # Fire-and-forget WS ping. Polling in `useInbox` is the safety net
        # if no socket is connected, so we don't propagate failures.
        try:
            await get_ws_manager().push(
                notification.user_id,
                {
                    "type": "notification.created",
                    "id": str(notification.id),
                    "event_type": notification.event_type,
                    "severity": notification.severity,
                    "title": notification.title,
                },
            )
        except Exception as exc:
            logger.warning("notif.ws.push.failed",
                            notification_id=str(notification.id),
                            error=str(exc))
