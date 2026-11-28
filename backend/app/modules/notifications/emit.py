"""Fire-and-forget event emitter.

For code paths that don't have an AsyncSession in scope (orchestration assets,
background workers, etc), use `emit_event_standalone` which opens a short-lived
session.

For code paths that already have a session, use `emit_event(session, event)`
to participate in the existing transaction.
"""
from __future__ import annotations

import structlog
from sqlalchemy.ext.asyncio import AsyncSession

from .schemas import NotificationEvent
from .service import NotificationService

logger = structlog.get_logger(__name__)


async def emit_event(session: AsyncSession, event: NotificationEvent) -> None:
    """Dispatch within the caller's session. Suppresses errors."""
    try:
        svc = NotificationService(session)
        await svc.dispatch(event)
    except Exception as exc:
        logger.warning(
            "notif.emit.failed",
            event_type=event.event_type,
            error=str(exc),
        )


async def emit_event_standalone(event: NotificationEvent) -> None:
    """Open a fresh session, dispatch, close. Suppresses errors."""
    from app.core.database import AsyncSessionLocal

    try:
        async with AsyncSessionLocal() as session:
            svc = NotificationService(session)
            await svc.dispatch(event)
    except Exception as exc:
        logger.warning(
            "notif.emit_standalone.failed",
            event_type=event.event_type,
            error=str(exc),
        )
