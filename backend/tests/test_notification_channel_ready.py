"""A channel with no server configured is left out of dispatch.

Before 2026-12-02 every warning+ event tried email on a stack without SMTP:
one failure, one error log and one NOTIFICATION_DISPATCH_FAILED audit row per
notification, and the admin replay retried them forever.
"""
from __future__ import annotations

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.user import User
from app.modules.notifications import service as notif_service
from app.modules.notifications.schemas import NotificationEvent
from app.modules.notifications.service import NotificationService


def _event() -> NotificationEvent:
    return NotificationEvent(
        event_type="PIPELINE_FAILED",
        severity="error",
        resource_type="pipeline",
        resource_id="p1",
        title="Pipeline lỗi",
    )


@pytest.mark.asyncio
async def test_unconfigured_channels_are_not_attempted(
    db_session: AsyncSession, admin_user: User, monkeypatch
):
    attempted: list[str] = []

    async def fake_ready(_db):
        return {"in_app": True, "email": False, "telegram": False}

    async def fake_resolve(_event):
        return [(admin_user.id, ["in_app", "email", "telegram"])]

    async def fake_dispatch(self, notification, user, channel):
        attempted.append(channel)
        return True

    async def no_operational(*_args, **_kwargs):
        return None

    monkeypatch.setattr(notif_service, "channels_ready", fake_ready)
    monkeypatch.setattr(NotificationService, "_dispatch_with_retry", fake_dispatch)
    monkeypatch.setattr(
        "app.modules.notifications.operational.dispatch_operational_event",
        no_operational,
    )
    svc = NotificationService(db_session)
    monkeypatch.setattr(svc.resolver, "resolve", fake_resolve)

    ids = await svc.dispatch(_event())

    assert len(ids) == 1
    assert attempted == ["in_app"]
    from app.modules.notifications.models import Notification

    row = await db_session.get(Notification, ids[0])
    assert row.channels_requested == ["in_app"]
    assert row.channels_dispatched == ["in_app"]
    assert row.channels_failed == []


@pytest.mark.asyncio
async def test_configured_email_is_still_sent(
    db_session: AsyncSession, admin_user: User, monkeypatch
):
    attempted: list[str] = []

    async def fake_ready(_db):
        return {"in_app": True, "email": True, "telegram": False}

    async def fake_resolve(_event):
        return [(admin_user.id, ["in_app", "email"])]

    async def fake_dispatch(self, notification, user, channel):
        attempted.append(channel)
        return True

    async def no_operational(*_args, **_kwargs):
        return None

    monkeypatch.setattr(notif_service, "channels_ready", fake_ready)
    monkeypatch.setattr(NotificationService, "_dispatch_with_retry", fake_dispatch)
    monkeypatch.setattr(
        "app.modules.notifications.operational.dispatch_operational_event",
        no_operational,
    )
    svc = NotificationService(db_session)
    monkeypatch.setattr(svc.resolver, "resolve", fake_resolve)

    await svc.dispatch(_event())

    assert attempted == ["in_app", "email"]
