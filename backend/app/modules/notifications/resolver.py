"""Subscription resolver — Sprint F1.

Given a `NotificationEvent`, return list of (user_id, channels[]) tuples.

Logic:
  1. Query all active users.
  2. For each user: look up best (role, event_type) row in subscription_matrix
     (user has list of roles; pick row with strongest scope: all > own > none).
     - scope=none  → skip
     - scope=all   → include
     - scope=own   → include only if user.id == event.owner_user_id
  3. Add users whose watch_list contains (resource_type, resource_id).
  4. Remove users whose mute_list contains the same.
  5. Remove paused users (paused=True OR paused_until > now).
  6. Channel selection per user:
        severity=critical → in_app + email + telegram(if verified)
        severity=error    → in_app + email + telegram(if verified)
        severity=warning  → in_app + email
        severity=info     → in_app only
"""
from __future__ import annotations

from datetime import datetime, timezone
from uuid import UUID

import structlog
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.user import User

from .models import NotificationSubscription, SubscriptionMatrix
from .schemas import NotificationEvent

logger = structlog.get_logger(__name__)


_SCOPE_RANK = {"none": 0, "own": 1, "all": 2}


def _resolve_channels(severity: str, telegram_verified: bool) -> list[str]:
    """Map severity → ordered list of channels."""
    if severity in ("critical", "error"):
        ch = ["in_app", "email"]
        if telegram_verified:
            ch.append("telegram")
        return ch
    if severity == "warning":
        return ["in_app", "email"]
    return ["in_app"]


def _is_paused(sub: NotificationSubscription | None) -> bool:
    if sub is None:
        return False
    if not sub.paused:
        return False
    if sub.paused_until is None:
        return True
    now = datetime.now(timezone.utc)
    return sub.paused_until > now


def _in_list(entries: list[dict] | None, resource_type: str | None,
             resource_id: str | None) -> bool:
    if not entries or not resource_type or not resource_id:
        return False
    for e in entries:
        if (
            e.get("resource_type") == resource_type
            and str(e.get("resource_id")) == str(resource_id)
        ):
            return True
    return False


class SubscriptionResolver:
    """Resolve which users + channels should receive an event."""

    def __init__(self, db: AsyncSession):
        self.db = db

    async def resolve(
        self, event: NotificationEvent
    ) -> list[tuple[UUID, list[str]]]:
        """Return [(user_id, [channel, …]), …]."""
        # 1) load matrix rows for this event_type
        mtx_rows = (
            await self.db.execute(
                select(SubscriptionMatrix).where(
                    SubscriptionMatrix.event_type == event.event_type,
                    SubscriptionMatrix.enabled.is_(True),
                )
            )
        ).scalars().all()
        role_scope: dict[str, str] = {r.role_name: r.scope for r in mtx_rows}

        if not role_scope:
            logger.debug(
                "notif.resolver.no_matrix_rows", event_type=event.event_type
            )
            # still continue — watch_list users may opt in

        # 2) load all active users + their subscriptions in 2 queries
        users = (
            await self.db.execute(
                select(User).where(User.is_active.is_(True))
            )
        ).scalars().all()

        subs = (
            await self.db.execute(select(NotificationSubscription))
        ).scalars().all()
        sub_by_user: dict[UUID, NotificationSubscription] = {
            s.user_id: s for s in subs
        }

        eligible: dict[UUID, NotificationSubscription | None] = {}
        explicit_recipients = (
            set(event.recipient_user_ids)
            if event.recipient_user_ids is not None
            else None
        )

        for u in users:
            if explicit_recipients is not None and u.id not in explicit_recipients:
                continue
            sub = sub_by_user.get(u.id)

            # ── Matrix membership ────────────────────────────────────
            best_scope = "none"
            for role in (u.roles or []):
                scope = role_scope.get(role, "none")
                if _SCOPE_RANK[scope] > _SCOPE_RANK[best_scope]:
                    best_scope = scope

            matrix_match = False
            if best_scope == "all":
                matrix_match = True
            elif best_scope == "own" and event.owner_user_id == u.id:
                matrix_match = True

            # ── Watch list ──────────────────────────────────────────
            watch_match = False
            if sub and _in_list(
                sub.watch_list, event.resource_type, event.resource_id
            ):
                watch_match = True

            # An explicit workflow recipient does not need a subscription
            # matrix row. Matrix/watch routing remains unchanged for every
            # existing event producer.
            if explicit_recipients is None and not (matrix_match or watch_match):
                continue

            # ── Mute list ───────────────────────────────────────────
            if sub and _in_list(
                sub.mute_list, event.resource_type, event.resource_id
            ):
                continue

            # ── Paused ──────────────────────────────────────────────
            if _is_paused(sub):
                continue

            eligible[u.id] = sub

        # 3) compute channels per user
        result: list[tuple[UUID, list[str]]] = []
        for uid, sub in eligible.items():
            telegram_ok = bool(
                sub and sub.telegram_verified and sub.telegram_chat_id
            )
            channels = _resolve_channels(event.severity, telegram_ok)
            result.append((uid, channels))

        logger.info(
            "notif.resolver.resolved",
            event_type=event.event_type,
            severity=event.severity,
            resource=f"{event.resource_type}:{event.resource_id}",
            recipient_count=len(result),
        )
        return result
