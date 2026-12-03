"""NotificationService — orchestrator for Sprint F1.

Public API:
  - dispatch(event)              — fan-out one event to N users × M channels.
  - list_inbox(user_id, …)       — paginated inbox.
  - mark_read / mark_all_read / dismiss
  - get_subscription / update_subscription / verify_telegram
  - watch_resource / unwatch_resource
  - list_matrix / update_matrix_row / bulk_update_matrix
"""
from __future__ import annotations

import asyncio
import random
import secrets
from datetime import datetime, timezone
from uuid import UUID

import structlog
from sqlalchemy import and_, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.models.user import User

from .dispatchers import (
    BaseDispatcher,
    EmailDispatcher,
    InAppDispatcher,
    TelegramDispatcher,
)
from .dispatchers.telegram import _scrub_telegram
from .dispatchers.channel_config import channels_ready
from .exceptions import (
    DispatchError,
    NotFoundError,
    PermanentDispatchError,
    SubscriptionMatrixNotFound,
    TelegramConfigError,
)
from .models import (
    Notification,
    NotificationDispatchLog,
    NotificationSubscription,
    SubscriptionMatrix,
)
from .resolver import SubscriptionResolver
from .schemas import (
    MatrixBulkUpdateRow,
    MatrixRowUpdate,
    NotificationEvent,
    SubscriptionUpdate,
    WatchEntry,
)

logger = structlog.get_logger(__name__)


# Retry delays per attempt (seconds). 3 attempts total.
_RETRY_DELAYS = [1.0, 5.0, 30.0]


# [Module9 P1-6 2026-05-19] Lazy-init Redis client cho telegram verification
# codes. Module-level dict ở dưới giữ làm fallback nếu Redis unreachable.
async def _redis_client():
    try:
        import redis.asyncio as redis_async

        return redis_async.from_url(
            settings.REDIS_URL, decode_responses=True
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning("notif.redis_init_failed", error=str(exc)[:200])
        return None


async def _emit_audit_event(
    db: AsyncSession,
    *,
    event_type: str,
    user_id: UUID | None,
    resource_type: str | None = None,
    resource_id: str | None = None,
    message: str | None = None,
    metadata: dict | None = None,
    status: str = "success",
) -> None:
    """Best-effort audit emit — never raises into the caller."""
    try:
        from app.modules.audit.schemas import CreateAuditLog
        from app.modules.audit.service import AuditService

        svc = AuditService(db)
        await svc.log(
            CreateAuditLog(
                event_type=event_type,
                status=status,
                user_id=user_id,
                resource_type=resource_type,
                resource_id=resource_id,
                message=message,
                metadata=metadata or {},
            )
        )
    except Exception:  # noqa: BLE001
        logger.warning(
            "notif.audit_emit_failed", event_type=event_type,
        )


class NotificationService:
    def __init__(self, db: AsyncSession):
        self.db = db
        self.resolver = SubscriptionResolver(db)

    # ── helpers ──────────────────────────────────────────────────────────

    def _dispatcher(self, channel: str) -> BaseDispatcher | None:
        if channel == "in_app":
            return InAppDispatcher(self.db)
        if channel == "email":
            return EmailDispatcher(self.db)
        if channel == "telegram":
            return TelegramDispatcher(self.db)
        return None

    # ── dispatch ─────────────────────────────────────────────────────────

    async def dispatch(self, event: NotificationEvent) -> list[UUID]:
        """Resolve recipients, persist Notification rows, fan-out per channel.

        Returns list of notification IDs created.
        """
        # Operational team chats are route-based and independent from personal
        # role subscriptions. A missing personal recipient must not suppress
        # the configured Batch/Transform group notification.
        try:
            from .operational import dispatch_operational_event

            await dispatch_operational_event(self.db, event)
        except Exception as exc:  # fail-soft like the other dispatch paths
            logger.warning(
                "notif.operational.failed",
                event_type=event.event_type,
                error=type(exc).__name__,
            )

        recipients = await self.resolver.resolve(event)
        if not recipients:
            logger.info(
                "notif.dispatch.no_recipients",
                event_type=event.event_type,
            )
            return []

        created_ids: list[UUID] = []
        user_map: dict[UUID, User] = {}
        user_ids = [uid for uid, _ in recipients]
        if user_ids:
            users = (
                await self.db.execute(
                    select(User).where(User.id.in_(user_ids))
                )
            ).scalars().all()
            user_map = {u.id: u for u in users}

        # Channels with no server configured are left out up front: trying
        # them only produced a failure, an error log and an audit row per
        # notification, and replay would retry them forever.
        ready = await channels_ready(self.db)
        skipped = sorted(
            {ch for _, chs in recipients for ch in chs if not ready.get(ch, True)}
        )
        if skipped:
            logger.info(
                "notif.dispatch.channels_not_configured",
                event_type=event.event_type,
                channels=skipped,
            )

        # Step 1: persist one Notification per recipient.
        notifs: list[tuple[Notification, list[str]]] = []
        for user_id, requested in recipients:
            channels = [ch for ch in requested if ready.get(ch, True)]
            n = Notification(
                user_id=user_id,
                event_type=event.event_type,
                severity=event.severity,
                resource_type=event.resource_type,
                resource_id=event.resource_id,
                resource_name=event.resource_name,
                title=event.title,
                body=event.body,
                action_url=event.action_url,
                event_metadata=event.event_metadata,
                channels_requested=channels,
                channels_dispatched=[],
                channels_failed=[],
            )
            self.db.add(n)
            notifs.append((n, channels))

        await self.db.flush()  # populate IDs
        created_ids = [n.id for n, _ in notifs]

        # Step 2: dispatch each notification × channel with retry.
        for n, channels in notifs:
            user = user_map.get(n.user_id)
            if user is None:
                continue
            for ch in channels:
                ok = await self._dispatch_with_retry(n, user, ch)
                if ok:
                    if ch not in (n.channels_dispatched or []):
                        n.channels_dispatched = (n.channels_dispatched or []) + [ch]
                else:
                    if ch not in (n.channels_failed or []):
                        n.channels_failed = (n.channels_failed or []) + [ch]

        await self.db.commit()
        return created_ids

    async def _dispatch_with_retry(
        self, notification: Notification, user: User, channel: str
    ) -> bool:
        dispatcher = self._dispatcher(channel)
        if dispatcher is None:
            logger.error("notif.dispatch.unknown_channel", channel=channel)
            return False

        last_error: str | None = None
        for attempt_idx, delay in enumerate(_RETRY_DELAYS, start=1):
            started_at = datetime.now(timezone.utc)
            log = NotificationDispatchLog(
                notification_id=notification.id,
                channel=channel,
                attempt=attempt_idx,
                status="pending",
                started_at=started_at,
            )
            self.db.add(log)
            await self.db.flush()

            try:
                await dispatcher.send(notification, user)
                completed_at = datetime.now(timezone.utc)
                log.status = "success"
                log.completed_at = completed_at
                log.duration_ms = int(
                    (completed_at - started_at).total_seconds() * 1000
                )
                await self.db.flush()
                return True
            except PermanentDispatchError as e:
                # [P0 #6 2026-05-25] Don't burn retries on auth/blocked/malformed
                # errors — recording one attempt and breaking out preserves
                # SMTP relay quota / Telegram bot rate budget for real issues.
                last_error = str(e)
                completed_at = datetime.now(timezone.utc)
                log.status = "failed_permanent"
                log.error = last_error[:1000]
                log.completed_at = completed_at
                log.duration_ms = int(
                    (completed_at - started_at).total_seconds() * 1000
                )
                await self.db.flush()
                logger.warning(
                    "notif.dispatch.permanent_failure",
                    notification_id=str(notification.id),
                    channel=channel,
                    attempt=attempt_idx,
                    error=last_error,
                )
                break  # exit retry loop → fall through to exhausted audit
            except DispatchError as e:
                last_error = str(e)
                completed_at = datetime.now(timezone.utc)
                log.status = "failed"
                log.error = last_error[:1000]
                log.completed_at = completed_at
                log.duration_ms = int(
                    (completed_at - started_at).total_seconds() * 1000
                )
                await self.db.flush()
                logger.warning(
                    "notif.dispatch.attempt_failed",
                    notification_id=str(notification.id),
                    channel=channel,
                    attempt=attempt_idx,
                    error=last_error,
                )
                # Sleep between attempts — but not after final attempt.
                # [Module9 P1-2 2026-05-19] thundering-herd jitter ±10% — multi-
                # worker SMTP recovery không spike cùng giây.
                if attempt_idx < len(_RETRY_DELAYS):
                    await asyncio.sleep(delay * (1 + random.uniform(0, 0.1)))

        logger.error(
            "notif.dispatch.exhausted",
            notification_id=str(notification.id),
            channel=channel,
            last_error=last_error,
        )
        # [Module9 P0-4 2026-05-19] Emit audit event AFTER retries exhausted
        # (not per attempt — avoid log flood for transient failures).
        await _emit_audit_event(
            self.db,
            event_type="NOTIFICATION_DISPATCH_FAILED",
            user_id=notification.user_id,
            resource_type="notification",
            resource_id=str(notification.id),
            message=(
                f"Dispatch thất bại sau {len(_RETRY_DELAYS)} lần thử "
                f"qua kênh {channel}"
            ),
            metadata={
                "channel": channel,
                "event_type": notification.event_type,
                "severity": notification.severity,
                "last_error": (last_error or "")[:500],
            },
            status="failure",
        )
        return False

    # ── Inbox ────────────────────────────────────────────────────────────

    async def list_inbox(
        self,
        user_id: UUID,
        *,
        unread_only: bool = False,
        event_type: str | None = None,
        severity: str | None = None,
        page: int = 1,
        size: int = 20,
    ) -> tuple[int, int, list[Notification]]:
        """Return (total, unread, rows)."""
        page = max(1, page)
        size = max(1, min(100, size))

        base_filters = [
            Notification.user_id == user_id,
            Notification.dismissed_at.is_(None),
        ]
        filters = list(base_filters)
        if unread_only:
            filters.append(Notification.read_at.is_(None))
        if event_type:
            filters.append(Notification.event_type == event_type)
        if severity:
            filters.append(Notification.severity == severity)

        total = (
            await self.db.execute(
                select(func.count(Notification.id)).where(and_(*filters))
            )
        ).scalar_one()

        unread = (
            await self.db.execute(
                select(func.count(Notification.id)).where(
                    and_(*base_filters, Notification.read_at.is_(None))
                )
            )
        ).scalar_one()

        rows = (
            await self.db.execute(
                select(Notification)
                .where(and_(*filters))
                .order_by(Notification.created_at.desc())
                .offset((page - 1) * size)
                .limit(size)
            )
        ).scalars().all()

        return total, unread, list(rows)

    async def mark_read(self, user_id: UUID, notification_id: UUID) -> None:
        n = (
            await self.db.execute(
                select(Notification).where(
                    Notification.id == notification_id,
                    Notification.user_id == user_id,
                )
            )
        ).scalar_one_or_none()
        if n is None:
            raise NotFoundError(f"Notification {notification_id} not found")
        if n.read_at is None:
            n.read_at = datetime.now(timezone.utc)
        await self.db.commit()

    async def mark_all_read(self, user_id: UUID) -> int:
        now = datetime.now(timezone.utc)
        result = await self.db.execute(
            update(Notification)
            .where(
                Notification.user_id == user_id,
                Notification.read_at.is_(None),
                Notification.dismissed_at.is_(None),
            )
            .values(read_at=now)
        )
        await self.db.commit()
        return result.rowcount or 0

    async def dismiss(self, user_id: UUID, notification_id: UUID) -> None:
        n = (
            await self.db.execute(
                select(Notification).where(
                    Notification.id == notification_id,
                    Notification.user_id == user_id,
                )
            )
        ).scalar_one_or_none()
        if n is None:
            raise NotFoundError(f"Notification {notification_id} not found")
        if n.dismissed_at is None:
            n.dismissed_at = datetime.now(timezone.utc)
        await self.db.commit()

    # ── Subscription ─────────────────────────────────────────────────────

    async def _get_or_create_sub(
        self, user_id: UUID
    ) -> NotificationSubscription:
        sub = (
            await self.db.execute(
                select(NotificationSubscription).where(
                    NotificationSubscription.user_id == user_id
                )
            )
        ).scalar_one_or_none()
        if sub is None:
            sub = NotificationSubscription(user_id=user_id)
            self.db.add(sub)
            await self.db.flush()
        return sub

    async def get_subscription(
        self, user_id: UUID
    ) -> NotificationSubscription:
        return await self._get_or_create_sub(user_id)

    async def update_subscription(
        self, user_id: UUID, payload: SubscriptionUpdate
    ) -> NotificationSubscription:
        sub = await self._get_or_create_sub(user_id)
        # [Module9 P0-4 2026-05-19] Track pause flip false→true to emit
        # NOTIFICATION_PAUSE in addition to the generic preference-update event
        # the middleware will record. Mirrors Module 8 alert ENABLE/DISABLE.
        pause_flipped_on = (
            payload.paused is True and bool(sub.paused) is False
        )
        if payload.telegram_chat_id is not None:
            sub.telegram_chat_id = payload.telegram_chat_id or None
            # Changing chat_id invalidates prior verification.
            sub.telegram_verified = False
        if payload.paused is not None:
            sub.paused = payload.paused
        if payload.paused_until is not None:
            sub.paused_until = payload.paused_until
        if pause_flipped_on:
            await _emit_audit_event(
                self.db,
                event_type="NOTIFICATION_PAUSE",
                user_id=user_id,
                resource_type="notification_subscription",
                resource_id=str(user_id),
                message="User tạm dừng nhận thông báo",
                metadata={
                    "paused_until": (
                        sub.paused_until.isoformat() if sub.paused_until else None
                    ),
                },
            )
        await self.db.commit()
        await self.db.refresh(sub)
        return sub

    # ── Telegram verify ──────────────────────────────────────────────────

    async def request_telegram_verify(
        self, user_id: UUID
    ) -> str:
        """Generate a one-time code and send to Telegram. Returns the code.

        MVP: code is stored in event_metadata of an internal pending notif
        OR generated and immediately marked verified if bot pre-checks chat_id.
        Here we keep simple: generate a 6-digit code, send via Bot API,
        and trust the caller to invoke verify_telegram() with that code.
        """
        # [fix] Dùng cấu hình Telegram ĐỒNG NHẤT với dispatcher (resolve_telegram
        # đọc DB system_settings trước, fallback ENV). Trước đây chỉ đọc
        # settings.TELEGRAM_BOT_TOKEN (ENV) → admin cấu hình token qua UI mà để
        # trống ENV thì nút "Kiểm tra"/onboarding luôn báo chưa cấu hình.
        from .dispatchers.channel_config import resolve_telegram
        tg_cfg = await resolve_telegram(self.db)
        if not tg_cfg.bot_token:
            raise TelegramConfigError(
                "Bot token Telegram chưa được cấu hình (Cài đặt → Telegram)"
            )
        sub = await self._get_or_create_sub(user_id)
        if not sub.telegram_chat_id:
            raise TelegramConfigError("telegram_chat_id chưa được thiết lập")
        # [Module9 pre-tag round 4] Format validation. Telegram chat_id phải là
        # số nguyên: dương cho user/bot DM (5–14 digits điển hình), âm cho
        # group/channel (-100<chan_id>). Reject early → user sửa input thay vì
        # gặp "Bad Request" mơ hồ từ Bot API (vốn cũng có thể echo token).
        import re as _re_chat
        if not _re_chat.fullmatch(r"-?\d{4,16}", str(sub.telegram_chat_id).strip()):
            raise TelegramConfigError(
                "telegram_chat_id không hợp lệ — phải là số (vd 123456789 "
                "cho DM, -100xxxxxxxxxx cho group/channel)."
            )

        code = f"{secrets.randbelow(1_000_000):06d}"
        # [Module9 P1-6 2026-05-19] Code stored ở Redis với TTL 300s → survive
        # worker restart + multi-worker affinity. Fallback module-level dict
        # nếu Redis unreachable (log warning, code chỉ hợp lệ trên worker
        # đó — degrade gracefully cho dev environment).
        await _store_telegram_code(user_id, code)

        import httpx
        url = f"{tg_cfg.api_base}/bot{tg_cfg.bot_token}/sendMessage"
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                resp = await client.post(url, json={
                    "chat_id": sub.telegram_chat_id,
                    "text": (
                        f"🔐 Mã xác minh ETL Hub: *{code}*\n"
                        f"Hết hạn sau 5 phút."
                    ),
                    "parse_mode": "Markdown",
                })
            if resp.status_code != 200 or not resp.json().get("ok"):
                # [Module9 pre-tag round 4] Bot API có thể echo token trong
                # 4xx/5xx response body — phải scrub trước khi đưa vào
                # TelegramConfigError (message này surface qua HTTP error).
                raise TelegramConfigError(
                    f"Telegram API: {resp.status_code} "
                    f"{_scrub_telegram(resp.text or '')}"
                )
        except TelegramConfigError:
            raise
        except Exception as e:
            # Same risk via exception str (httpx có thể leak URL chứa token).
            raise TelegramConfigError(
                f"Telegram send failed: {_scrub_telegram(str(e))}"
            ) from e
        return code

    async def verify_telegram(
        self, user_id: UUID, code: str
    ) -> tuple[bool, str | None]:
        sub = await self._get_or_create_sub(user_id)
        stored = await _pop_telegram_code_if_match(user_id, code.strip())
        if stored == "missing":
            return False, "Không tìm thấy mã xác minh — vui lòng yêu cầu lại"
        if stored == "expired":
            return False, "Mã đã hết hạn"
        if stored == "mismatch":
            return False, "Mã không đúng"
        # "ok": code matched + already deleted from store.
        sub.telegram_verified = True
        await self.db.commit()
        return True, None

    # ── Watch / Mute ─────────────────────────────────────────────────────

    async def watch_resource(
        self, user_id: UUID, entry: WatchEntry
    ) -> NotificationSubscription:
        sub = await self._get_or_create_sub(user_id)
        watch = list(sub.watch_list or [])
        # de-dup
        if not any(
            w.get("resource_type") == entry.resource_type
            and str(w.get("resource_id")) == str(entry.resource_id)
            for w in watch
        ):
            watch.append(entry.model_dump())
        sub.watch_list = watch
        await self.db.commit()
        await self.db.refresh(sub)
        return sub

    async def unwatch_resource(
        self, user_id: UUID, resource_type: str, resource_id: str
    ) -> NotificationSubscription:
        sub = await self._get_or_create_sub(user_id)
        sub.watch_list = [
            w
            for w in (sub.watch_list or [])
            if not (
                w.get("resource_type") == resource_type
                and str(w.get("resource_id")) == str(resource_id)
            )
        ]
        await self.db.commit()
        await self.db.refresh(sub)
        return sub

    async def mute_resource(
        self, user_id: UUID, entry: WatchEntry
    ) -> NotificationSubscription:
        sub = await self._get_or_create_sub(user_id)
        mute = list(sub.mute_list or [])
        if not any(
            m.get("resource_type") == entry.resource_type
            and str(m.get("resource_id")) == str(entry.resource_id)
            for m in mute
        ):
            mute.append(entry.model_dump())
        sub.mute_list = mute
        await self.db.commit()
        await self.db.refresh(sub)
        return sub

    async def unmute_resource(
        self, user_id: UUID, resource_type: str, resource_id: str
    ) -> NotificationSubscription:
        sub = await self._get_or_create_sub(user_id)
        sub.mute_list = [
            m
            for m in (sub.mute_list or [])
            if not (
                m.get("resource_type") == resource_type
                and str(m.get("resource_id")) == str(resource_id)
            )
        ]
        await self.db.commit()
        await self.db.refresh(sub)
        return sub

    # ── Matrix (admin) ───────────────────────────────────────────────────

    async def list_matrix(self) -> list[SubscriptionMatrix]:
        rows = (
            await self.db.execute(
                select(SubscriptionMatrix).order_by(
                    SubscriptionMatrix.role_name,
                    SubscriptionMatrix.event_type,
                )
            )
        ).scalars().all()
        return list(rows)

    async def update_matrix_row(
        self,
        row_id: UUID,
        payload: MatrixRowUpdate,
        admin_id: UUID,
    ) -> SubscriptionMatrix:
        row = (
            await self.db.execute(
                select(SubscriptionMatrix).where(
                    SubscriptionMatrix.id == row_id
                )
            )
        ).scalar_one_or_none()
        if row is None:
            raise SubscriptionMatrixNotFound(f"Matrix row {row_id} not found")
        if payload.scope is not None:
            row.scope = payload.scope
        if payload.enabled is not None:
            row.enabled = payload.enabled
        row.updated_by = admin_id
        await self.db.commit()
        await self.db.refresh(row)
        return row

    # ── Admin: replay failed dispatches ──────────────────────────────────
    #
    # [P0 #6 2026-05-25] Replay path for ops:
    # After the customer rotates SMTP/Telegram creds (or fixes a bot token
    # / chat block), they need a way to re-send the backlog of
    # `channels_failed` notifications from the outage window. Without this
    # endpoint the only options were (a) restart the worker and hope
    # something re-triggers events (it won't) or (b) manually re-emit each
    # alert.  We re-dispatch only the failed channels — successful ones
    # stay successful, no double-delivery.

    async def replay_failed_dispatches(
        self,
        *,
        since_hours: int = 24,
        limit: int = 200,
    ) -> dict[str, int]:
        """Find recent notifications with channels_failed and re-dispatch.

        Returns {"scanned": N, "retried": M, "ok": K, "still_failed": J}.
        Idempotent — already-dispatched channels are skipped.
        """
        from datetime import timedelta

        since_hours = max(1, min(168, int(since_hours)))  # cap 7d
        limit = max(1, min(1000, int(limit)))
        cutoff = datetime.now(timezone.utc) - timedelta(hours=since_hours)

        rows = (
            await self.db.execute(
                select(Notification)
                .where(
                    Notification.created_at >= cutoff,
                    func.cardinality(Notification.channels_failed) > 0,
                )
                .order_by(Notification.created_at.desc())
                .limit(limit)
            )
        ).scalars().all()

        scanned = len(rows)
        retried = 0
        ok = 0
        still_failed = 0

        # Need user objects for dispatcher payloads.
        user_ids = list({n.user_id for n in rows})
        user_map: dict[UUID, User] = {}
        if user_ids:
            users = (
                await self.db.execute(
                    select(User).where(User.id.in_(user_ids))
                )
            ).scalars().all()
            user_map = {u.id: u for u in users}

        ready = await channels_ready(self.db)
        for n in rows:
            user = user_map.get(n.user_id)
            if user is None:
                continue
            failed_channels = list(n.channels_failed or [])
            new_failed: list[str] = []
            for ch in failed_channels:
                # Skip if it somehow already succeeded since the user retry.
                if ch in (n.channels_dispatched or []):
                    continue
                # Still no server for it: keep it failed, do not burn a try.
                if not ready.get(ch, True):
                    new_failed.append(ch)
                    continue
                retried += 1
                success = await self._dispatch_with_retry(n, user, ch)
                if success:
                    ok += 1
                    if ch not in (n.channels_dispatched or []):
                        n.channels_dispatched = (n.channels_dispatched or []) + [ch]
                else:
                    still_failed += 1
                    new_failed.append(ch)
            n.channels_failed = new_failed

        await self.db.commit()
        logger.info(
            "notif.dispatch.replay_done",
            scanned=scanned,
            retried=retried,
            ok=ok,
            still_failed=still_failed,
            since_hours=since_hours,
        )
        return {
            "scanned": scanned,
            "retried": retried,
            "ok": ok,
            "still_failed": still_failed,
        }

    async def bulk_update_matrix(
        self,
        rows: list[MatrixBulkUpdateRow],
        admin_id: UUID,
    ) -> list[SubscriptionMatrix]:
        updated: list[SubscriptionMatrix] = []
        for r in rows:
            row = (
                await self.db.execute(
                    select(SubscriptionMatrix).where(
                        SubscriptionMatrix.id == r.id
                    )
                )
            ).scalar_one_or_none()
            if row is None:
                continue
            if r.scope is not None:
                row.scope = r.scope
            if r.enabled is not None:
                row.enabled = r.enabled
            row.updated_by = admin_id
            updated.append(row)
        await self.db.commit()
        for row in updated:
            await self.db.refresh(row)
        return updated


# [Module9 P1-6 2026-05-19] Fallback in-memory cache cho telegram verification
# codes. Chính thức Redis-backed (5min TTL, multi-worker safe); fallback chỉ
# dùng khi Redis unreachable — log warning để ops biết degrade.
_TELEGRAM_CODES: dict[str, tuple[str, float]] = {}

_TG_REDIS_KEY = "notif:tg_verify:{user_id}"
_TG_TTL_SECONDS = 300


async def _store_telegram_code(user_id: UUID, code: str) -> None:
    r = await _redis_client()
    if r is not None:
        try:
            await r.setex(
                _TG_REDIS_KEY.format(user_id=str(user_id)),
                _TG_TTL_SECONDS,
                code,
            )
            await r.aclose()
            return
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "notif.tg_code_redis_set_failed",
                user_id=str(user_id),
                error=str(exc)[:200],
            )
    # Fallback — process-local dict, survives single-worker dev.
    _TELEGRAM_CODES[str(user_id)] = (
        code,
        datetime.now(timezone.utc).timestamp() + _TG_TTL_SECONDS,
    )


async def _pop_telegram_code_if_match(user_id: UUID, code: str) -> str:
    """Return 'ok' | 'missing' | 'expired' | 'mismatch'. Deletes on match."""
    r = await _redis_client()
    if r is not None:
        try:
            key = _TG_REDIS_KEY.format(user_id=str(user_id))
            stored = await r.get(key)
            if stored is None:
                # Could be expired or never-set; Redis TTL handles both as None.
                await r.aclose()
                # Fall through to fallback check below in case the code was
                # written before Redis came online.
            else:
                result = "ok" if stored == code else "mismatch"
                if result == "ok":
                    await r.delete(key)
                await r.aclose()
                return result
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "notif.tg_code_redis_get_failed",
                user_id=str(user_id),
                error=str(exc)[:200],
            )
    entry = _TELEGRAM_CODES.get(str(user_id))
    if not entry:
        return "missing"
    stored, expires_at = entry
    if datetime.now(timezone.utc).timestamp() > expires_at:
        _TELEGRAM_CODES.pop(str(user_id), None)
        return "expired"
    if stored != code:
        return "mismatch"
    _TELEGRAM_CODES.pop(str(user_id), None)
    return "ok"
