"""In-process WebSocket connection registry for in-app notifications (P6).

The socket registry is process-local. Cross-worker authorization events are
fanned out through Redis by ``app.services.user_access_events`` before they
reach this registry; ordinary notification rows retain their 30s polling
fallback if their best-effort process-local ping lands on another worker.

Push is fire-and-forget: a disconnected client gets dropped silently from the
registry on the next failed send. The bell will still refresh via the 30s
polling fallback in `useInbox`, so users never see a hard-stalled UI even if
the socket flaps.
"""
from __future__ import annotations

import asyncio
from typing import Any
from uuid import UUID

import structlog
from fastapi import WebSocket

logger = structlog.get_logger(__name__)


class NotificationWSManager:
    def __init__(self) -> None:
        self._conns: dict[UUID, set[WebSocket]] = {}
        self._lock = asyncio.Lock()

    async def connect(self, user_id: UUID, ws: WebSocket) -> None:
        async with self._lock:
            self._conns.setdefault(user_id, set()).add(ws)
        logger.info("notif.ws.connect", user_id=str(user_id),
                    count=len(self._conns.get(user_id, ())))

    async def disconnect(self, user_id: UUID, ws: WebSocket) -> None:
        async with self._lock:
            bucket = self._conns.get(user_id)
            if bucket:
                bucket.discard(ws)
                if not bucket:
                    self._conns.pop(user_id, None)

    async def push(self, user_id: UUID, payload: dict[str, Any]) -> None:
        """Send `payload` to all live sockets for `user_id`.

        Stale sockets (closed mid-broadcast) are pruned on send failure — we
        don't surface the error to the caller because notification dispatch
        is already best-effort.
        """
        bucket = self._conns.get(user_id)
        if not bucket:
            return
        dead: list[WebSocket] = []
        for ws in list(bucket):
            try:
                await ws.send_json(payload)
            except Exception:
                dead.append(ws)
        if dead:
            async with self._lock:
                bucket = self._conns.get(user_id)
                if bucket:
                    for d in dead:
                        bucket.discard(d)
                    if not bucket:
                        self._conns.pop(user_id, None)


_manager: NotificationWSManager | None = None


def get_ws_manager() -> NotificationWSManager:
    global _manager
    if _manager is None:
        _manager = NotificationWSManager()
    return _manager
