"""Best-effort real-time invalidation for authenticated user access state.

Role checks on API requests always read PostgreSQL, but the browser also keeps
the current profile and module matrix in memory.  Push only an invalidation
signal after the role transaction commits; clients then refetch the canonical
``/users/me`` and ``/role-access/me`` responses.
"""
from __future__ import annotations

import asyncio
import contextlib
import json
from typing import Any
from uuid import UUID

import redis.asyncio as redis_async
import structlog

from app.core.config import settings
from app.models.user import User
from app.modules.notifications.ws_manager import get_ws_manager

logger = structlog.get_logger(__name__)

AUTHZ_EVENT_CHANNEL = "dataplatform:authz:events:v1"
_listener_task: asyncio.Task[None] | None = None


def _redis_client() -> redis_async.Redis:
    return redis_async.from_url(
        settings.REDIS_URL,
        decode_responses=True,
        socket_connect_timeout=1,
        # PubSub connections are intentionally idle between events; a finite
        # socket read timeout would force every worker to reconnect forever.
        socket_timeout=None,
        health_check_interval=30,
    )


async def _deliver_local(payload: dict[str, Any]) -> None:
    user_id = UUID(str(payload["user_id"]))
    await get_ws_manager().push(user_id, payload)


async def _listen_for_access_events() -> None:
    """Fan Redis authz events into this worker's process-local WS registry.

    Production runs six Uvicorn workers.  Redis pub/sub ensures the worker
    holding a user's WebSocket receives an event even when another worker
    handled the admin's role mutation.
    """
    while True:
        client: redis_async.Redis | None = None
        pubsub = None
        try:
            client = _redis_client()
            pubsub = client.pubsub(ignore_subscribe_messages=True)
            await pubsub.subscribe(AUTHZ_EVENT_CHANNEL)
            logger.info("user_access_event_listener_started")
            async for message in pubsub.listen():
                if message.get("type") != "message":
                    continue
                try:
                    payload = json.loads(message.get("data") or "{}")
                    if payload.get("type") != "authz.changed":
                        continue
                    await _deliver_local(payload)
                except (TypeError, ValueError, json.JSONDecodeError) as exc:
                    logger.warning(
                        "user_access_event_invalid",
                        error=str(exc),
                    )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # Redis restart/network flap: reconnect.
            logger.warning("user_access_event_listener_retry", error=str(exc))
            await asyncio.sleep(1)
        finally:
            if pubsub is not None:
                with contextlib.suppress(Exception):
                    await pubsub.aclose()
            if client is not None:
                with contextlib.suppress(Exception):
                    await client.aclose()


def start_user_access_event_listener() -> None:
    global _listener_task
    if _listener_task is None or _listener_task.done():
        _listener_task = asyncio.create_task(
            _listen_for_access_events(),
            name="user-access-events",
        )


async def stop_user_access_event_listener() -> None:
    global _listener_task
    task = _listener_task
    _listener_task = None
    if task is None:
        return
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task


async def publish_user_access_changed(
    user: User,
    *,
    previous_roles: list[str] | None = None,
    reason: str = "roles_updated",
) -> None:
    """Notify every live browser session for ``user`` after a DB commit.

    Delivery is deliberately fail-soft: authorization is already correct in
    PostgreSQL and every request reloads the user.  The notification channel
    only removes UI latency; route/focus refresh remains the fallback.
    """
    payload: dict[str, Any] = {
        "type": "authz.changed",
        "user_id": str(user.id),
        "roles": list(user.roles or []),
        "is_active": bool(user.is_active),
        "reason": reason,
        "updated_at": (
            user.updated_at.isoformat()
            if getattr(user, "updated_at", None) is not None
            else None
        ),
    }
    if previous_roles is not None:
        payload["previous_roles"] = list(previous_roles)
    client: redis_async.Redis | None = None
    try:
        client = _redis_client()
        subscribers = await asyncio.wait_for(
            client.publish(
                AUTHZ_EVENT_CHANNEL,
                json.dumps(payload, ensure_ascii=False),
            ),
            timeout=2,
        )
        # Dev/tests can run without the lifespan subscriber. Preserve direct
        # local delivery in that case; in production all workers subscribe.
        if not subscribers:
            await _deliver_local(payload)
    except Exception as exc:  # noqa: BLE001 - never roll back a committed role
        logger.warning(
            "user_access_event_push_failed",
            user_id=str(user.id),
            reason=reason,
            error=str(exc),
        )
        # Redis outage must not reintroduce latency for sockets connected to
        # the same worker that handled the mutation.
        with contextlib.suppress(Exception):
            await _deliver_local(payload)
    finally:
        if client is not None:
            with contextlib.suppress(Exception):
                await client.aclose()
