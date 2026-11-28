"""Telegram delivery to named operational groups.

This is deliberately separate from personal Telegram subscriptions: one bot
can notify several team chats while the existing role/user matrix remains the
source of truth for inbox, email and personal alerts.

Routing model
-------------
Every event maps to a (route, outcome) pair. The route decides *which chats*
get it; the outcome decides whether that route is on for this kind of result.
Both live in `system_settings.telegram.routing.<route>` so operators re-aim
alerts without a deploy — the same shape Dagster+ alert policies and Datadog
notification policies use, where the rule and its destinations are configured
apart from the code that raises the event.

Adding a new alert is therefore a one-line entry in `_EVENT_ROUTES`, not a new
dispatcher.
"""
from __future__ import annotations

import hashlib
import asyncio
import html
import inspect
import json
import re

import httpx
import structlog
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings

from .batch_message import (
    BATCH_RUN_EVENTS,
    batch_alert_hold,
    format_batch_alert,
    format_freshness_alert,
    format_period_audit_alert,
    is_batch_run_event,
    is_freshness_event,
    is_period_audit_event,
    plan_batch_message,
    plan_freshness_message,
    plan_period_audit_message,
)
from .dispatchers.channel_config import (
    resolve_telegram_route,
    telegram_route_enabled,
)
from .schemas import NotificationEvent

logger = structlog.get_logger(__name__)
_ROUTE_SUPPORTS_OUTCOME = "outcome" in inspect.signature(resolve_telegram_route).parameters

# event_type -> (route key, outcome). Outcome selects which toggle on the
# route governs delivery, so a team can keep failures loud while muting the
# success chatter on the same chat.
_EVENT_ROUTES: dict[str, tuple[str, str]] = {
    # Batch ingest
    "PIPELINE_FAILED": ("batch", "failure"),
    "PIPELINE_PARTIAL_SUCCESS": ("batch", "failure"),
    "PIPELINE_SUCCESS": ("batch", "success"),
    "PIPELINE_FRESHNESS_LATE": ("batch", "failure"),
    # Transform
    "TRANSFORM_FAILED": ("transform", "failure"),
    # Data quality — previously in-app only, so a failing rule reached nobody
    # who was not already looking at the inbox.
    "DQ_FAILED": ("dq", "failure"),
    "DQ_OWNER_ALERT": ("dq", "failure"),
    # Schema drift
    "SCHEMA_CHANGE": ("drift", "failure"),
    "CDC_DRIFT_STALE": ("drift", "failure"),
    # Reconciliation
    "RECONCILIATION_UNMATCH": ("reconcile", "failure"),
    "RECONCILIATION_ERROR": ("reconcile", "failure"),
    # CDC streaming
    "CDC_LAG_WARNING": ("cdc", "failure"),
    "CDC_LAG_ERROR": ("cdc", "failure"),
    "CDC_PIPELINE_FAILED": ("cdc", "failure"),
    # Platform infrastructure. `sensor_watchdog` and `health_checker` have
    # raised ALERT_FIRING for months with no route to map it onto, which is
    # why an OOM-stalled daemon never reached Telegram.
    "ALERT_FIRING": ("infra", "failure"),
    "ALERT_RESOLVED": ("infra", "success"),
}

# Suppress an identical alert repeating inside this window. Sized above the
# 60 s health-check cadence so a flapping dependency sends one message per
# incident rather than one per tick.
_DEDUPE_WINDOW_SEC = 600
_DEDUPE_PREFIX = "dp:telegram:sent:"

ROUTE_KEYS: tuple[str, ...] = (
    "batch",
    "transform",
    "dq",
    "drift",
    "reconcile",
    "cdc",
    "infra",
    "snapshot_ssh",
    "catalog",
)


def route_for_event(
    event_type: str, event_metadata: dict | None = None,
) -> tuple[str, str] | None:
    """The Telegram route of an event.

    The crawler's "new tables at the source" notice is a SCHEMA_CHANGE (the
    inbox opens its add-tables dialog from that type), but it is news about
    the catalog, not a synced table changing shape: it has a route of its own
    so it can go to the operations chat while table sync goes elsewhere.
    """
    if (
        event_type == "SCHEMA_CHANGE"
        and (event_metadata or {}).get("kind") == "new_tables_detected"
    ):
        return ("catalog", "failure")
    return _EVENT_ROUTES.get(event_type)


def _dedupe_key(event: NotificationEvent, route_key: str) -> str:
    raw = "|".join(
        [
            event.event_type,
            route_key,
            str(event.resource_type or ""),
            str(event.resource_id or event.resource_name or ""),
            str((event.event_metadata or {}).get("run_id") or ""),
        ]
    )
    # A producer that posts only on a change names it: "closed" right after
    # "opened" is news, not a repeat.
    tag = (event.event_metadata or {}).get("dedupe")
    if tag:
        raw += "|" + str(tag)
    return _DEDUPE_PREFIX + hashlib.sha256(raw.encode()).hexdigest()[:32]


async def _claim_send(event: NotificationEvent, route_key: str) -> bool:
    """True when this alert has not just been sent for the same resource.

    Redis being unavailable returns True: a duplicate message is a far
    smaller failure than a dropped alert.
    """
    try:
        import redis.asyncio as aioredis

        client = aioredis.from_url(str(settings.REDIS_URL), decode_responses=True)
        try:
            claimed = await client.set(
                _dedupe_key(event, route_key), "1", ex=_DEDUPE_WINDOW_SEC, nx=True
            )
            return bool(claimed)
        finally:
            await client.aclose()
    except Exception:  # noqa: BLE001
        return True


# What each chat was last told about each pipeline: the message later
# attempts reply under. Kept past a week so a chronic failure still threads.
_INCIDENT_PREFIX = "dp:telegram:incident:"
_INCIDENT_TTL_SEC = 8 * 24 * 3600


def _incident_key(route_key: str, destination_id, pipeline_id) -> str:
    return f"{_INCIDENT_PREFIX}{route_key}:{destination_id}:{pipeline_id}"


async def _incident(key: str) -> dict | None:
    """The open incident, or None — also when Redis is down, which only means
    the next alert opens a fresh message instead of replying."""
    try:
        import redis.asyncio as aioredis

        client = aioredis.from_url(str(settings.REDIS_URL), decode_responses=True)
        try:
            raw = await client.get(key)
        finally:
            await client.aclose()
        return json.loads(raw) if raw else None
    except Exception:  # noqa: BLE001
        return None


async def _keep_incident(key: str, value: dict | None) -> None:
    try:
        import redis.asyncio as aioredis

        client = aioredis.from_url(str(settings.REDIS_URL), decode_responses=True)
        try:
            if value is None:
                await client.delete(key)
            else:
                await client.set(key, json.dumps(value), ex=_INCIDENT_TTL_SEC)
        finally:
            await client.aclose()
    except Exception:  # noqa: BLE001
        logger.warning("operational_telegram_incident_store_failed", key=key)


# How serious the message is, which is what the reader reacts to first.
_SEVERITY_EMOJI = {
    "info": "ℹ️",
    "warning": "⚠️",
    "error": "❌",
    "critical": "🔥",
}


def _emoji_for(event: NotificationEvent, outcome: str) -> str:
    """Pick the icon from the event's severity, not from the run outcome.

    The icon used to be ✅ for a successful run and ❌ for everything else, so
    an advisory — a source that grew fourteen nullable columns, say — arrived
    looking like a broken pipeline. The operator reads the icon before the
    words, and being made to check something that needed no action is how a
    channel stops being trusted.
    """
    if outcome == "success":
        return "✅"
    if event.event_type == "PIPELINE_PARTIAL_SUCCESS":
        return "⚠️"
    return _SEVERITY_EMOJI.get(str(event.severity or "").lower(), "❌")


def format_message(event: NotificationEvent, outcome: str) -> str:
    """The Telegram text of an event, as HTML (`send_to_destinations(html=True)`)."""
    if event.event_type in BATCH_RUN_EVENTS:
        return format_batch_alert(event)
    if is_freshness_event(event):
        return format_freshness_alert(event)
    if is_period_audit_event(event):
        return format_period_audit_alert(event)
    emoji = _emoji_for(event, outcome)
    title = re.sub(r"^(?:✅|❌|⚠️|⚠)\s*", "", event.title)
    lines = [f"{emoji} <b>{_esc(title)}</b>"]
    if event.resource_name and event.resource_name not in title:
        lines.append(f"Đối tượng: {_esc(event.resource_name)}")
    if event.body:
        lines.append(_esc(event.body[:1600]))
    if event.action_url:
        url = event.action_url
        if url.startswith("/"):
            url = settings.APP_BASE_URL.rstrip("/") + "/" + url.lstrip("/")
        lines.append(f'<a href="{html.escape(url, quote=True)}">Mở chi tiết</a>')
    return "\n".join(lines)


def _esc(value) -> str:
    return html.escape(str(value), quote=False)


def _plain(text: str) -> str:
    return html.unescape(re.sub(r"<[^>]+>", "", text))


async def send_to_destinations(
    token: str,
    api_base: str,
    destinations,
    text: str,
    route_key: str,
    *,
    html_mode: bool = False,
    reply_to: int | None = None,
    silent: bool = False,
    receipts: dict | None = None,
) -> int:
    """POST `text` to each verified destination. Returns the number sent.

    `receipts`, when given, collects destination id -> Telegram message_id:
    an incident's later attempts reply to that message.
    """
    url = f"{api_base.rstrip('/')}/bot{token}/sendMessage"
    sent = 0
    for destination in destinations:
        if not destination.verified:
            logger.warning(
                "operational_telegram_unverified",
                route=route_key,
                destination_id=destination.id,
            )
            continue
        body = {"chat_id": destination.chat_id, "text": text,
                "disable_web_page_preview": True}
        if html_mode:
            body["parse_mode"] = "HTML"
        if silent:
            body["disable_notification"] = True
        if reply_to:
            # A deleted parent must not drop the update.
            body["reply_parameters"] = {"message_id": int(reply_to),
                                        "allow_sending_without_reply": True}
        # Retry transient failures only. A successful HTTP status is not
        # sufficient: Telegram may return {ok:false} in the response body.
        for attempt in range(3):
            transient = True
            try:
                async with httpx.AsyncClient(timeout=10) as client:
                    response = await client.post(url, json=body)
                payload = response.json()
                if response.status_code == 200 and payload.get("ok") is True:
                    sent += 1
                    if receipts is not None:
                        message_id = (payload.get("result") or {}).get("message_id")
                        if message_id:
                            receipts[str(destination.id)] = int(message_id)
                    break
                status = int(payload.get("error_code") or response.status_code)
                transient = status == 429 or status >= 500
                if status == 400 and body.get("parse_mode") and "entit" in str(payload.get("description", "")).lower():
                    # Markup Telegram cannot parse must not cost the alert.
                    body.pop("parse_mode")
                    body["text"] = _plain(text)
                    transient = True
                logger.warning("operational_telegram_failed", route=route_key,
                               destination_id=destination.id, status=status, attempt=attempt + 1)
            except Exception as exc:
                logger.warning("operational_telegram_exception", route=route_key,
                               destination_id=destination.id, error=type(exc).__name__, attempt=attempt + 1)
            if not transient or attempt == 2:
                break
            await asyncio.sleep(2 ** attempt)
    return sent


async def _dispatch_operational_event(
    db: AsyncSession, event: NotificationEvent, state: dict,
) -> dict:
    from app.services.etl_digest_policy import should_suppress_manual_event
    batch = is_batch_run_event(event)
    suppressed = await should_suppress_manual_event(db, event)
    # A manual run that fixes a scheduled failure is still news to the chat
    # that was told about the failure: let its success through, to close it.
    if suppressed and not (batch and event.event_type == "PIPELINE_SUCCESS"):
        return {**state, "status": "skipped", "reason": "manual_job"}
    # A failure the platform still retries, or a source that has not
    # published yet, is not something to act on now (see batch_message).
    held = batch_alert_hold(event) if batch else None
    if held:
        return {**state, "status": "skipped", "reason": held}
    # Advisory events still enter the user's inbox through NotificationService;
    # the daily digest groups them instead of sending one Telegram per crawl.
    if event.event_type == "SCHEMA_CHANGE":
        from app.services.etl_digest_policy import defer_schema_advisory, record_schema_advisory
        if await defer_schema_advisory(db, event):
            await record_schema_advisory(event)
            return {**state, "status": "digest"}
    mapped = route_for_event(event.event_type, event.event_metadata)
    if mapped is None:
        return {**state, "status": "skipped"}
    route_key, outcome = mapped
    enabled = not suppressed and await telegram_route_enabled(db, route_key, outcome)
    # With success messages muted, a success only ever closes an incident —
    # the recovery belongs to the failure alert, as with Alertmanager's
    # send_resolved — so it goes to the chats that get this route's failures.
    resolution_only = False
    if not enabled:
        if not (batch and event.event_type == "PIPELINE_SUCCESS"
                and await telegram_route_enabled(db, route_key, "failure")):
            return {**state, "status": "skipped"}
        resolution_only, outcome = True, "failure"
    # SR's older resolver has route-wide outcomes and accepts two arguments;
    # SS additionally filters each destination by outcome. Both deployments
    # use an explicit selected group for the new digest policy.
    token, api_base, destinations = await (
        resolve_telegram_route(db, route_key, outcome) if _ROUTE_SUPPORTS_OUTCOME
        else resolve_telegram_route(db, route_key)
    )
    if not token or not destinations:
        return {**state, "status": "skipped"}
    delivered = list(state.get("delivered_destinations") or [])
    failed = False
    for destination in destinations:
        if not destination.verified:
            continue
        if str(destination.id) in delivered:
            continue
        text, reply_to, silent, incident_key, keep = format_message(event, outcome), None, False, None, None
        if batch:
            incident_key = _incident_key(route_key, destination.id, event.resource_id)
            plan = plan_batch_message(event, await _incident(incident_key))
            if plan is None:
                if resolution_only:
                    continue  # nothing open in this chat; a success alone is not news
                # A success with success messages on, and nothing to close.
                silent = True
            else:
                text, reply_to, silent, keep = plan.text, plan.reply_to, plan.silent, plan.incident
        elif is_freshness_event(event):
            # Late data belongs to the same incident as the pipeline's failed
            # runs: one thread per pipeline, closed by its next success.
            incident_key = _incident_key(route_key, destination.id, event.resource_id)
            plan = plan_freshness_message(event, await _incident(incident_key))
            text, reply_to, silent, keep = plan.text, plan.reply_to, plan.silent, plan.incident
        elif is_period_audit_event(event):
            # One thread per audited table, closed by a quiet reply (batch_message).
            incident_key = _incident_key(route_key, destination.id, event.resource_id)
            plan = plan_period_audit_message(event, await _incident(incident_key))
            text, reply_to, silent, keep = plan.text, plan.reply_to, plan.silent, plan.incident
        # Deduplicate each run and destination independently. A second run
        # must not be suppressed by a previous failure on the same pipeline.
        delivery_key = f"{route_key}:{destination.id}"
        if not await _claim_send(event, delivery_key):
            # Another dispatcher may still be sending: do not label this a
            # successful delivery until it appears in the durable ledger.
            failed = True
            continue
        receipts: dict = {}
        sent = await send_to_destinations(
            token, api_base, [destination], text, route_key,
            html_mode=True, reply_to=reply_to, silent=silent, receipts=receipts,
        )
        if sent:
            if incident_key is not None:
                if keep is not None and keep.get("message_id") is None:
                    keep = {**keep, "message_id": receipts.get(str(destination.id))}
                await _keep_incident(
                    incident_key, keep if keep and keep.get("message_id") else None,
                )
            delivered.append(str(destination.id))
            state = {**state, "delivered_destinations": delivered}
            await _save_batch_delivery(event, state)
        else:
            failed = True
            # Failed deliveries are eligible for replay, never marked sent.
            try:
                import redis.asyncio as aioredis
                client = aioredis.from_url(str(settings.REDIS_URL), decode_responses=True)
                try:
                    await client.delete(_dedupe_key(event, delivery_key))
                finally:
                    await client.aclose()
            except Exception:
                logger.warning("operational_telegram_release_failed", route=route_key,
                               destination_id=destination.id)
    return {**state, "delivered_destinations": delivered,
            "status": "failed" if failed else "delivered"}


def _batch_run_id(event):
    if event.event_type not in {"PIPELINE_FAILED", "PIPELINE_PARTIAL_SUCCESS", "PIPELINE_SUCCESS"}:
        return None
    from uuid import UUID
    try:
        return UUID(str((event.event_metadata or {}).get("run_id")))
    except (ValueError, TypeError):
        return None


async def _load_batch_delivery(event):
    run_id = _batch_run_id(event)
    if run_id is None:
        return {}
    from app.core.database import AsyncSessionLocal
    from sqlalchemy import text as sql
    async with AsyncSessionLocal() as session:
        return dict((await session.execute(sql(
            "SELECT metadata->'batch_telegram' FROM pipeline_runs WHERE id=:id"
        ), {"id": run_id})).scalar() or {})


async def _save_batch_delivery(event, state):
    run_id = _batch_run_id(event)
    if run_id is None:
        return
    import json
    from app.core.database import AsyncSessionLocal
    from sqlalchemy import text as sql
    async with AsyncSessionLocal() as session:
        await session.execute(sql(
            "UPDATE pipeline_runs SET metadata=COALESCE(metadata, '{}'::jsonb) "
            "|| jsonb_build_object('batch_telegram', CAST(:state AS jsonb)) WHERE id=:id"
        ), {"id": run_id, "state": json.dumps(state)})
        await session.commit()


async def _dispatch_batch_locked(db: AsyncSession, event: NotificationEvent) -> None:
    state = await _load_batch_delivery(event)
    if state.get("status") in {"delivered", "skipped"}:
        return
    state = {**state, "version": 1, "status": "pending", "attempts": int(state.get("attempts") or 0) + 1}
    await _save_batch_delivery(event, state)
    try:
        result = await _dispatch_operational_event(db, event, state)
    except Exception:
        await _save_batch_delivery(event, {**state, "status": "failed"})
        raise
    await _save_batch_delivery(event, result)


async def dispatch_operational_event(db: AsyncSession, event: NotificationEvent) -> None:
    run_id = _batch_run_id(event)
    if run_id is None:
        await _dispatch_batch_locked(db, event)
        return
    from app.core.database import AsyncSessionLocal
    from sqlalchemy import text as sql
    async with AsyncSessionLocal() as lock_session:
        acquired = (await lock_session.execute(sql(
            "SELECT pg_try_advisory_xact_lock(hashtextextended(:key, 0))"
        ), {"key": f"batch-telegram:{run_id}"})).scalar()
        if acquired:
            await _dispatch_batch_locked(db, event)
