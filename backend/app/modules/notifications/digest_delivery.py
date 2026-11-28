"""Durable send/edit delivery for scheduled ETL summaries.

The ledger is deliberately outside SettingsService's configuration cache. A
transaction advisory lock serializes each report/destination; separate short
transactions persist intent before Telegram and its acknowledgement afterwards.
Telegram has no idempotency key: a timeout or a crash after acceptance can still
produce a duplicate on retry. Attempts are bounded per revision for that reason.
"""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import logging
import re
from typing import Any

import httpx
from sqlalchemy import select, text as sql
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
import structlog

from app.modules.settings.models import SystemSetting

from .dispatchers.channel_config import (
    TelegramDestination,
    _destinations,
    _load_section,
    resolve_telegram_route,
)

logger = structlog.get_logger(__name__)
LEDGER_SECTION = "etl_digest_delivery"
MAX_ATTEMPTS = 3


class _TelegramTokenFilter(logging.Filter):
    """httpx logs full request URLs independently of our redacted logger."""

    def filter(self, record: logging.LogRecord) -> bool:
        message = record.getMessage()
        if "/bot" in message:
            record.msg = re.sub(r"/bot[^/\s\"'<>]+", "/bot<redacted>", message)
            record.args = ()
        return True


for _logger_name in ("httpx", "httpcore.http11", "httpcore.http2"):
    logging.getLogger(_logger_name).addFilter(_TelegramTokenFilter())


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _stamp() -> str:
    return _now().isoformat()


def _ledger_key(report_key: str, report_date: str, scope: str, destination_id: str) -> str:
    identity = json.dumps(
        [report_key, report_date, scope, destination_id], ensure_ascii=False,
        separators=(",", ":"),
    )
    return hashlib.sha256(identity.encode()).hexdigest()


async def resolve_digest_destinations(
    db: AsyncSession,
    *,
    route_key: str = "infra",
    destination_ids: list[str] | None = None,
) -> tuple[str, str, list[TelegramDestination]]:
    """Use an existing route or explicit configured destinations.

    No outcome is supplied: a scheduled all-green summary remains deliverable
    when routine per-pipeline success notifications have been disabled. Explicit
    empty IDs mean nobody; explicit IDs never bypass enabled/verified checks.
    """
    token, api_base, destinations = await resolve_telegram_route(db, route_key)
    if destination_ids is not None:
        section = await _load_section(db, "telegram")
        selected = {str(item) for item in destination_ids}
        destinations = [
            item for item in _destinations(section, token)
            if item.enabled and item.id in selected
        ]
    # Aliases for the same chat must not receive two identical summaries.
    by_chat: dict[str, TelegramDestination] = {}
    for destination in destinations:
        previous = by_chat.get(destination.chat_id)
        if previous is None or (destination.verified and not previous.verified):
            by_chat[destination.chat_id] = destination
    return token, api_base, list(by_chat.values())


@asynccontextmanager
async def _report_lock(key: str):
    from app.core.database import AsyncSessionLocal

    async with AsyncSessionLocal() as session:
        acquired = (await session.execute(sql(
            "SELECT pg_try_advisory_xact_lock(hashtextextended(:key, 0))"
        ), {"key": f"etl-digest:{key}"})).scalar()
        # Leaving this session rolls back the lock transaction. Ledger writes
        # must use a different session so they do not release this lock.
        yield bool(acquired)


async def _load_delivery(key: str) -> dict[str, Any]:
    from app.core.database import AsyncSessionLocal

    async with AsyncSessionLocal() as session:
        value = (await session.execute(select(SystemSetting.value).where(
            SystemSetting.section == LEDGER_SECTION,
            SystemSetting.key == key,
        ))).scalar_one_or_none()
        return dict(value or {})


async def _save_delivery(key: str, state: dict[str, Any]) -> None:
    from app.core.database import AsyncSessionLocal

    async with AsyncSessionLocal() as session:
        statement = insert(SystemSetting).values(
            section=LEDGER_SECTION, key=key, value=state, is_secret=False,
            description="Durable ETL digest delivery acknowledgement",
        )
        await session.execute(statement.on_conflict_do_update(
            index_elements=[SystemSetting.section, SystemSetting.key],
            set_={"value": state, "updated_at": _now()},
        ))
        await session.commit()


def _public_state(state: dict[str, Any]) -> dict[str, Any]:
    # Do not return Telegram response descriptions, credentials or chat IDs.
    keys = (
        "status", "reason", "revision", "message_id", "attempts", "sent_at",
        "updated_at", "last_attempt_at", "retry_at", "operation",
    )
    return {key: state[key] for key in keys if key in state}


async def _telegram_request(
    token: str, api_base: str, destination: TelegramDestination,
    message: str, message_id: int | None, *,
    reply_to: int | None = None, silent: bool = False,
) -> dict[str, Any]:
    """Return a small, redacted provider outcome; never expose a request URL."""
    operation = "editMessageText" if message_id is not None else "sendMessage"
    body: dict[str, Any] = {
        "chat_id": destination.chat_id, "text": message,
        "disable_web_page_preview": True,
    }
    if message_id is not None:
        body["message_id"] = message_id
    else:
        if silent:
            body["disable_notification"] = True
        if reply_to:
            # A deleted parent must not drop the follow-up.
            body["reply_parameters"] = {"message_id": int(reply_to),
                                        "allow_sending_without_reply": True}
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            response = await client.post(
                f"{api_base.rstrip('/')}/bot{token}/{operation}", json=body,
            )
        payload = response.json()
        if not isinstance(payload, dict):
            return {"ok": False, "reason": "invalid_response", "transient": True}
        if response.status_code == 200 and payload.get("ok") is True:
            result = payload.get("result")
            acknowledged_id = result.get("message_id") if isinstance(result, dict) else None
            acknowledged_id = acknowledged_id or message_id
            if isinstance(acknowledged_id, int) and acknowledged_id > 0:
                return {"ok": True, "message_id": acknowledged_id}
            return {"ok": False, "reason": "missing_message_id", "transient": True}
        status = int(payload.get("error_code") or response.status_code)
        description = str(payload.get("description") or "").lower()
        if message_id is not None and status == 400:
            if "message is not modified" in description:
                return {"ok": True, "message_id": message_id}
            if "message to edit not found" in description or "message can't be edited" in description:
                return {"ok": False, "reason": "message_missing", "replace": True}
        parameters = payload.get("parameters") or {}
        retry_after = parameters.get("retry_after") if isinstance(parameters, dict) else None
        return {
            "ok": False, "reason": f"telegram_{status}",
            "transient": status == 429 or status >= 500,
            "retry_after": max(0, min(int(retry_after or 0), 86400)),
        }
    except Exception as exc:  # noqa: BLE001 — HTTP exceptions can include the token URL.
        logger.warning("etl_digest_transport_failed", error_type=type(exc).__name__)
        return {"ok": False, "reason": "transport_error", "transient": True}


async def _deliver_one(
    key: str, *, report_key: str, report_date: str, scope: str,
    token: str, api_base: str, destination: TelegramDestination, message: str,
    retry: bool, reply_to: int | None = None, silent: bool = False,
) -> tuple[str, dict[str, Any]]:
    async with _report_lock(key) as acquired:
        if not acquired:
            return "pending", {"status": "pending", "reason": "worker_busy"}
        state = await _load_delivery(key)
        content_hash = hashlib.sha256(message.encode()).hexdigest()
        fingerprint = hashlib.sha256(f"{token}|{destination.chat_id}".encode()).hexdigest()
        same_destination = state.get("destination_fingerprint") == fingerprint
        if state.get("content_hash") == content_hash and same_destination and state.get("message_id"):
            # A failed newer revision may have been reverted to the last ack.
            state.update(status="delivered", reason=None, desired_hash=content_hash)
            await _save_delivery(key, state)
            return "unchanged", _public_state(state)
        new_revision = state.get("desired_hash") != content_hash or not same_destination
        if new_revision:
            state = {
                **state, "version": 1, "report_key": report_key,
                "report_date": report_date, "scope": scope,
                "destination_id": destination.id,
                "destination_fingerprint": fingerprint,
                "desired_hash": content_hash,
                "revision": int(state.get("revision") or 0) + 1,
                "attempts": 0, "retry_at": None,
            }
            if not same_destination:
                for field in ("message_id", "content_hash", "sent_at"):
                    state.pop(field, None)
        if retry:
            state.update(attempts=0, retry_at=None)
        if int(state.get("attempts") or 0) >= MAX_ATTEMPTS:
            state.update(status="failed", reason=state.get("reason") or "retry_exhausted")
            await _save_delivery(key, state)
            return "failed", _public_state(state)
        retry_at = state.get("retry_at")
        if retry_at and datetime.fromisoformat(retry_at) > _now():
            return "pending", _public_state(state)
        if state.get("status") == "failed" and not new_revision and not retry and not state.get("transient"):
            return "failed", _public_state(state)
        was_edit = bool(state.get("message_id"))
        while int(state.get("attempts") or 0) < MAX_ATTEMPTS:
            state.update(
                status="pending", reason=None, retry_at=None,
                attempts=int(state.get("attempts") or 0) + 1,
                last_attempt_at=_stamp(),
                operation="edit" if state.get("message_id") else "send",
            )
            # If persisting intent fails, no external send is attempted.
            await _save_delivery(key, state)
            options: dict[str, Any] = {}
            if reply_to:
                options["reply_to"] = reply_to
            if silent:
                options["silent"] = True
            outcome = await _telegram_request(
                token, api_base, destination, message, state.get("message_id"), **options,
            )
            if outcome.get("ok"):
                stamp = _stamp()
                state.update(
                    status="delivered", reason=None,
                    message_id=outcome["message_id"], content_hash=content_hash,
                    sent_at=state.get("sent_at") or stamp, updated_at=stamp,
                    transient=False, retry_at=None,
                )
                # A DB failure here deliberately propagates: the pending row
                # remains visibly unacknowledged, despite possible acceptance.
                await _save_delivery(key, state)
                return "updated" if was_edit else "delivered", _public_state(state)
            if outcome.get("replace"):
                for field in ("message_id", "content_hash", "sent_at"):
                    state.pop(field, None)
                state.update(status="pending", reason="message_missing", transient=True)
                await _save_delivery(key, state)
                continue
            state.update(
                status="failed", reason=outcome["reason"],
                transient=bool(outcome.get("transient")),
            )
            delay = int(outcome.get("retry_after") or 0)
            if delay:
                state["retry_at"] = (_now() + timedelta(seconds=delay)).isoformat()
            await _save_delivery(key, state)
            if not outcome.get("transient") or state["attempts"] >= MAX_ATTEMPTS:
                break
            if delay:
                # Telegram's Retry-After is persisted, not shortened to send
                # again too early or allowed to block the scheduler for minutes.
                state["status"] = "pending"
                await _save_delivery(key, state)
                return "pending", _public_state(state)
            await asyncio.sleep(2 ** (state["attempts"] - 1))
        state.update(status="failed", reason=state.get("reason") or "retry_exhausted")
        await _save_delivery(key, state)
        return "failed", _public_state(state)


async def _skip_one(
    key: str, *, report_key: str, report_date: str, scope: str,
    destination_id: str, reason: str,
) -> tuple[str, dict[str, Any]]:
    async with _report_lock(key) as acquired:
        if not acquired:
            return "pending", {"status": "pending", "reason": "worker_busy"}
        state = await _load_delivery(key)
        state.update(
            version=1, report_key=report_key, report_date=report_date,
            scope=scope, destination_id=destination_id,
            status="skipped", reason=reason, updated_at=_stamp(),
        )
        await _save_delivery(key, state)
        return "skipped", _public_state(state)


async def deliver_digest(
    db: AsyncSession,
    *,
    report_key: str,
    report_date: date | str,
    scope: str,
    text: str,
    route_key: str = "infra",
    destination_ids: list[str] | None = None,
    retry: bool = False,
    reply_to_report_key: str | None = None,
    silent: bool = False,
) -> dict[str, Any]:
    """Send one report or edit its previously acknowledged Telegram message.

    Use a stable report key/date/scope and deterministic text across scheduler
    ticks. A changed text starts a new bounded revision; identical acknowledged
    text sends nothing, including after process restarts. ``retry=True`` is an
    explicit operator replay of an exhausted revision, never a scheduler default.
    ``reply_to_report_key`` sends a first message as a reply to the same day's
    and scope's message of that report in each chat; ``silent`` sends it
    without sound. Neither applies to later edits.
    """
    report_date = report_date.isoformat() if isinstance(report_date, date) else str(report_date)
    if not report_key or not scope or not text.strip():
        raise ValueError("report_key, scope and text are required")
    # Keep an oversized report visibly failed instead of silently truncating its
    # last exceptions. Formatters should reserve space below Telegram's limit.
    if len(text.encode("utf-16-le")) // 2 > 4096:
        raise ValueError("Digest text exceeds Telegram's 4096-character limit")
    token, api_base, destinations = await resolve_digest_destinations(
        db, route_key=route_key, destination_ids=destination_ids,
    )
    result: dict[str, Any] = {
        "status": "skipped", "delivered": 0, "updated": 0, "unchanged": 0,
        "failed": 0, "pending": 0, "skipped": 0, "destinations": {},
    }
    if not destinations:
        result.update(reason="no_destinations", skipped=1)
        return result
    for destination in destinations:
        key = _ledger_key(report_key, report_date, scope, destination.id)
        if not token or not destination.verified:
            reason = "missing_token" if not token else "unverified_destination"
            category, state = await _skip_one(
                key, report_key=report_key, report_date=report_date,
                scope=scope, destination_id=destination.id, reason=reason,
            )
        else:
            reply_to = None
            if reply_to_report_key:
                parent = await _load_delivery(_ledger_key(
                    reply_to_report_key, report_date, scope, destination.id,
                ))
                reply_to = parent.get("message_id") if isinstance(parent.get("message_id"), int) else None
            category, state = await _deliver_one(
                key, report_key=report_key, report_date=report_date, scope=scope,
                token=token, api_base=api_base, destination=destination,
                message=text, retry=retry, reply_to=reply_to, silent=silent,
            )
        result[category] += 1
        result["destinations"][destination.id] = {"name": destination.name, **state}
    if result["failed"]:
        result["status"] = "failed"
    elif result["pending"]:
        result["status"] = "pending"
    elif result["skipped"]:
        result["status"] = "partial" if result["delivered"] + result["updated"] + result["unchanged"] else "skipped"
    else:
        result["status"] = "delivered"
    return result
