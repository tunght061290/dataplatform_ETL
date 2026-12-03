"""Pydantic schemas — Sprint F1."""
from __future__ import annotations

import re
from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

# [Module9 P1-7 2026-05-19] Telegram chat_id format check.
# Bot API trả integer; group/channel chat_id âm (prefix -100). Cho phép
# empty string để user clear binding qua PATCH.
_TELEGRAM_CHAT_ID_RE = re.compile(r"^-?\d+$")


# ── Enums ────────────────────────────────────────────────────────────────

EventType = Literal[
    "ALERT_FIRING",
    "ALERT_RESOLVED",
    "PIPELINE_FAILED",
    "PIPELINE_SUCCESS",
    "PIPELINE_FRESHNESS_LATE",
    # [Proposal 002 / 2026-05-28] Batch run completed with some tables
    # succeeded + some failed (per-table Iceberg post-mortem). Severity
    # warning — not a hard fail (data partially landed) but operator must
    # action via the "Retry failed tables" endpoint.
    "PIPELINE_PARTIAL_SUCCESS",
    "PIPELINE_FRESHNESS_LATE",
    "DQ_FAILED",
    "TRANSFORM_FAILED",
    "SCHEMA_CHANGE",
    # CDC M3 (2026-05-17 / D-121) — replication lag SLO + drift backlog.
    "CDC_LAG_WARNING",
    "CDC_LAG_ERROR",
    "CDC_PIPELINE_FAILED",
    "CDC_DRIFT_STALE",
    # I5 Ingest Reconciliation v1.1 (2026-05-19) — Camp B count diff alerting.
    # UNMATCH = src/dest counts disagreed beyond tolerance; ERROR = recon
    # query itself failed (source DB down, sqlglot reject at execute time).
    "RECONCILIATION_UNMATCH",
    "RECONCILIATION_ERROR",
    # Wave 1 Governance (Proposal 003 / 2026-05-28) — W5 DQ rule failure
    # notifies asset owner. Separate from DQ_FAILED (global broadcast)
    # because owner-scoped delivery needs throttling + mute lookup.
    "DQ_OWNER_ALERT",
    # Data Gov W4 (2026-06-10) — workflow chuẩn hoá metadata kẹt quá
    # WORKFLOW_STALE_DAYS: nhắc steward của bước đang chờ (scope=own).
    "METADATA_WORKFLOW_STALE",
    # Maker-checker tier-vang (2026-06-12) — cap quyen detective: gan
    # persona / cap permission ap NGAY + notify admin khac (kem nut thu
    # hoi). Matrix seed 089: admin scope=all.
    "GOVERNANCE_GRANT",
    # Generic direct-but-notified governance mutation.  This backs the
    # middle policy mode in Settings without pretending every change is a
    # permission grant.
    "GOVERNANCE_CHANGE",
    # Targeted maker-checker notifications. Unlike matrix broadcasts these
    # carry explicit recipient IDs resolved from the request policy snapshot.
    "APPROVAL_APPROVED",
    "APPROVAL_REJECTED",
]

Severity = Literal["info", "warning", "error", "critical"]
Channel = Literal["in_app", "email", "telegram"]
Scope = Literal["own", "all", "none"]


# ── Inbox ────────────────────────────────────────────────────────────────


class NotificationOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    event_type: str
    severity: Severity
    resource_type: str | None
    resource_id: str | None
    resource_name: str | None
    title: str
    body: str | None
    action_url: str | None
    event_metadata: dict[str, Any] = Field(default_factory=dict)
    channels_requested: list[str] = Field(default_factory=list)
    channels_dispatched: list[str] = Field(default_factory=list)
    channels_failed: list[str] = Field(default_factory=list)
    read_at: datetime | None
    dismissed_at: datetime | None
    created_at: datetime


class InboxResponse(BaseModel):
    total: int
    unread: int
    page: int
    size: int
    data: list[NotificationOut]


# ── Subscription / preferences ───────────────────────────────────────────


class WatchEntry(BaseModel):
    resource_type: str
    resource_id: str
    resource_name: str | None = None


class SubscriptionOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    telegram_chat_id: str | None = None
    telegram_verified: bool = False
    watch_list: list[WatchEntry] = Field(default_factory=list)
    mute_list: list[WatchEntry] = Field(default_factory=list)
    paused: bool = False
    paused_until: datetime | None = None

    @field_validator("telegram_verified", "paused", mode="before")
    @classmethod
    def _coerce_none_bool(cls, v: Any) -> bool:
        return bool(v) if v is not None else False

    @field_validator("watch_list", "mute_list", mode="before")
    @classmethod
    def _coerce_none_list(cls, v: Any) -> list:
        return v if v is not None else []


class ChannelStatusOut(BaseModel):
    """Delivery channels the platform has a server for (in-app always)."""

    email: bool
    telegram: bool


class SubscriptionUpdate(BaseModel):
    telegram_chat_id: str | None = None
    paused: bool | None = None
    paused_until: datetime | None = None

    @field_validator("telegram_chat_id")
    @classmethod
    def _validate_chat_id(cls, v: str | None) -> str | None:
        if v is None or v == "":
            return v
        if not _TELEGRAM_CHAT_ID_RE.match(v):
            raise ValueError(
                "Telegram chat_id phải là số nguyên (group chat có dấu trừ)."
            )
        return v


class VerifyTelegramResult(BaseModel):
    verified: bool
    error: str | None = None


# ── Subscription Matrix (admin) ──────────────────────────────────────────


class MatrixRowOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    role_name: str
    event_type: str
    scope: Scope
    enabled: bool
    updated_at: datetime


class MatrixRowUpdate(BaseModel):
    scope: Scope | None = None
    enabled: bool | None = None


class MatrixBulkUpdate(BaseModel):
    rows: list[MatrixBulkUpdateRow]


class MatrixBulkUpdateRow(BaseModel):
    id: UUID
    scope: Scope | None = None
    enabled: bool | None = None


MatrixBulkUpdate.model_rebuild()


# ── Internal event payload (passed to NotificationService.dispatch) ─────


_SAFE_URL_SCHEMES = {"http", "https"}


class NotificationEvent(BaseModel):
    """Shape used by event producers — service expands into per-user rows."""

    event_type: EventType
    severity: Severity
    resource_type: str | None = None
    resource_id: str | None = None
    resource_name: str | None = None
    owner_user_id: UUID | None = None
    # ``None`` = normal subscription-matrix routing. A list (including an
    # empty one) = deliver only to these active users, still honoring mute and
    # pause preferences. This prevents approval notices leaking to unrelated
    # admins when a gate is scoped to a steward role.
    recipient_user_ids: list[UUID] | None = None
    title: str
    body: str | None = None
    action_url: str | None = None
    event_metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("action_url")
    @classmethod
    def _validate_action_url(cls, v: str | None) -> str | None:
        if v is None:
            return v
        # Allow relative paths (start with /)
        if v.startswith("/"):
            return v
        # Reject dangerous schemes (javascript:, data:, vbscript:, etc.)
        from urllib.parse import urlparse

        parsed = urlparse(v)
        if parsed.scheme not in _SAFE_URL_SCHEMES:
            raise ValueError(
                f"action_url scheme '{parsed.scheme}' không được phép. "
                "Chỉ chấp nhận http://, https://, hoặc đường dẫn tương đối (/)."
            )
        return v
