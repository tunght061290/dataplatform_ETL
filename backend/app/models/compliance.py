"""SQLAlchemy models for T1.4 masking + T2.8 access history (2026-05-16)."""
from __future__ import annotations

import uuid
from datetime import datetime
from typing import Optional

from sqlalchemy import DateTime, ForeignKey, Index, String, Text, UniqueConstraint
from sqlalchemy.dialects.postgresql import ARRAY, JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column
from sqlalchemy.sql import func

from app.core.database import Base


class MaskingPolicy(Base):
    """A named CASE-expression masking policy. Bound to tags via PolicyTagBinding."""

    __tablename__ = "masking_policies"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    name: Mapped[str] = mapped_column(String(255), nullable=False, unique=True)
    description: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    preset: Mapped[str] = mapped_column(String(50), nullable=False, default="full")
    # Params for parameterized presets (keep_first_n/keep_last_n/constant) —
    # e.g. {"n": 4} or {"value": "[ĐÃ ẨN]"}. NULL for fixed presets.
    preset_params: Mapped[Optional[dict]] = mapped_column(JSONB, nullable=True)
    custom_expression: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    bypass_roles: Mapped[list[str]] = mapped_column(
        ARRAY(String(50)), nullable=False, default=lambda: ["admin", "de"]
    )
    created_by: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("users.id", ondelete="SET NULL"),
        nullable=True,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )


class PolicyTagBinding(Base):
    """policy_id × tag_fqn binding — any column tagged auto-applies the policy."""

    __tablename__ = "policy_tag_bindings"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    policy_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("masking_policies.id", ondelete="CASCADE"),
        nullable=False,
    )
    tag_fqn: Mapped[str] = mapped_column(String(255), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    __table_args__ = (
        UniqueConstraint("policy_id", "tag_fqn", name="uq_policy_tag"),
        Index("idx_policy_tag_lookup", "tag_fqn"),
    )


class AccessHistory(Base):
    """T2.8 — per-query record of tables accessed (table-level, not column)."""

    __tablename__ = "access_history"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    query_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("query_history.id", ondelete="CASCADE"),
        nullable=True,
    )
    user_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("users.id", ondelete="SET NULL"),
        nullable=True,
    )
    tables_accessed: Mapped[list[str]] = mapped_column(
        ARRAY(String(255)), nullable=False, default=list
    )
    operation: Mapped[Optional[str]] = mapped_column(String(20), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    __table_args__ = (
        Index("idx_access_history_user_time", "user_id", "created_at"),
    )
