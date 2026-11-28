"""FINAL_BATCH Section 69.5 — verification result audit trail.

One row per (job, attempt, check, domain) tuple, with source_value +
target_value as JSONB so mixed types (Decimal, timestamp, string) can
survive the round-trip without a bespoke encoder per aggregate kind.
"""
from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any, Optional

from sqlalchemy import (
    DateTime,
    Integer,
    String,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.core.database import Base


class BatchVerificationResult(Base):
    __tablename__ = "batch_verification_result"
    __table_args__ = (
        UniqueConstraint(
            "job_id",
            "attempt",
            "check_name",
            "check_version",
            "domain_key",
            name="uq_batch_verification_result_check",
        ),
    )

    verification_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    job_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), nullable=False
    )
    attempt: Mapped[int] = mapped_column(Integer, nullable=False)
    check_name: Mapped[str] = mapped_column(String(128), nullable=False)
    check_version: Mapped[str] = mapped_column(String(32), nullable=False)
    # NULL when the check applies to the whole table (no domain slice).
    # NOT-NULL default '' keeps the UNIQUE constraint usable per-PG rules.
    domain_key: Mapped[str] = mapped_column(
        String(256), nullable=False, default=""
    )
    source_value: Mapped[Optional[dict[str, Any]]] = mapped_column(JSONB)
    target_value: Mapped[Optional[dict[str, Any]]] = mapped_column(JSONB)
    status: Mapped[str] = mapped_column(String(16), nullable=False)  # pass|fail|skipped
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    finished_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True)
    )
    error_message: Mapped[Optional[str]] = mapped_column(Text)
