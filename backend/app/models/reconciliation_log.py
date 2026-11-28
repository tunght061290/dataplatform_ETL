"""ReconciliationLog — I1 Ingest Reconciliation v1.1.

Append-only log of source vs dest count reconciliations. One row per
reconciliation execution per pipeline. See migration 049 for the
schema rationale.
"""
import uuid
from datetime import datetime
from decimal import Decimal
from typing import Any, Optional

from sqlalchemy import (
    BigInteger,
    Boolean,
    DateTime,
    ForeignKey,
    Integer,
    Numeric,
    String,
    Text,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.core.database import Base


class ReconciliationLog(Base):
    __tablename__ = "reconciliation_log"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    log_time: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    pipeline_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("pipelines.id", ondelete="CASCADE"),
        nullable=False,
    )
    # Per-table FK added in migration 061. NULL on legacy rows or audit
    # rows written when reconciliation_enabled=False.
    pipeline_table_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("pipeline_tables.id", ondelete="SET NULL"),
        nullable=True,
    )
    system_name: Mapped[str] = mapped_column(String(255), nullable=False)
    table_name: Mapped[str] = mapped_column(String(255), nullable=False)
    sql_query: Mapped[Optional[str]] = mapped_column(Text)
    count_condition: Mapped[Optional[str]] = mapped_column(Text)
    count_source: Mapped[Optional[int]] = mapped_column(BigInteger)
    count_dest: Mapped[Optional[int]] = mapped_column(BigInteger)
    diff_count: Mapped[Optional[int]] = mapped_column(BigInteger)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    error_message: Mapped[Optional[str]] = mapped_column(Text)
    flag_scheduled: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default="false"
    )
    flag_backfill: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default="false"
    )
    duration_ms: Mapped[Optional[int]] = mapped_column(Integer)
    # Mig 063: what was actually compared. NULL on legacy rows.
    comparison_mode: Mapped[Optional[str]] = mapped_column(String(32))
    sample_percent: Mapped[Optional[Decimal]] = mapped_column(Numeric(5, 2))
    # Mig 127: the measurement protocol behind the verdict — counts on each
    # side and when, backlog before/after, capture vs source position, value
    # sample coverage. NULL for modes that do not record it.
    evidence: Mapped[Optional[dict[str, Any]]] = mapped_column(JSONB)
    source_checksum: Mapped[Optional[str]] = mapped_column(String(128))
    dest_checksum: Mapped[Optional[str]] = mapped_column(String(128))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
