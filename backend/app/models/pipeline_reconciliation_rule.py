"""PipelineReconciliationRule — per-table recon rule for multi-table pipelines.

Migration 061 introduced this so a pipeline with N tables in pipeline_tables
can have N independent count comparison rules. Legacy single-SQL fields on
`pipelines` (count_source_sql/count_condition) are kept for backward compat
and used as a fallback when no rows exist here.

Mode semantics
--------------
- 'auto'   : service derives `SELECT COUNT(*)` SQL at runtime from
             pipeline_tables.sync_mode + watermark_column (see recon_auto_sql.py).
             count_source_sql / count_condition must be NULL.
- 'custom' : operator supplies both SQL strings explicitly. CHECK constraint
             at DB level enforces both NOT NULL (see migration 061).
"""
import uuid
from datetime import datetime
from decimal import Decimal
from typing import Any, Optional

from sqlalchemy import (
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


class PipelineReconciliationRule(Base):
    __tablename__ = "pipeline_reconciliation_rules"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    pipeline_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("pipelines.id", ondelete="CASCADE"),
        nullable=False,
    )
    pipeline_table_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("pipeline_tables.id", ondelete="CASCADE"),
        nullable=False,
    )
    mode: Mapped[str] = mapped_column(
        String(20), nullable=False, default="auto", server_default="auto"
    )
    # Mig 063: 'count' | 'checksum' | 'sampled_checksum'. Defaults to 'count'
    # to preserve existing rule behaviour. See recon_auto_sql.derive_*.
    comparison_mode: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default="count",
        server_default="count",
    )
    # Required ONLY when comparison_mode == 'sampled_checksum'. CHECK at DB.
    sample_percent: Mapped[Optional[Decimal]] = mapped_column(Numeric(5, 2))
    # JSONB array of column names. NULL/empty → executor picks all non-PK
    # columns from pipeline_tables.columns at runtime.
    # `none_as_null=True` is important: SQLAlchemy's JSON/JSONB type otherwise
    # serializes Python None as JSON null. The DB CHECK allows SQL NULL or a
    # JSON array, but correctly rejects JSON null.
    checksum_columns: Mapped[Optional[Any]] = mapped_column(
        JSONB(none_as_null=True)
    )
    count_source_sql: Mapped[Optional[str]] = mapped_column(Text)
    count_condition: Mapped[Optional[str]] = mapped_column(Text)
    # NULL → fall back to pipelines.cdc_tolerance_seconds → 300s default
    tolerance_seconds: Mapped[Optional[int]] = mapped_column(Integer)
    enabled: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default="true"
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
