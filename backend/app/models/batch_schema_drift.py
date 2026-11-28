"""Batch schema drift detection — 2026-05-28.

Mirror của CdcSchemaDrift nhưng simpler:
- Drift detect tại trigger time (so sánh source columns hiện tại vs
  pipeline_tables.source_schema_snapshot), KHÔNG inbox dài hạn — service
  vừa detect vừa quyết định ngay (auto-apply / block / version bump / warn).
- Bảng này lưu LỊCH SỬ phát hiện + quyết định để audit, không phải hàng
  đợi pending review (đó là role của CdcSchemaDrift).

Schema khớp migration 075_batch_schema_drift.
"""
import uuid
from datetime import datetime
from typing import Optional

from sqlalchemy import DateTime, ForeignKey, String, Text, func
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.core.database import Base


class BatchSchemaDrift(Base):
    __tablename__ = "batch_schema_drifts"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        server_default=func.gen_random_uuid(),
    )
    pipeline_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("pipelines.id", ondelete="CASCADE"),
        nullable=False,
    )
    pipeline_run_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("pipeline_runs.id", ondelete="SET NULL"),
        nullable=True,
    )
    source_schema: Mapped[Optional[str]] = mapped_column(String(128))
    source_table: Mapped[str] = mapped_column(String(128), nullable=False)
    sink_table: Mapped[str] = mapped_column(String(128), nullable=False)
    # add_column | drop_column | type_change | nullable_change
    change_type: Mapped[str] = mapped_column(String(32), nullable=False)
    column_name: Mapped[Optional[str]] = mapped_column(String(128))
    from_type: Mapped[Optional[str]] = mapped_column(String(64))
    to_type: Mapped[Optional[str]] = mapped_column(String(64))
    # additive | breaking
    severity: Mapped[str] = mapped_column(String(16), nullable=False)
    # warn | auto_applied | blocked | version_bumped | ignored
    resolution: Mapped[str] = mapped_column(String(32), nullable=False)
    status: Mapped[str] = mapped_column(
        String(16), nullable=False, default="detected", server_default="detected"
    )
    detected_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    message: Mapped[Optional[str]] = mapped_column(Text)
