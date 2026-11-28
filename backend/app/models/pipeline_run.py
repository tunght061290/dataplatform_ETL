"""PipelineRun model — M2 Ingestion run history.

Schema theo docs/02_DATABASE_SCHEMA.md mục pipeline_runs.
status:        pending | running | success | failed | canceled
triggered_by:  schedule | manual | event

Phase 3.4: thêm bytes_read/bytes_written cho real-time throughput display.
"""
import uuid
from datetime import datetime
from typing import Optional

from typing import Any

from sqlalchemy import (
    BigInteger,
    Boolean,
    DateTime,
    ForeignKey,
    Integer,
    String,
    Text,
    func,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.core.database import Base


class PipelineRun(Base):
    __tablename__ = "pipeline_runs"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    pipeline_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("pipelines.id", ondelete="CASCADE"),
        nullable=False,
    )
    run_number: Mapped[int] = mapped_column(Integer, nullable=False)
    dagster_run_id: Mapped[Optional[str]] = mapped_column(String(100))

    status: Mapped[str] = mapped_column(
        String(20), nullable=False, default="pending", server_default="pending"
    )
    triggered_by: Mapped[str] = mapped_column(
        String(20), nullable=False, default="schedule", server_default="schedule"
    )
    triggered_by_user: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id")
    )

    started_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    # [2026-06-23] Thời điểm SeaTunnel BẮT ĐẦU ghi data thực sự (first non-zero
    # rows_written hoặc first committed snapshot). Khác `started_at` (thời
    # điểm submit Dagster run): tính rec/s loại bỏ overhead 30-60s pre-submit
    # (numeric profile probe, truncate, submit SeaTunnel) — vốn làm con số
    # throughput hiển thị sai thấp 2-5×. NULL = chưa thấy data flow.
    data_started_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True)
    )
    finished_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    duration_seconds: Mapped[Optional[int]] = mapped_column(Integer)
    # [088 / 2026-06-11 liveness] Nhịp tim của ingest poll loop (~30s/lần khi
    # op còn sống). Sweeper + FE stuck-banner dùng để phân biệt "run dài hợp
    # lệ" vs "op chết thật" — thay vì đoán theo tuổi (sự cố b4c38dcd: batch
    # 2h13' hợp lệ bị reap ở phút 60). NULL = run cũ / chưa có heartbeat.
    heartbeat_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True)
    )

    rows_read: Mapped[int] = mapped_column(BigInteger, default=0, server_default="0")
    rows_written: Mapped[int] = mapped_column(
        BigInteger, default=0, server_default="0"
    )
    rows_errored: Mapped[int] = mapped_column(
        BigInteger, default=0, server_default="0"
    )
    bytes_read: Mapped[Optional[int]] = mapped_column(BigInteger)
    bytes_written: Mapped[Optional[int]] = mapped_column(BigInteger)

    # D-028 multi-table counters — NULL cho legacy single-table runs.
    total_tables: Mapped[Optional[int]] = mapped_column(Integer)
    tables_succeeded: Mapped[Optional[int]] = mapped_column(Integer)
    tables_failed: Mapped[Optional[int]] = mapped_column(Integer)

    error_message: Mapped[Optional[str]] = mapped_column(Text)
    log_content: Mapped[Optional[str]] = mapped_column(Text)

    # [Proposal 002 / mig 076] Retry lineage. Parent FK = SET NULL so retention
    # cleanup of the parent run doesn't cascade-delete the retry child (audit
    # trail must outlive the source). `is_retry` is a denormalised marker so
    # the FE can render the "↑ Chạy lại từ run #N" banner without a join;
    # `retry_of_table_ordinals` records which `pipeline_tables.ordinal` values
    # were re-run (subset of the parent's total).
    parent_run_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("pipeline_runs.id", ondelete="SET NULL"),
        nullable=True,
    )
    is_retry: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default="false"
    )
    retry_of_table_ordinals: Mapped[Optional[list[int]]] = mapped_column(
        ARRAY(Integer), nullable=True
    )

    # [M1a Source Readiness — mig 057] Free-form JSONB metadata bag. Hiện chứa
    # `{"readiness": {"attempts": [...], "ready": bool, "failed_check_id":
    # uuid|null, "elapsed_s": int}}` (RC-5). Để JSONB free-form vì các phase
    # sau có thể append (vd reconciliation, lineage hint) mà không cần migration.
    run_metadata: Mapped[Optional[dict[str, Any]]] = mapped_column(
        "metadata", JSONB, nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
