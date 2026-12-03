"""Control-plane registry for timestamp-folder snapshot observations."""
import uuid
from datetime import datetime
from typing import Any, Optional

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.core.database import Base


class SnapshotInstance(Base):
    __tablename__ = "snapshot_instances"
    __table_args__ = (
        UniqueConstraint(
            "pipeline_id", "snapshot_key", name="uq_snapshot_pipeline_key"
        ),
        # Any delivery time HHMM (migration 124); it was 1200/2300 only.
        CheckConstraint(
            "snapshot_window ~ '^([01][0-9]|2[0-3])[0-5][0-9]$'", name="ck_snapshot_window"
        ),
        CheckConstraint(
            "state IN ('discovered','waiting_files','ready','validated',"
            "'legacy_success','gold_running','gold_success','gold_failed',"
            "'validation_failed','missing')",
            name="ck_snapshot_state",
        ),
        Index("idx_snapshot_pipeline_observed", "pipeline_id", "observed_at"),
        Index("idx_snapshot_pipeline_state", "pipeline_id", "state"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    pipeline_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("pipelines.id", ondelete="CASCADE"),
        nullable=False,
    )
    snapshot_key: Mapped[str] = mapped_column(String(15), nullable=False)
    # Physical name avoids PostgreSQL reserved keyword WINDOW while the ORM/API
    # keeps the concise ``window`` contract.
    window: Mapped[str] = mapped_column("snapshot_window", String(4), nullable=False)
    source_path: Mapped[str] = mapped_column(Text, nullable=False)
    state: Mapped[str] = mapped_column(
        String(32), nullable=False, default="discovered", server_default="discovered"
    )
    manifest_hash: Mapped[Optional[str]] = mapped_column(String(128))
    schema_hash: Mapped[Optional[str]] = mapped_column(String(128))
    table_count: Mapped[Optional[int]] = mapped_column(Integer)
    column_count: Mapped[Optional[int]] = mapped_column(Integer)
    source_row_count: Mapped[Optional[int]] = mapped_column(BigInteger)
    target_row_count: Mapped[Optional[int]] = mapped_column(BigInteger)
    diff_count: Mapped[Optional[int]] = mapped_column(BigInteger)
    dq_error_count: Mapped[Optional[int]] = mapped_column(BigInteger)
    observed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    ready_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    completed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    snapshot_metadata: Mapped[dict[str, Any]] = mapped_column(
        "metadata",
        JSONB,
        nullable=False,
        default=dict,
        server_default=text("'{}'::jsonb"),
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


class SnapshotFile(Base):
    __tablename__ = "snapshot_files"
    __table_args__ = (
        UniqueConstraint("snapshot_id", "file_name", name="uq_snapshot_file_name"),
        CheckConstraint(
            "state IN ('observed','stable','validated','loading','reconciled',"
            "'load_failed','mismatch','invalid','missing')",
            name="ck_snapshot_file_state",
        ),
        Index("idx_snapshot_file_snapshot", "snapshot_id"),
        Index("idx_snapshot_file_table", "source_table"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    snapshot_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("snapshot_instances.id", ondelete="CASCADE"),
        nullable=False,
    )
    source_table: Mapped[str] = mapped_column(String(255), nullable=False)
    file_name: Mapped[str] = mapped_column(String(512), nullable=False)
    size_bytes: Mapped[Optional[int]] = mapped_column(BigInteger)
    modified_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    row_count: Mapped[Optional[int]] = mapped_column(BigInteger)
    column_count: Mapped[Optional[int]] = mapped_column(Integer)
    state: Mapped[str] = mapped_column(
        String(32), nullable=False, default="observed", server_default="observed"
    )
    error_message: Mapped[Optional[str]] = mapped_column(Text)
    file_metadata: Mapped[dict[str, Any]] = mapped_column(
        "metadata",
        JSONB,
        nullable=False,
        default=dict,
        server_default=text("'{}'::jsonb"),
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
