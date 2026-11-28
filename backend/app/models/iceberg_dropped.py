"""SQLAlchemy model for iceberg_dropped_tables (T1.6 UNDROP trash)."""
from __future__ import annotations

import uuid
from datetime import datetime
from typing import Optional

from sqlalchemy import BigInteger, DateTime, ForeignKey, Index, String, Text
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column
from sqlalchemy.sql import func

from app.core.database import Base


class IcebergDroppedTable(Base):
    """Trash entry for a dropped Iceberg table. Admin can UNDROP within retention."""

    __tablename__ = "iceberg_dropped_tables"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
    )
    namespace: Mapped[str] = mapped_column(String(255), nullable=False)
    table_name: Mapped[str] = mapped_column(String(255), nullable=False)
    fqn: Mapped[str] = mapped_column(String(512), nullable=False)
    snapshot_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    metadata_location: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    schema_snapshot: Mapped[Optional[dict]] = mapped_column(JSONB, nullable=True)

    dropped_by: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("users.id", ondelete="SET NULL"),
        nullable=True,
    )
    dropped_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    restored_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    restored_by: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("users.id", ondelete="SET NULL"),
        nullable=True,
    )

    __table_args__ = (
        Index("idx_dropped_tables_fqn", "fqn"),
    )
