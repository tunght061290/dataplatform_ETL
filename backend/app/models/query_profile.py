"""SQLAlchemy model for query_profiles (T1.1 Query Profile Visualizer)."""
from __future__ import annotations

import uuid
from datetime import datetime
from typing import Optional

from sqlalchemy import BigInteger, DateTime, ForeignKey, Index, Text
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column
from sqlalchemy.sql import func

from app.core.database import Base


class QueryProfile(Base):
    """StarRocks EXPLAIN ANALYZE output for a captured query."""

    __tablename__ = "query_profiles"

    query_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("query_history.id", ondelete="CASCADE"),
        primary_key=True,
    )
    plan_text: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    profile_json: Mapped[Optional[dict]] = mapped_column(JSONB, nullable=True)
    bytes_scanned: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    rows_in: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    rows_out: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    __table_args__ = (
        Index("idx_query_profiles_created", "created_at"),
    )
