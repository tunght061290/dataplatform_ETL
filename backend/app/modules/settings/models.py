"""SQLAlchemy model — Sprint G3."""
from __future__ import annotations

import uuid

from sqlalchemy import Boolean, Column, DateTime, Index, String, Text, UniqueConstraint
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.sql import func

from app.core.database import Base


class SystemSetting(Base):
    __tablename__ = "system_settings"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    section = Column(String(64), nullable=False)
    key = Column(String(128), nullable=False)
    value = Column(JSONB, nullable=False)
    is_secret = Column(Boolean, nullable=False, default=False)
    description = Column(Text, nullable=True)
    updated_by = Column(UUID(as_uuid=True), nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at = Column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )

    __table_args__ = (
        UniqueConstraint("section", "key", name="uq_system_settings_section_key"),
        Index("ix_system_settings_section", "section"),
    )
