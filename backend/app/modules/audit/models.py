"""SQLAlchemy model — Sprint G1.

audit_logs: persistent audit trail. Append-only.
"""
from __future__ import annotations

import uuid

from sqlalchemy import (
    CheckConstraint,
    Column,
    DateTime,
    Float,
    Integer,
    Index,
    String,
    Text,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB, UUID
from sqlalchemy.sql import func

from app.core.database import Base


class AuditLog(Base):
    __tablename__ = "audit_logs"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)

    # WHO
    user_id = Column(UUID(as_uuid=True), nullable=True)
    username = Column(String(255), nullable=True)
    user_roles = Column(ARRAY(String()), nullable=True)
    client_ip = Column(String(64), nullable=True)
    user_agent = Column(Text, nullable=True)
    session_id = Column(String(128), nullable=True)

    # WHAT
    event_type = Column(String(64), nullable=False)
    event_category = Column(String(32), nullable=False)
    severity = Column(String(16), nullable=False, default="info")
    status = Column(String(16), nullable=False, default="success")

    # TARGET
    resource_type = Column(String(64), nullable=True)
    # 2026-05-25 audit pass 3 BE-P0-1 — widened 255→512 via migration 066.
    # OM 4-part FQNs routinely approach 200+ chars; combined with banking
    # naming conventions (long business-domain prefixes), 255 silently
    # rolled back the approval tx mid-flush, leaving OM mutated but
    # approval_requests reverted to 'pending'.
    resource_id = Column(String(512), nullable=True)
    resource_name = Column(String(512), nullable=True)

    # DETAILS
    action = Column(String(64), nullable=True)
    http_method = Column(String(8), nullable=True)
    http_path = Column(String(512), nullable=True)
    http_status = Column(Integer, nullable=True)
    duration_ms = Column(Float, nullable=True)
    message = Column(Text, nullable=True)
    error_code = Column(String(64), nullable=True)
    event_metadata = Column("metadata", JSONB, nullable=True)
    changes = Column(JSONB, nullable=True)

    # TIME
    created_at = Column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )

    __table_args__ = (
        CheckConstraint(
            "event_category IN ('auth','data','query','admin','system','security')",
            name="ck_audit_event_category",
        ),
        CheckConstraint(
            "severity IN ('info','warning','error','critical')",
            name="ck_audit_severity",
        ),
        CheckConstraint(
            "status IN ('success','failure','denied')",
            name="ck_audit_status",
        ),
        Index("ix_audit_logs_created_at", "created_at"),
        Index("ix_audit_logs_user_id", "user_id"),
        Index("ix_audit_logs_event_type", "event_type"),
        Index("ix_audit_logs_resource", "resource_type", "resource_id"),
        Index("ix_audit_logs_severity", "severity"),
        Index("ix_audit_logs_status", "status"),
    )
