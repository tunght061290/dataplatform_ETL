"""SQLAlchemy models — alert_rules + alert_incidents (Sprint E1)."""
from __future__ import annotations

import uuid

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    Column,
    DateTime,
    ForeignKey,
    Integer,
    Numeric,
    String,
    Text,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB, UUID
from sqlalchemy.orm import relationship
from sqlalchemy.sql import func

from app.core.database import Base


class AlertRule(Base):
    __tablename__ = "alert_rules"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    name = Column(String(255), unique=True, nullable=False)
    display_name = Column(String(500))
    description = Column(Text)
    alert_type = Column(String(50), nullable=False)
    promql_query = Column(Text, nullable=False)
    comparison_op = Column(String(10), nullable=False)
    threshold = Column(Numeric(precision=20, scale=6), nullable=False)
    duration_seconds = Column(Integer, default=60)
    evaluation_interval = Column(Integer, default=60)
    scope = Column(JSONB, default=dict)
    severity = Column(String(20), nullable=False, default="warning")
    channels = Column(ARRAY(String(20)), default=lambda: ["in_app"])
    enabled = Column(Boolean, default=True)
    last_evaluated_at = Column(DateTime(timezone=True))
    last_triggered_at = Column(DateTime(timezone=True))
    pending_since = Column(DateTime(timezone=True))
    current_state = Column(String(20), default="ok")
    created_by = Column(UUID(as_uuid=True), ForeignKey("users.id"))
    updated_by = Column(UUID(as_uuid=True), ForeignKey("users.id"))
    created_at = Column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    updated_at = Column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )

    incidents = relationship(
        "AlertIncident",
        back_populates="rule",
        cascade="all, delete-orphan",
        lazy="selectin",
    )

    __table_args__ = (
        CheckConstraint(
            "alert_type IN ('job_failed','job_duration','sla_breach',"
            "'row_anomaly','no_data','system_resource','dq_drop',"
            "'custom_promql')",
            name="ck_alert_rules_type",
        ),
        CheckConstraint(
            "severity IN ('info','warning','error','critical')",
            name="ck_alert_rules_severity",
        ),
        CheckConstraint(
            "current_state IN ('ok','pending','firing','resolved')",
            name="ck_alert_rules_state",
        ),
        CheckConstraint(
            "comparison_op IN ('>','<','>=','<=','==','!=')",
            name="ck_alert_rules_op",
        ),
    )


class AlertIncident(Base):
    __tablename__ = "alert_incidents"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    rule_id = Column(
        UUID(as_uuid=True),
        ForeignKey("alert_rules.id", ondelete="CASCADE"),
        nullable=False,
    )
    triggered_at = Column(DateTime(timezone=True), nullable=False)
    resolved_at = Column(DateTime(timezone=True))
    trigger_value = Column(Numeric(precision=20, scale=6))
    trigger_labels = Column(JSONB)
    severity_snapshot = Column(String(20), nullable=False)
    message = Column(Text)
    notification_sent = Column(Boolean, default=False)
    notification_channels_dispatched = Column(
        ARRAY(String(20)), default=list
    )
    acknowledged_by = Column(UUID(as_uuid=True), ForeignKey("users.id"))
    acknowledged_at = Column(DateTime(timezone=True))

    rule = relationship("AlertRule", back_populates="incidents")
