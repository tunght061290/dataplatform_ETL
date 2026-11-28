"""SQLAlchemy models — Sprint F1.

4 bảng: notifications, notification_subscriptions, subscription_matrix,
notification_dispatch_log.
"""
from __future__ import annotations

import uuid

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    Column,
    DateTime,
    ForeignKey,
    Integer,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB, UUID
from sqlalchemy.orm import relationship
from sqlalchemy.sql import func

from app.core.database import Base


class Notification(Base):
    __tablename__ = "notifications"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id = Column(
        UUID(as_uuid=True),
        ForeignKey("users.id", ondelete="CASCADE"),
        nullable=False,
    )
    event_type = Column(String(50), nullable=False)
    severity = Column(String(20), nullable=False, default="info")
    resource_type = Column(String(50))
    # 512 to cover full 4-part Iceberg FQN (namespace.database.schema.table)
    # with realistic deep paths — e.g. external_catalog.lakehouse.silver.<128-char-table>.
    # The old 255 cap was tripping StringDataRightTruncation on legit long FQNs;
    # the migration nudges any live row to fit.
    resource_id = Column(String(512))
    resource_name = Column(String(500))
    title = Column(String(500), nullable=False)
    body = Column(Text)
    action_url = Column(String(500))
    event_metadata = Column(JSONB, default=dict)
    channels_requested = Column(ARRAY(String(20)), default=lambda: ["in_app"])
    channels_dispatched = Column(ARRAY(String(20)), default=list)
    channels_failed = Column(ARRAY(String(20)), default=list)
    read_at = Column(DateTime(timezone=True))
    dismissed_at = Column(DateTime(timezone=True))
    created_at = Column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )

    dispatch_logs = relationship(
        "NotificationDispatchLog",
        back_populates="notification",
        cascade="all, delete-orphan",
        lazy="selectin",
    )

    __table_args__ = (
        CheckConstraint(
            "severity IN ('info','warning','error','critical')",
            name="ck_notifications_severity",
        ),
    )


class NotificationSubscription(Base):
    __tablename__ = "notification_subscriptions"

    user_id = Column(
        UUID(as_uuid=True),
        ForeignKey("users.id", ondelete="CASCADE"),
        primary_key=True,
    )
    telegram_chat_id = Column(String(64))
    telegram_verified = Column(Boolean, nullable=False, default=False)
    watch_list = Column(JSONB, nullable=False, default=list)
    mute_list = Column(JSONB, nullable=False, default=list)
    paused = Column(Boolean, nullable=False, default=False)
    paused_until = Column(DateTime(timezone=True))
    updated_at = Column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )


class SubscriptionMatrix(Base):
    __tablename__ = "subscription_matrix"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    role_name = Column(String(50), nullable=False)
    event_type = Column(String(50), nullable=False)
    scope = Column(String(20), nullable=False, default="own")
    enabled = Column(Boolean, nullable=False, default=True)
    updated_by = Column(UUID(as_uuid=True), ForeignKey("users.id"))
    updated_at = Column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )

    __table_args__ = (
        UniqueConstraint("role_name", "event_type", name="uq_sub_matrix_role_event"),
        CheckConstraint(
            "scope IN ('own','all','none')",
            name="ck_sub_matrix_scope",
        ),
    )


class NotificationDispatchLog(Base):
    __tablename__ = "notification_dispatch_log"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    notification_id = Column(
        UUID(as_uuid=True),
        ForeignKey("notifications.id", ondelete="CASCADE"),
        nullable=False,
    )
    channel = Column(String(20), nullable=False)
    attempt = Column(Integer, nullable=False, default=1)
    status = Column(String(20), nullable=False)
    error = Column(Text)
    started_at = Column(DateTime(timezone=True), nullable=False)
    completed_at = Column(DateTime(timezone=True))
    duration_ms = Column(Integer)

    notification = relationship("Notification", back_populates="dispatch_logs")

    __table_args__ = (
        # Khớp migration 071 (thêm failed_permanent). Trước đây model giữ
        # constraint cũ của 016 → test DB dựng từ Base.metadata vỡ khi
        # dispatcher set failed_permanent (SMTP không cấu hình).
        CheckConstraint(
            "status IN ('pending','success','failed','failed_permanent')",
            name="ck_dispatch_log_status",
        ),
    )
