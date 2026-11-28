"""notifications core — Sprint F1 (2026-05-15)

Revision ID: 016_notifications_core
Revises: 015_monitoring
Create Date: 2026-05-15

Tạo 4 bảng cho Notifications Engine:
- notifications: inbox per user, event details, channels dispatched
- notification_subscriptions: per-user prefs (telegram, watch/mute, pause)
- subscription_matrix: role × event_type matrix (admin-managed)
- notification_dispatch_log: retry attempts log
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql


revision: str = "016_notifications_core"
down_revision: Union[str, None] = "015_monitoring"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


# Default matrix seed: 5 roles × 5 event types (some intentionally disabled)
_DEFAULT_MATRIX = [
    # admin sees everything
    ("admin", "ALERT_FIRING", "all", True),
    ("admin", "PIPELINE_FAILED", "all", True),
    ("admin", "DQ_FAILED", "all", True),
    ("admin", "TRANSFORM_FAILED", "all", True),
    ("admin", "SCHEMA_CHANGE", "all", True),
    # data_engineer: own resources only
    ("de", "ALERT_FIRING", "all", True),
    ("de", "PIPELINE_FAILED", "own", True),
    ("de", "DQ_FAILED", "own", True),
    ("de", "TRANSFORM_FAILED", "own", True),
    ("de", "SCHEMA_CHANGE", "own", True),
    # viewer: alerts + dq only, opt-in
    ("viewer", "ALERT_FIRING", "all", False),
    ("viewer", "DQ_FAILED", "all", False),
]


def upgrade() -> None:
    op.create_table(
        "notifications",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True,
                  server_default=sa.text("gen_random_uuid()")),
        sa.Column("user_id", postgresql.UUID(as_uuid=True),
                  sa.ForeignKey("users.id", ondelete="CASCADE"),
                  nullable=False),
        sa.Column("event_type", sa.String(50), nullable=False),
        sa.Column("severity", sa.String(20), nullable=False,
                  server_default="info"),
        sa.Column("resource_type", sa.String(50)),
        sa.Column("resource_id", sa.String(255)),
        sa.Column("resource_name", sa.String(500)),
        sa.Column("title", sa.String(500), nullable=False),
        sa.Column("body", sa.Text),
        sa.Column("action_url", sa.String(500)),
        sa.Column("event_metadata", postgresql.JSONB,
                  server_default=sa.text("'{}'::jsonb")),
        sa.Column("channels_requested", postgresql.ARRAY(sa.String(20)),
                  server_default=sa.text("'{in_app}'::varchar[]")),
        sa.Column("channels_dispatched", postgresql.ARRAY(sa.String(20)),
                  server_default=sa.text("'{}'::varchar[]")),
        sa.Column("channels_failed", postgresql.ARRAY(sa.String(20)),
                  server_default=sa.text("'{}'::varchar[]")),
        sa.Column("read_at", sa.DateTime(timezone=True)),
        sa.Column("dismissed_at", sa.DateTime(timezone=True)),
        sa.Column("created_at", sa.DateTime(timezone=True),
                  server_default=sa.text("now()"), nullable=False),
        sa.CheckConstraint(
            "severity IN ('info','warning','error','critical')",
            name="ck_notifications_severity",
        ),
    )
    op.create_index(
        "idx_notif_user_unread", "notifications",
        ["user_id", "created_at"],
        postgresql_where=sa.text("read_at IS NULL AND dismissed_at IS NULL"),
    )
    op.create_index(
        "idx_notif_user_created", "notifications",
        ["user_id", sa.text("created_at DESC")],
    )

    op.create_table(
        "notification_subscriptions",
        sa.Column("user_id", postgresql.UUID(as_uuid=True),
                  sa.ForeignKey("users.id", ondelete="CASCADE"),
                  primary_key=True),
        sa.Column("telegram_chat_id", sa.String(64)),
        sa.Column("telegram_verified", sa.Boolean,
                  server_default=sa.text("false"), nullable=False),
        sa.Column("watch_list", postgresql.JSONB,
                  server_default=sa.text("'[]'::jsonb"), nullable=False),
        sa.Column("mute_list", postgresql.JSONB,
                  server_default=sa.text("'[]'::jsonb"), nullable=False),
        sa.Column("paused", sa.Boolean, server_default=sa.text("false"),
                  nullable=False),
        sa.Column("paused_until", sa.DateTime(timezone=True)),
        sa.Column("updated_at", sa.DateTime(timezone=True),
                  server_default=sa.text("now()"), nullable=False),
    )

    op.create_table(
        "subscription_matrix",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True,
                  server_default=sa.text("gen_random_uuid()")),
        sa.Column("role_name", sa.String(50), nullable=False),
        sa.Column("event_type", sa.String(50), nullable=False),
        sa.Column("scope", sa.String(20), nullable=False,
                  server_default="own"),
        sa.Column("enabled", sa.Boolean, server_default=sa.text("true"),
                  nullable=False),
        sa.Column("updated_by", postgresql.UUID(as_uuid=True),
                  sa.ForeignKey("users.id")),
        sa.Column("updated_at", sa.DateTime(timezone=True),
                  server_default=sa.text("now()"), nullable=False),
        sa.UniqueConstraint("role_name", "event_type",
                            name="uq_sub_matrix_role_event"),
        sa.CheckConstraint(
            "scope IN ('own','all','none')",
            name="ck_sub_matrix_scope",
        ),
    )

    op.create_table(
        "notification_dispatch_log",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True,
                  server_default=sa.text("gen_random_uuid()")),
        sa.Column("notification_id", postgresql.UUID(as_uuid=True),
                  sa.ForeignKey("notifications.id", ondelete="CASCADE"),
                  nullable=False),
        sa.Column("channel", sa.String(20), nullable=False),
        sa.Column("attempt", sa.Integer, nullable=False,
                  server_default="1"),
        sa.Column("status", sa.String(20), nullable=False),
        sa.Column("error", sa.Text),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("completed_at", sa.DateTime(timezone=True)),
        sa.Column("duration_ms", sa.Integer),
        sa.CheckConstraint(
            "status IN ('pending','success','failed')",
            name="ck_dispatch_log_status",
        ),
    )
    op.create_index(
        "idx_dispatch_notif", "notification_dispatch_log",
        ["notification_id"],
    )

    # Seed matrix
    matrix = sa.table(
        "subscription_matrix",
        sa.column("role_name", sa.String),
        sa.column("event_type", sa.String),
        sa.column("scope", sa.String),
        sa.column("enabled", sa.Boolean),
    )
    op.bulk_insert(matrix, [
        {"role_name": r, "event_type": e, "scope": s, "enabled": en}
        for (r, e, s, en) in _DEFAULT_MATRIX
    ])


def downgrade() -> None:
    op.drop_index("idx_dispatch_notif", "notification_dispatch_log")
    op.drop_table("notification_dispatch_log")
    op.drop_table("subscription_matrix")
    op.drop_table("notification_subscriptions")
    op.drop_index("idx_notif_user_created", "notifications")
    op.drop_index("idx_notif_user_unread", "notifications")
    op.drop_table("notifications")
