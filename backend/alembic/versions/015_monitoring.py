"""monitoring alert engine — Sprint E1 (2026-05-15)

Revision ID: 015_monitoring
Revises: 014_sink_default_bronze
Create Date: 2026-05-15

Tạo 2 bảng cho Alert Engine:
- alert_rules: định nghĩa PromQL + threshold + severity + channels
- alert_incidents: history mỗi lần rule firing
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql


revision: str = "015_monitoring"
down_revision: Union[str, None] = "014_sink_default_bronze"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "alert_rules",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True,
                  server_default=sa.text("gen_random_uuid()")),
        sa.Column("name", sa.String(255), unique=True, nullable=False),
        sa.Column("display_name", sa.String(500)),
        sa.Column("description", sa.Text),
        sa.Column("alert_type", sa.String(50), nullable=False),
        sa.Column("promql_query", sa.Text, nullable=False),
        sa.Column("comparison_op", sa.String(10), nullable=False),
        sa.Column("threshold", sa.Numeric(precision=20, scale=6), nullable=False),
        sa.Column("duration_seconds", sa.Integer, server_default="60"),
        sa.Column("evaluation_interval", sa.Integer, server_default="60"),
        sa.Column("scope", postgresql.JSONB,
                  server_default=sa.text("'{}'::jsonb")),
        sa.Column("severity", sa.String(20), nullable=False,
                  server_default="warning"),
        sa.Column("channels", postgresql.ARRAY(sa.String(20)),
                  server_default=sa.text("'{in_app}'::varchar[]")),
        sa.Column("enabled", sa.Boolean, server_default=sa.text("true")),
        sa.Column("last_evaluated_at", sa.DateTime(timezone=True)),
        sa.Column("last_triggered_at", sa.DateTime(timezone=True)),
        sa.Column("pending_since", sa.DateTime(timezone=True)),
        sa.Column("current_state", sa.String(20), server_default="ok"),
        sa.Column("created_by", postgresql.UUID(as_uuid=True),
                  sa.ForeignKey("users.id"), nullable=True),
        sa.Column("updated_by", postgresql.UUID(as_uuid=True),
                  sa.ForeignKey("users.id"), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True),
                  server_default=sa.text("now()"), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True),
                  server_default=sa.text("now()"), nullable=False),
        sa.CheckConstraint(
            "alert_type IN ('job_failed','job_duration','sla_breach',"
            "'row_anomaly','no_data','system_resource','dq_drop',"
            "'custom_promql')",
            name="ck_alert_rules_type"),
        sa.CheckConstraint(
            "severity IN ('info','warning','error','critical')",
            name="ck_alert_rules_severity"),
        sa.CheckConstraint(
            "current_state IN ('ok','pending','firing','resolved')",
            name="ck_alert_rules_state"),
        sa.CheckConstraint(
            "comparison_op IN ('>','<','>=','<=','==','!=')",
            name="ck_alert_rules_op"),
    )
    op.create_index("idx_alert_rules_enabled", "alert_rules", ["enabled"])
    op.create_index("idx_alert_rules_state", "alert_rules", ["current_state"])

    op.create_table(
        "alert_incidents",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True,
                  server_default=sa.text("gen_random_uuid()")),
        sa.Column("rule_id", postgresql.UUID(as_uuid=True),
                  sa.ForeignKey("alert_rules.id", ondelete="CASCADE"),
                  nullable=False),
        sa.Column("triggered_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("resolved_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("trigger_value", sa.Numeric(precision=20, scale=6)),
        sa.Column("trigger_labels", postgresql.JSONB),
        sa.Column("severity_snapshot", sa.String(20), nullable=False),
        sa.Column("message", sa.Text),
        sa.Column("notification_sent", sa.Boolean,
                  server_default=sa.text("false")),
        sa.Column("notification_channels_dispatched",
                  postgresql.ARRAY(sa.String(20)),
                  server_default=sa.text("'{}'::varchar[]")),
        sa.Column("acknowledged_by", postgresql.UUID(as_uuid=True),
                  sa.ForeignKey("users.id")),
        sa.Column("acknowledged_at", sa.DateTime(timezone=True)),
    )
    op.create_index("idx_alert_incidents_rule_time", "alert_incidents",
                    ["rule_id", "triggered_at"])
    op.create_index(
        "idx_alert_incidents_unresolved", "alert_incidents",
        ["resolved_at"],
        postgresql_where=sa.text("resolved_at IS NULL"),
    )


def downgrade() -> None:
    op.drop_index("idx_alert_incidents_unresolved", "alert_incidents")
    op.drop_index("idx_alert_incidents_rule_time", "alert_incidents")
    op.drop_table("alert_incidents")
    op.drop_index("idx_alert_rules_state", "alert_rules")
    op.drop_index("idx_alert_rules_enabled", "alert_rules")
    op.drop_table("alert_rules")
