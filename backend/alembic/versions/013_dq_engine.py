"""dq_engine — Sprint D2 (2026-05-15)

Revision ID: 013_dq_engine
Revises: 012_transform_models
Create Date: 2026-05-15

Native DQ engine schema:
- dq_rules: declarative DQ rule với BR (params) + TR (compiled_sql)
- dq_run_results: lịch sử run với status, value, rows_failed, sample
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql


revision: str = "013_dq_engine"
down_revision: Union[str, None] = "012_transform_models"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "dq_rules",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True,
                  server_default=sa.text("gen_random_uuid()")),
        sa.Column("name", sa.String(255), unique=True, nullable=False),
        sa.Column("display_name", sa.String(500), nullable=True),
        sa.Column("description", sa.Text, nullable=True),
        sa.Column("template_name", sa.String(100), nullable=False),

        sa.Column("asset_fqn", sa.String(500), nullable=False),
        sa.Column("column_name", sa.String(255), nullable=True),

        sa.Column("params", postgresql.JSONB,
                  server_default=sa.text("'{}'::jsonb")),
        sa.Column("compiled_sql", sa.Text, nullable=False),

        sa.Column("severity", sa.String(20), server_default="error"),
        sa.Column("schedule_cron", sa.String(50), nullable=True),
        sa.Column("enabled", sa.Boolean,
                  server_default=sa.text("true"), nullable=False),

        sa.Column("om_test_case_id", sa.String(100), nullable=True),
        sa.Column("om_test_case_fqn", sa.String(500), nullable=True),

        sa.Column("tags", postgresql.JSONB,
                  server_default=sa.text("'[]'::jsonb")),
        sa.Column("related_glossary", postgresql.ARRAY(sa.String(100)),
                  server_default=sa.text("'{}'::varchar[]")),

        sa.Column("created_by", postgresql.UUID(as_uuid=True),
                  sa.ForeignKey("users.id"), nullable=False),
        sa.Column("updated_by", postgresql.UUID(as_uuid=True),
                  sa.ForeignKey("users.id"), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True),
                  server_default=sa.text("now()"), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True),
                  server_default=sa.text("now()"), nullable=False),

        sa.CheckConstraint("severity IN ('error', 'warning', 'info')",
                           name="ck_dq_rules_severity"),
    )
    op.create_index("idx_dq_rules_asset", "dq_rules", ["asset_fqn"])
    op.create_index("idx_dq_rules_template", "dq_rules", ["template_name"])
    op.create_index("idx_dq_rules_enabled", "dq_rules", ["enabled"])

    op.create_table(
        "dq_run_results",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True,
                  server_default=sa.text("gen_random_uuid()")),
        sa.Column("rule_id", postgresql.UUID(as_uuid=True),
                  sa.ForeignKey("dq_rules.id", ondelete="CASCADE"),
                  nullable=False),
        sa.Column("dagster_run_id", sa.String(100), nullable=True),

        sa.Column("status", sa.String(20), nullable=False),
        sa.Column("result_value", sa.Numeric(precision=20, scale=4),
                  nullable=True),
        sa.Column("expected_value", sa.String(100), nullable=True),
        sa.Column("expected_op", sa.String(10), nullable=True),
        sa.Column("rows_failed", sa.BigInteger, nullable=True),
        sa.Column("sample_failed_rows", postgresql.JSONB, nullable=True),

        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("duration_ms", sa.Integer, nullable=True),

        sa.Column("error_message", sa.Text, nullable=True),

        sa.CheckConstraint("status IN ('success', 'failed', 'error')",
                           name="ck_dq_results_status"),
    )
    op.create_index("idx_dq_results_rule", "dq_run_results",
                    ["rule_id", "started_at"])
    op.create_index("idx_dq_results_status", "dq_run_results", ["status"])


def downgrade() -> None:
    op.drop_table("dq_run_results")
    op.drop_table("dq_rules")
