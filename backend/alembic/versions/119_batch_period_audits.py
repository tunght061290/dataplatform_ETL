"""One row per target table and loaded period: what the period audit found.

OpenSpec 012 (SingleStore fork). `loaded_at` is when the platform last committed the period;
`source_version` the latest end of the source steps the table's readiness
check names; the comparison fields hold the last check against the source;
the repair fields the reload the audit queued, if any.

Revision ID: 119_batch_period_audits
Revises: 118_pipeline_table_source_set
"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = "119_batch_period_audits"
down_revision = "118_pipeline_table_source_set"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "batch_period_audits",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True,
                  server_default=sa.text("uuid_generate_v4()")),
        sa.Column("pipeline_table_id", postgresql.UUID(as_uuid=True),
                  sa.ForeignKey("pipeline_tables.id", ondelete="CASCADE"), nullable=False),
        sa.Column("period", sa.String(32), nullable=False),
        sa.Column("loaded_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("loaded_run_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("source_version", sa.DateTime(timezone=True), nullable=True),
        sa.Column("source_running", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("source_checked_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("state", sa.String(16), nullable=False, server_default="pending"),
        sa.Column("validations", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("validated_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("rows_source", sa.BigInteger(), nullable=True),
        sa.Column("rows_target", sa.BigInteger(), nullable=True),
        sa.Column("sample", postgresql.JSONB(), nullable=True),
        sa.Column("diff", postgresql.JSONB(), nullable=True),
        sa.Column("error", sa.Text(), nullable=True),
        sa.Column("errors", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("unresolved", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("repair_reason", sa.String(24), nullable=True),
        sa.Column("repair_requested_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("repair_run_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("repair_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.UniqueConstraint("pipeline_table_id", "period", name="uq_batch_period_audits_table_period"),
    )
    op.create_index("ix_batch_period_audits_loaded", "batch_period_audits", ["loaded_at"])
    op.create_index("ix_batch_period_audits_state", "batch_period_audits", ["state"])


def downgrade():
    op.drop_index("ix_batch_period_audits_state", table_name="batch_period_audits")
    op.drop_index("ix_batch_period_audits_loaded", table_name="batch_period_audits")
    op.drop_table("batch_period_audits")
