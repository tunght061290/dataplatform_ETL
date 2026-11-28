"""FINAL_BATCH Section 69.5 — verification result audit table.

Revision ID: 104_batch_verification_result
Revises: 103_notifications_resource_id_widen
Create Date: 2026-08-14
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB, UUID


revision = "104_batch_verification_result"
down_revision = "103_notifications_resource_id_widen"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "batch_verification_result",
        sa.Column("verification_id", UUID(as_uuid=True), primary_key=True),
        sa.Column("job_id", UUID(as_uuid=True), nullable=False),
        sa.Column("attempt", sa.Integer(), nullable=False),
        sa.Column("check_name", sa.String(128), nullable=False),
        sa.Column("check_version", sa.String(32), nullable=False),
        sa.Column(
            "domain_key",
            sa.String(256),
            nullable=False,
            server_default=sa.text("''"),
        ),
        sa.Column("source_value", JSONB()),
        sa.Column("target_value", JSONB()),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column(
            "started_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column("finished_at", sa.DateTime(timezone=True)),
        sa.Column("error_message", sa.Text()),
    )
    op.create_unique_constraint(
        "uq_batch_verification_result_check",
        "batch_verification_result",
        ["job_id", "attempt", "check_name", "check_version", "domain_key"],
    )
    op.create_index(
        "ix_batch_verification_result_job",
        "batch_verification_result",
        ["job_id", "attempt"],
    )


def downgrade() -> None:
    op.drop_index(
        "ix_batch_verification_result_job",
        table_name="batch_verification_result",
    )
    op.drop_constraint(
        "uq_batch_verification_result_check",
        "batch_verification_result",
        type_="unique",
    )
    op.drop_table("batch_verification_result")
