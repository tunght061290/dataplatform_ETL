"""Per-table scope for pipeline readiness checks.

Revision ID: 093_readiness_table_scope
Revises: 092_merge_heads
Create Date: 2026-06-22

`pipeline_readiness_checks.pipeline_table_id` is nullable:
- NULL = global pipeline-level condition.
- UUID = condition applies only when that pipeline table is part of the run.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "093_readiness_table_scope"
down_revision: Union[str, None] = "092_merge_heads"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "pipeline_readiness_checks",
        sa.Column("pipeline_table_id", postgresql.UUID(as_uuid=True), nullable=True),
    )
    op.create_foreign_key(
        "fk_readiness_checks_pipeline_table_id",
        "pipeline_readiness_checks",
        "pipeline_tables",
        ["pipeline_table_id"],
        ["id"],
        ondelete="CASCADE",
    )
    op.create_index(
        "idx_readiness_checks_pipeline_table_id",
        "pipeline_readiness_checks",
        ["pipeline_table_id"],
    )


def downgrade() -> None:
    op.drop_index(
        "idx_readiness_checks_pipeline_table_id",
        table_name="pipeline_readiness_checks",
    )
    op.drop_constraint(
        "fk_readiness_checks_pipeline_table_id",
        "pipeline_readiness_checks",
        type_="foreignkey",
    )
    op.drop_column("pipeline_readiness_checks", "pipeline_table_id")
