"""Let an operator accept that a table is deliberately changes-only.

`target_incomplete` names every table whose target does not hold the source
history. That is the right default, but some tables are streamed without
history on purpose — a table added to a running capture on a source that
cannot backfill, or a high-churn table nobody wants the history of. Left
alone, those keep a pipeline-level condition permanently lit, and a warning
that is always on is a warning nobody reads. That is the same reasoning that
kept `target_incomplete` out of `degraded` in the first place.

An acknowledgement, not a state change: the table still reports
`not_started`, and the per-table column still says the target holds no
history. What the waiver does is stop it counting toward the pipeline-level
condition, and it records who accepted it and why, so the decision is
auditable rather than a setting someone flipped.

Revision ID: 108_cdc_backfill_waiver
Revises: 107_cdc_table_operations
Create Date: 2026-09-18
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql


revision: str = "108_cdc_backfill_waiver"
down_revision: Union[str, None] = "107_cdc_table_operations"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "pipeline_tables",
        sa.Column("backfill_waived_at", sa.TIMESTAMP(timezone=True), nullable=True),
    )
    op.add_column(
        "pipeline_tables",
        sa.Column("backfill_waived_by", postgresql.UUID(as_uuid=True), nullable=True),
    )
    op.add_column(
        "pipeline_tables",
        sa.Column("backfill_waived_reason", sa.Text(), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("pipeline_tables", "backfill_waived_reason")
    op.drop_column("pipeline_tables", "backfill_waived_by")
    op.drop_column("pipeline_tables", "backfill_waived_at")
