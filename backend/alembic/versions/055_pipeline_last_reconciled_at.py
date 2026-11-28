"""Add last_reconciled_at to pipelines for CDC scheduled reconciliation.

Revision ID: 055_pipeline_last_reconciled_at
Revises: 054_transform_dag_scale_index
Create Date: 2026-05-20

Background
----------
Batch pipelines reconcile event-driven (after pipeline_runs.status='success'
with 5min grace, see reconciliation_trigger_sensor). CDC pipelines have no
discrete run completion event — they're streaming — so we need a separate
schedule-based sensor that fires on T+1 cadence (default daily).

`last_reconciled_at` is the watermark the new sensor reads to decide which
CDC pipelines are due for reconciliation. NULL = never reconciled (first
tick will pick it up). Set by the sensor after each successful run.

Also indexed (pipeline_type, reconciliation_enabled, last_reconciled_at)
because the sensor query scans CDC + enabled + due-for-recon rows every
tick — without the index this becomes a seq-scan at scale.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op


revision: str = "055_pipeline_last_reconciled_at"
down_revision: Union[str, None] = "054_transform_dag_scale_index"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "pipelines",
        sa.Column(
            "last_reconciled_at",
            sa.DateTime(timezone=True),
            nullable=True,
        ),
    )
    # Partial index — only CDC pipelines that have reconciliation enabled
    # are interesting to the scheduler. Keeps the index tiny.
    op.execute(
        "CREATE INDEX idx_pipelines_cdc_recon_due "
        "ON pipelines (last_reconciled_at NULLS FIRST) "
        "WHERE pipeline_type = 'cdc' AND reconciliation_enabled = TRUE"
    )


def downgrade() -> None:
    op.execute("DROP INDEX IF EXISTS idx_pipelines_cdc_recon_due")
    op.drop_column("pipelines", "last_reconciled_at")
