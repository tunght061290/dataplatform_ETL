"""Add pipelines.next_run_at watermark column for pipeline_scheduler sensor.

Revision ID: 062_pipelines_next_run_at
Revises: 061_per_table_recon_rules
Create Date: 2026-05-22

Background
----------
Before this migration `pipelines` had `schedule_type='cron'` and
`cron_expression` columns (mig 004) but NO Dagster sensor watching them
— so scheduled batch pipelines never fired. The UI computed
"next_run_at" on-the-fly from croniter for display only.

This migration adds the watermark column the new `pipeline_scheduler`
sensor needs (CAS-update pattern, same as `transform_models.next_run_at`
in mig 034).

NULL semantics
--------------
- NULL = sensor hasn't observed this row yet (first-time init). Sensor
  computes next fire time WITHOUT firing (no catchup blast on first
  deploy across N existing pipelines).
- A partial index covers the hot path: only active cron pipelines
  whose next fire is set. Filters out manual + draft rows.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "062_pipelines_next_run_at"
down_revision: Union[str, None] = "061_per_table_recon_rules"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "pipelines",
        sa.Column(
            "next_run_at",
            sa.DateTime(timezone=True),
            nullable=True,
        ),
    )
    # Partial index — the sensor's hot path is
    #   WHERE schedule_type='cron' AND status='active'
    #     AND cron_expression IS NOT NULL
    # The index covers `next_run_at ASC` so the daemon can pluck due
    # rows in one btree scan even at ~10k pipelines.
    op.create_index(
        "ix_pipelines_next_run_at",
        "pipelines",
        ["next_run_at"],
        postgresql_where=sa.text(
            "schedule_type = 'cron' AND status = 'active' "
            "AND cron_expression IS NOT NULL"
        ),
    )


def downgrade() -> None:
    op.drop_index("ix_pipelines_next_run_at", table_name="pipelines")
    op.drop_column("pipelines", "next_run_at")
