"""DQ scheduling — frequency presets + post-pipeline trigger flag.

Revision ID: 033_dq_scheduling
Revises: 032_cdc_mysql_server_id_unique
Create Date: 2026-05-17

Background
----------
Pre-tag v1.0.0-mvp: replace the single hard-coded daily DQ schedule with
3 frequency presets (daily/weekly/monthly) and an opt-in event-driven
trigger that fires after a pipeline_run completes successfully on the
rule's asset.

Why a small enum (daily/weekly/monthly) instead of a free-form cron:
- Bank ops audit prefers predictable cadence; allowing arbitrary cron
  fields produces 100 different cron strings across the org and makes
  scheduling review impossible (Collibra anti-pattern).
- The 3 presets cover ~95% of real-world DQ scan cadences. Anything
  more frequent than daily is rarely useful for DQ (vs CDC) — DQ
  measures *data*, which usually changes ≤1× per day in bank batch
  windows.

Why `run_after_pipeline` is a separate boolean, not a 4th frequency:
- It's orthogonal to the cron cadence. A rule can be "daily AND also
  after the upstream pipeline finishes" — both fire. The Dagster sensor
  watches pipeline_runs.status='success' and dispatches rules with
  this flag and matching asset_fqn.

Backfill: legacy rows default to `frequency='daily'` and
`run_after_pipeline=false` (the conservative default = today's
behavior). `schedule_cron` column is kept (nullable) for now in case
ops want to inspect what the old setup looked like; deprecate later.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op


revision: str = "033_dq_scheduling"
down_revision: Union[str, None] = "032_cdc_mysql_server_id_unique"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "dq_rules",
        sa.Column(
            "frequency",
            sa.String(length=10),
            nullable=False,
            server_default="daily",
        ),
    )
    op.add_column(
        "dq_rules",
        sa.Column(
            "run_after_pipeline",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
        ),
    )
    op.create_check_constraint(
        "ck_dq_rules_frequency",
        "dq_rules",
        "frequency IN ('daily', 'weekly', 'monthly')",
    )
    # Index for the per-frequency schedule scan. Without this the daily
    # schedule would seq-scan dq_rules every run; cheap at 100 rules but
    # ugly in pg_stat_statements once a bank has thousands.
    op.create_index(
        "ix_dq_rules_frequency_enabled",
        "dq_rules",
        ["frequency", "enabled"],
    )
    # Partial index for the post-pipeline sensor — only rows with the
    # flag actually opt in, so this stays tiny.
    op.create_index(
        "ix_dq_rules_run_after_pipeline_asset",
        "dq_rules",
        ["asset_fqn"],
        postgresql_where=sa.text("run_after_pipeline = true AND enabled = true"),
    )


def downgrade() -> None:
    op.drop_index("ix_dq_rules_run_after_pipeline_asset", table_name="dq_rules")
    op.drop_index("ix_dq_rules_frequency_enabled", table_name="dq_rules")
    op.drop_constraint("ck_dq_rules_frequency", "dq_rules", type_="check")
    op.drop_column("dq_rules", "run_after_pipeline")
    op.drop_column("dq_rules", "frequency")
