"""DQ frequency — add `pipeline_only` value (ISS-38).

Revision ID: 067_dq_freq_pipeline_only
Revises: 066_approval_audit_hardening
Create Date: 2026-05-26

Background
----------
ISS-38: rules that should only run after a pipeline write (i.e. driven
purely by `run_after_pipeline=true` + the post-pipeline Dagster sensor)
have no clean way to opt out of the periodic daily/weekly/monthly
schedules. They still match `frequency='daily'` (the default) and the
daily 3am cron picks them up — wasting compute and double-firing.

This migration adds `pipeline_only` as a 4th allowed value so the FE
wizard can surface it as an explicit choice (and auto-select it when
the user enables the "Trigger sau pipeline" toggle).

Implementation notes
--------------------
- `dq_rules.frequency` is `String(10)` with a CHECK constraint, NOT a
  PostgreSQL ENUM. So no `ALTER TYPE ... ADD VALUE` is needed; we just
  drop+recreate the CHECK constraint with the extra literal.
- Column is widened to VARCHAR(16) to fit `pipeline_only` (13 chars).
- No data backfill: every existing row keeps its current frequency.
- The 3 periodic Dagster schedules in `orchestration/assets/dq.py`
  filter on `DQRule.frequency == <preset>` so they automatically skip
  pipeline_only rows with zero code change.
- The post-pipeline sensor in
  `orchestration/sensors/dq_after_pipeline.py` filters only on
  `run_after_pipeline=true`, so pipeline_only rules with that flag
  still fire from the sensor exactly as intended.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op


revision: str = "067_dq_freq_pipeline_only"
down_revision: Union[str, None] = "066_approval_audit_hardening"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # Widen column to fit `pipeline_only` (13 chars). Old VARCHAR(10) max
    # only fits `daily`/`weekly`/`monthly`.
    op.alter_column(
        "dq_rules",
        "frequency",
        existing_type=sa.String(length=10),
        type_=sa.String(length=16),
        existing_nullable=False,
        existing_server_default="daily",
    )
    # Swap CHECK constraint — drop old, recreate with the new literal.
    op.drop_constraint("ck_dq_rules_frequency", "dq_rules", type_="check")
    op.create_check_constraint(
        "ck_dq_rules_frequency",
        "dq_rules",
        "frequency IN ('daily', 'weekly', 'monthly', 'pipeline_only')",
    )


def downgrade() -> None:
    # Forcefully retire any pipeline_only rows back to daily so the
    # narrower CHECK constraint can apply without violation. Safer than
    # blocking the downgrade.
    op.execute(
        "UPDATE dq_rules SET frequency = 'daily' "
        "WHERE frequency = 'pipeline_only'"
    )
    op.drop_constraint("ck_dq_rules_frequency", "dq_rules", type_="check")
    op.create_check_constraint(
        "ck_dq_rules_frequency",
        "dq_rules",
        "frequency IN ('daily', 'weekly', 'monthly')",
    )
    op.alter_column(
        "dq_rules",
        "frequency",
        existing_type=sa.String(length=16),
        type_=sa.String(length=10),
        existing_nullable=False,
        existing_server_default="daily",
    )
