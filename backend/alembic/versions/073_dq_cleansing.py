"""DQ cleansing extension — action_on_fail + fix_strategy (2026-05-27)

Revision ID: 073_dq_cleansing
Revises: 072_raw_mart_2layer
Create Date: 2026-05-27

Background
----------
Post 2-layer cutover (mig 072), silver is no longer the implicit "clean
zone". DQ rules now operate on raw + mart directly, so the rule itself
must declare what to do when a row fails:

  action_on_fail (NOT NULL, default 'warn'):
    warn        — log + counter only (legacy behavior)
    quarantine  — divert failed rows to a quarantine table (NHNN audit)
    reject      — abort the pipeline run (block downstream)

  fix_strategy (nullable):
    NULL              — no inline fix
    drop_row          — silently skip the offending row
    null_out          — set the offending column to NULL
    default_value     — replace with `fix_default_value`

  fix_default_value (nullable Text) — only consulted when
  fix_strategy='default_value'.

Implementation lands the DB columns + CHECK constraints. Full executor
wiring is a follow-up — the executor exposes `apply_cleansing()` as a
log-only stub for now (see app/modules/dq/executor.py).
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op


revision: str = "073_dq_cleansing"
down_revision: Union[str, None] = "072_raw_mart_2layer"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # action_on_fail — NOT NULL with server_default so existing rows
    # backfill to 'warn' atomically (legacy DQ behavior).
    op.add_column(
        "dq_rules",
        sa.Column(
            "action_on_fail",
            sa.String(length=20),
            nullable=False,
            server_default="warn",
        ),
    )
    op.create_check_constraint(
        "ck_dq_rules_action_on_fail",
        "dq_rules",
        "action_on_fail IN ('warn', 'quarantine', 'reject')",
    )

    # fix_strategy — nullable; NULL = no inline fix attempted.
    op.add_column(
        "dq_rules",
        sa.Column("fix_strategy", sa.String(length=20), nullable=True),
    )
    op.create_check_constraint(
        "ck_dq_rules_fix_strategy",
        "dq_rules",
        "fix_strategy IS NULL OR fix_strategy IN ("
        "'drop_row', 'null_out', 'default_value')",
    )

    # fix_default_value — only meaningful when fix_strategy='default_value'.
    op.add_column(
        "dq_rules",
        sa.Column("fix_default_value", sa.Text(), nullable=True),
    )


def downgrade() -> None:
    op.drop_constraint("ck_dq_rules_fix_strategy", "dq_rules", type_="check")
    op.drop_constraint("ck_dq_rules_action_on_fail", "dq_rules", type_="check")
    op.drop_column("dq_rules", "fix_default_value")
    op.drop_column("dq_rules", "fix_strategy")
    op.drop_column("dq_rules", "action_on_fail")
