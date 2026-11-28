"""Reconciliation rule: comparison mode + checksum + sampling.

Revision ID: 063_recon_rule_mode_checksum
Revises: 062_pipelines_next_run_at
Create Date: 2026-05-22

Background
----------
Migration 061 added `pipeline_reconciliation_rules` with two modes:
- `mode='auto'`  → service derives SELECT COUNT(*) from sync_mode
- `mode='custom'` → operator writes raw SQL

Reconciliation v1.2 adds a second axis: WHAT to compare. The original
COUNT comparison catches missing rows but not silent corruption — two
tables can have identical row counts and yet diverge on every value. Banks
running EOD against bronze want column-level checksums, but on 100M+ row
tables a full md5 aggregate is prohibitive. Hence the 3-mode design:

- `comparison_mode='count'`         → COUNT(*) (existing behaviour)
- `comparison_mode='checksum'`      → COUNT(*) + xor-hash aggregate over
                                       chosen columns; full scan
- `comparison_mode='sampled_checksum'`
                                    → same as checksum but TABLESAMPLE on
                                       source + matching deterministic
                                       sample on dest, controlled by
                                       `sample_percent` (0.1 .. 100.0)

Storage shape
-------------
- `comparison_mode` enum-as-string with CHECK; default 'count' so existing
  rules keep their behaviour after migration (no semantic change).
- `sample_percent` numeric(5,2); NULL when mode != 'sampled_checksum'.
  Range enforced by CHECK (0 < pct <= 100). NUMERIC chosen over FLOAT so
  the value round-trips exactly into PG TABLESAMPLE BERNOULLI.
- `checksum_columns` jsonb array of column names (case-sensitive, ordered).
  Empty array OR NULL → service falls back to "all non-PK columns on the
  pipeline_table.columns" decided at execute time.

Why NOT bake column list into a Postgres text[]? jsonb is what the rest
of `pipeline_tables.columns` (mig 048-ish) already uses, so the schema
stays consistent. Length cap left to application validation (we expect
<200 columns).

Backfill
--------
Existing rows inherit `comparison_mode='count'` via server_default, so the
CHECK below ("sampled_checksum requires sample_percent NOT NULL") is
trivially satisfied. No data backfill needed.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql


revision: str = "063_recon_rule_mode_checksum"
down_revision: Union[str, None] = "062_pipelines_next_run_at"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "pipeline_reconciliation_rules",
        sa.Column(
            "comparison_mode",
            sa.String(32),
            nullable=False,
            server_default="count",
        ),
    )
    op.add_column(
        "pipeline_reconciliation_rules",
        sa.Column(
            "sample_percent",
            sa.Numeric(5, 2),
            nullable=True,
        ),
    )
    op.add_column(
        "pipeline_reconciliation_rules",
        sa.Column(
            "checksum_columns",
            postgresql.JSONB,
            nullable=True,
        ),
    )

    op.create_check_constraint(
        "ck_recon_rule_comparison_mode",
        "pipeline_reconciliation_rules",
        "comparison_mode IN ('count','checksum','sampled_checksum')",
    )
    # Sampling requires a percent; non-sampling modes must leave it NULL
    # so the schema is unambiguous (operator can't accidentally set 50% on
    # a 'count' rule and assume the service honors it).
    op.create_check_constraint(
        "ck_recon_rule_sample_percent",
        "pipeline_reconciliation_rules",
        "(comparison_mode = 'sampled_checksum' AND sample_percent IS NOT NULL "
        " AND sample_percent > 0 AND sample_percent <= 100) "
        "OR (comparison_mode <> 'sampled_checksum' AND sample_percent IS NULL)",
    )
    # checksum_columns may be NULL or a jsonb array. Reject other shapes
    # (object / scalar) at the DB so the executor never has to guard.
    op.create_check_constraint(
        "ck_recon_rule_checksum_columns_shape",
        "pipeline_reconciliation_rules",
        "checksum_columns IS NULL OR jsonb_typeof(checksum_columns) = 'array'",
    )

    # Reconciliation_log carries the actual measurements. Add the same
    # axis-of-comparison fields so the UI history table can display what
    # was actually compared at the time (rule may have changed since).
    op.add_column(
        "reconciliation_log",
        sa.Column(
            "comparison_mode",
            sa.String(32),
            nullable=True,
        ),
    )
    op.add_column(
        "reconciliation_log",
        sa.Column(
            "sample_percent",
            sa.Numeric(5, 2),
            nullable=True,
        ),
    )
    op.add_column(
        "reconciliation_log",
        sa.Column(
            "source_checksum",
            sa.String(128),
            nullable=True,
        ),
    )
    op.add_column(
        "reconciliation_log",
        sa.Column(
            "dest_checksum",
            sa.String(128),
            nullable=True,
        ),
    )


def downgrade() -> None:
    op.drop_column("reconciliation_log", "dest_checksum")
    op.drop_column("reconciliation_log", "source_checksum")
    op.drop_column("reconciliation_log", "sample_percent")
    op.drop_column("reconciliation_log", "comparison_mode")

    op.drop_constraint(
        "ck_recon_rule_checksum_columns_shape",
        "pipeline_reconciliation_rules",
        type_="check",
    )
    op.drop_constraint(
        "ck_recon_rule_sample_percent",
        "pipeline_reconciliation_rules",
        type_="check",
    )
    op.drop_constraint(
        "ck_recon_rule_comparison_mode",
        "pipeline_reconciliation_rules",
        type_="check",
    )
    op.drop_column("pipeline_reconciliation_rules", "checksum_columns")
    op.drop_column("pipeline_reconciliation_rules", "sample_percent")
    op.drop_column("pipeline_reconciliation_rules", "comparison_mode")
