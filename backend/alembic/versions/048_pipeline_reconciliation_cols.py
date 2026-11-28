"""Pipeline reconciliation columns — Camp B verify-based ingest reconciliation.

Revision ID: 048_pipeline_reconciliation_cols
Revises: 047_transform_model_versions
Create Date: 2026-05-19

Background — Ingest Reconciliation Roadmap I2
---------------------------------------------
Banks (NHNN, VPS) reconcile ingested row counts against source operational
systems daily. Pre-this-migration, pipelines stored only the ingest
config; reconciliation was either manual SQL or absent. I2 lifts it
into the pipeline definition so DDL + scheduler + audit trail are owned
by the platform.

Per-column rationale
--------------------
- `reconciliation_enabled` (bool, default False)
    Opt-in flag. Default False so existing pipelines stay no-op. If
    True, the I1 sensor will pick this pipeline up after each successful
    ingest run.

- `count_source_sql` (text, nullable)
    Full source-side count query. Templated with `:ngay` bind param
    (validated by sqlglot at save AND at execute — defence in depth
    against later DB-level rewrites). Lives separate from
    `count_condition` because source SQL often uses different table
    names / schemas than the platform target, so we can't just append
    a WHERE clause.

- `count_condition` (text, nullable)
    WHERE-suffix used to compute the platform-side count against the
    Iceberg target table. Service layer wraps as:
        `SELECT COUNT(*) FROM <sink_db>.<sink_table> WHERE <count_condition>`
    Same `:ngay` validation applies.

- `reconciliation_cron` (varchar(100), nullable)
    Independent cron from ingest schedule. T+1 reconciliation
    (`0 6 * * *`) is the common case — runs the morning after the
    overnight ingest completes.

- `cdc_tolerance_seconds` (int, nullable)
    CDC-only. CDC has an eventual-consistency window between source
    commit and Iceberg flush. If |source_count - dest_count| corresponds
    to <= this many seconds of lag, the I1 service classifies as MATCH
    instead of UNMATCH (avoids false alarms during catch-up). NULL for
    batch pipelines — service layer enforces strict equality there.

All columns nullable / defaulted so this migration is zero-downtime.
"""
from __future__ import annotations

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = "048_pipeline_reconciliation_cols"
down_revision: Union[str, None] = "047_transform_model_versions"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "pipelines",
        sa.Column(
            "reconciliation_enabled",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
        ),
    )
    op.add_column(
        "pipelines",
        sa.Column("count_source_sql", sa.Text(), nullable=True),
    )
    op.add_column(
        "pipelines",
        sa.Column("count_condition", sa.Text(), nullable=True),
    )
    op.add_column(
        "pipelines",
        sa.Column("reconciliation_cron", sa.String(100), nullable=True),
    )
    op.add_column(
        "pipelines",
        sa.Column("cdc_tolerance_seconds", sa.Integer(), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("pipelines", "cdc_tolerance_seconds")
    op.drop_column("pipelines", "reconciliation_cron")
    op.drop_column("pipelines", "count_condition")
    op.drop_column("pipelines", "count_source_sql")
    op.drop_column("pipelines", "reconciliation_enabled")
