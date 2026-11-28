"""Reconciliation log table — I1 Ingest Reconciliation observability core.

Revision ID: 049_reconciliation_log
Revises: 048_pipeline_reconciliation_cols
Create Date: 2026-05-19

Background — Ingest Reconciliation Roadmap I1
---------------------------------------------
Auditor pattern: "yesterday SeaTunnel said 1,200,000 rows ingested — does
the source agree?" Reconciliation runs the user-defined source query +
the platform-side count and stores both numbers plus the diff. This table
is the single source of truth for the I3 30-day reconciliation grid and
for I5 alerting when diff exceeds tolerance.

Why a dedicated table (not reuse `pipeline_runs.metrics`)
---------------------------------------------------------
- reconciliation runs on its OWN cadence (typically T+1 cron) independent
  of ingest pipeline_runs — can't be a child row of pipeline_runs without
  inventing fake parent rows.
- need to keep both source AND dest counts plus diff & status — wider
  than the slim metrics dict on pipeline_runs.
- query pattern is grid-by-day-x-pipeline (30d window), which wants a
  narrow table optimized for `(pipeline_id, log_time DESC)`.

Schema decisions
----------------
- `log_time` (timestamptz) — when the reconciliation was *executed*.
  Distinct from `created_at` (row insert time) because backfill rows
  may insert today for a log_time 30 days ago.
- `system_name` (varchar) — denormalized from `connections.name`; reads
  on the grid won't have to join.
- `count_source` / `count_dest` — bigint, both nullable so we can record
  a partial-failure log row when source query succeeded but dest didn't
  (or vice versa). UI shows '—' when either is NULL.
- `diff_count` — bigint signed, NULL only when one side failed. The
  STATUS column is the categorical answer; diff_count is the raw number
  for display + alert thresholds.
- `status` enum: 'MATCH' | 'UNMATCH' | 'ERROR' — strings, no PG enum
  type, because v1.1 may need to add 'WARN' (CDC near-tolerance) and PG
  enums are awkward to extend.
- `flag_scheduled` / `flag_backfill` (bool) — distinguishes cron-triggered
  vs manual UI-triggered vs auditor backfill. Useful for SLA reporting:
  scheduled runs hitting MATCH = green; backfills are info-only.
- `duration_ms` — for ops to spot reconciliation queries that get slower
  over time and risk eating into ingest windows.

Indexes
-------
- `(pipeline_id, log_time DESC)` — grid pivot. PRIMARY read pattern.
- `(status, log_time DESC)` — alert engine queries `WHERE status='UNMATCH'
  AND log_time > now() - interval '24h'`.
"""
from __future__ import annotations

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql


revision: str = "049_reconciliation_log"
down_revision: Union[str, None] = "048_pipeline_reconciliation_cols"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "reconciliation_log",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column(
            "log_time",
            sa.DateTime(timezone=True),
            nullable=False,
            comment="Reconciliation execution timestamp (not row insert time)",
        ),
        sa.Column(
            "pipeline_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("pipelines.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "system_name",
            sa.String(255),
            nullable=False,
            comment="Denormalized connection.name for grid display",
        ),
        sa.Column("table_name", sa.String(255), nullable=False),
        # Capture the *resolved* SQL (with :ngay already bound) for audit
        # replay. Truncate at app layer if needed.
        sa.Column("sql_query", sa.Text, nullable=True),
        sa.Column("count_condition", sa.Text, nullable=True),
        # Either side may be NULL when the corresponding query failed.
        sa.Column("count_source", sa.BigInteger, nullable=True),
        sa.Column("count_dest", sa.BigInteger, nullable=True),
        # NULL when one side failed (no meaningful diff possible).
        sa.Column("diff_count", sa.BigInteger, nullable=True),
        # 'MATCH' / 'UNMATCH' / 'ERROR'. Plain string for forward
        # compatibility (likely adds 'WARN' in v1.2).
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column("error_message", sa.Text, nullable=True),
        sa.Column(
            "flag_scheduled",
            sa.Boolean,
            nullable=False,
            server_default=sa.text("false"),
        ),
        sa.Column(
            "flag_backfill",
            sa.Boolean,
            nullable=False,
            server_default=sa.text("false"),
        ),
        sa.Column("duration_ms", sa.Integer, nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
    )
    # Grid pivot — used by I3 30-day grid `WHERE pipeline_id IN (...)
    # AND log_time > now() - interval '30 days' ORDER BY log_time DESC`.
    op.create_index(
        "ix_reconciliation_log_pipeline_time",
        "reconciliation_log",
        ["pipeline_id", sa.text("log_time DESC")],
    )
    # Alert engine — `WHERE status='UNMATCH' AND log_time > ...`
    op.create_index(
        "ix_reconciliation_log_status_time",
        "reconciliation_log",
        ["status", sa.text("log_time DESC")],
    )


def downgrade() -> None:
    op.drop_index(
        "ix_reconciliation_log_status_time", table_name="reconciliation_log"
    )
    op.drop_index(
        "ix_reconciliation_log_pipeline_time", table_name="reconciliation_log"
    )
    op.drop_table("reconciliation_log")
