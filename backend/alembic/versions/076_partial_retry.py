"""Partial-success + retry failed tables (2026-05-28)

Revision ID: 076_partial_retry
Revises: 075_batch_schema_drift
Create Date: 2026-05-28

Proposal 002 — partial-retry. Adds the minimal columns + index needed to:

1) Track which SeaTunnel job produced each table row's output (post-mortem
   uses this when resolving per-table errors from `/job-info/{id}.errorMsg`).
2) Link a retry run back to its parent run for compliance audit + UI
   "↑ Chạy lại từ run #N" breadcrumb.
3) Record which table ordinals were retried (subset of the parent run's
   total) so the run detail page can render the right subset grid.

No data backfill: all new columns are NULL-safe / default FALSE / default
empty array. Existing pipeline runs stay valid (`is_retry=false`, no parent).
Feature is gated by `BATCH_PARTIAL_SUCCESS_ENABLED` env var at the service
layer; this migration only adds the schema surface.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID

revision: str = "076_partial_retry"
down_revision: Union[str, None] = "075_batch_schema_drift"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # ─── pipeline_table_runs: seatunnel_job_id ──────────────────────────────
    # Multi-table runs today share one SeaTunnel job; for retry runs each
    # retry may still be 1 job covering N ordinals. Storing the id per
    # table_run lets post-mortem fetch errorMsg from `/job-info/{id}` and
    # attribute it to the right subset of rows.
    op.add_column(
        "pipeline_table_runs",
        sa.Column("seatunnel_job_id", sa.String(100), nullable=True),
    )

    # ─── pipeline_runs: retry lineage ────────────────────────────────────────
    op.add_column(
        "pipeline_runs",
        sa.Column("parent_run_id", UUID(as_uuid=True), nullable=True),
    )
    op.add_column(
        "pipeline_runs",
        sa.Column(
            "is_retry",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
        ),
    )
    # INT[] of pipeline_table.ordinal values re-run by this run. NULL =
    # not a retry (or full re-run if is_retry=true + array=NULL — guard
    # at the service layer; we don't enforce in SQL to keep the schema
    # tolerant of future "retry all" variants).
    op.add_column(
        "pipeline_runs",
        sa.Column(
            "retry_of_table_ordinals",
            sa.ARRAY(sa.Integer()),
            nullable=True,
        ),
    )
    # ON DELETE SET NULL: parent retention cleanup must not cascade-delete
    # the retry child — auditors still need the retry history even after
    # the original run was pruned (T+90 retention).
    op.create_foreign_key(
        "fk_pipeline_runs_parent",
        "pipeline_runs",
        "pipeline_runs",
        ["parent_run_id"],
        ["id"],
        ondelete="SET NULL",
    )
    # Partial index: only retry runs need to be findable by parent.
    # Keeps the index tiny vs full-table scan on non-retry rows.
    op.create_index(
        "idx_pipeline_runs_parent_run_id",
        "pipeline_runs",
        ["parent_run_id"],
        postgresql_where=sa.text("parent_run_id IS NOT NULL"),
    )


def downgrade() -> None:
    op.drop_index("idx_pipeline_runs_parent_run_id", table_name="pipeline_runs")
    op.drop_constraint(
        "fk_pipeline_runs_parent", "pipeline_runs", type_="foreignkey"
    )
    op.drop_column("pipeline_runs", "retry_of_table_ordinals")
    op.drop_column("pipeline_runs", "is_retry")
    op.drop_column("pipeline_runs", "parent_run_id")
    op.drop_column("pipeline_table_runs", "seatunnel_job_id")
