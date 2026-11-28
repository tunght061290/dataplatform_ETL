"""Add idx_runs_status_started for monitoring dashboard KPI hot paths.

Revision ID: 044_runs_status_started_idx
Revises: 043_pipeline_connection_ondelete_restrict
Create Date: 2026-05-19

Background — Module 8 audit P1-2
--------------------------------
Existing indices on `pipeline_runs`:
- `idx_runs_pipeline (pipeline_id, created_at DESC)` from 004_pipelines
- `idx_runs_created_at_id (created_at DESC, id DESC)` from 020

NEITHER covers the dashboard hot path:

    SELECT count(*) FROM pipeline_runs
    WHERE status = 'success' AND started_at >= cutoff

The Monitoring Overview KPIs run FOUR such scans every 30s (success_24h,
failed_24h, success_today, failed_today). At ~100k rows a sequential
scan is ~5-20ms each. As tenants accumulate runs this degrades roughly
linearly; banks expect <100ms dashboard refresh.

This composite index `(status, started_at DESC)` lets PostgreSQL serve
both equality (status) + range (started_at >= cutoff) from the index
alone, dropping the 4 KPI queries to <1ms each at typical cardinality.

DESC matches the common ORDER BY started_at DESC pattern in recent-runs
endpoint too, so the same index covers those probes.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op


revision: str = "044_runs_status_started_idx"
down_revision: Union[str, None] = "043_pipeline_connection_ondelete_restrict"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # Per-column DESC requires raw SQL — SQLAlchemy `op.create_index` does
    # not expose direction args portably. Same pattern as migration 020.
    op.execute(
        sa.text(
            "CREATE INDEX IF NOT EXISTS idx_runs_status_started "
            "ON pipeline_runs (status, started_at DESC)"
        )
    )


def downgrade() -> None:
    op.execute(sa.text("DROP INDEX IF EXISTS idx_runs_status_started"))
