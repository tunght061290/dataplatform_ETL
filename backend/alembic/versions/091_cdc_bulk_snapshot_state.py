"""CDC bulk-snapshot state + SCN tracking (Proposal 004)

Revision ID: 091_cdc_bulk_snapshot
Revises: 090_stc_columns_gin
Create Date: 2026-06-13

Background
----------
Pattern "Initial bulk load AS-OF SCN + CDC start from same SCN" cần 2 nơi lưu
trữ thêm:

1. `pipelines.bulk_state` JSONB — runtime state machine của bulk-snapshot
   service. Shape:
     {
       "phase": "capturing|flushing|provisioning|loading|promoting|
                 deploying_cdc|streaming|done|failed",
       "captured_scn": 12345678,
       "archive_flushed_at": "2026-06-13T10:00:00Z",
       "concurrency_limit": 4,
       "tables": [
         {
           "table_fqn": "BILLING.INVOICES",
           "partition_column": "INV_ID",
           "partition_kind": "numeric|rowid",
           "total_rows_est": 30_000_000,
           "rows_loaded": 28_500_000,
           "seatunnel_job_id": "j-...",
           "status": "pending|running|finished|failed",
           "error": null,
           "started_at": "...",
           "finished_at": "..."
         }
       ]
     }
   NULL = pipeline không dùng bulk_then_cdc (legacy initial/no_data).

2. `cdc_stream_metrics.snapshot_scn` / `.cdc_start_scn` — capture SCN của
   bulk dump (frozen) + SCN nơi Debezium thực sự bắt đầu stream. Cho phép
   reconciliation sau-bulk verify "Iceberg = source AS OF X + delta CDC".
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "091_cdc_bulk_snapshot"
down_revision: Union[str, None] = "090_stc_columns_gin"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "pipelines",
        sa.Column(
            "bulk_state",
            sa.dialects.postgresql.JSONB(),
            nullable=True,
        ),
    )
    op.add_column(
        "cdc_stream_metrics",
        sa.Column("snapshot_scn", sa.BigInteger(), nullable=True),
    )
    op.add_column(
        "cdc_stream_metrics",
        sa.Column("cdc_start_scn", sa.BigInteger(), nullable=True),
    )
    # Index để query "pipelines còn bulk_state.phase đang loading" cho worker
    # poll loop. Partial GIN expression nhẹ, không impact insert.
    op.execute(
        "CREATE INDEX IF NOT EXISTS idx_pipelines_bulk_phase "
        "ON pipelines ((bulk_state->>'phase')) "
        "WHERE bulk_state IS NOT NULL"
    )


def downgrade() -> None:
    op.execute("DROP INDEX IF EXISTS idx_pipelines_bulk_phase")
    op.drop_column("cdc_stream_metrics", "cdc_start_scn")
    op.drop_column("cdc_stream_metrics", "snapshot_scn")
    op.drop_column("pipelines", "bulk_state")
