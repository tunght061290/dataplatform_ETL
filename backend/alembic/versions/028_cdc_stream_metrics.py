"""CDC stream metrics — time-series lag/throughput (M2.1, D-121).

Revision ID: 028_cdc_stream_metrics
Revises: 027_ai_feedback_table
Create Date: 2026-05-17

Per `docs/archive/CDC_INGESTION_PLAN.md` §5.1. Dagster sensor `cdc_metrics_poller`
ghi 1 row mỗi ~30s; PG giữ ~1h cho dashboard quick query; retention 30 ngày
xoá via `audit_log_cleanup_job` extension (defer M3).
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID


revision: str = "028_cdc_stream_metrics"
down_revision: Union[str, None] = "027_ai_feedback_table"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "cdc_stream_metrics",
        sa.Column(
            "pipeline_id",
            UUID(as_uuid=True),
            sa.ForeignKey("pipelines.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "observed_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("source_lag_ms", sa.BigInteger, nullable=True),
        sa.Column("target_lag_ms", sa.BigInteger, nullable=True),
        sa.Column("events_per_sec", sa.Integer, nullable=True),
        sa.Column("bytes_per_sec", sa.BigInteger, nullable=True),
        sa.Column("rows_read_total", sa.BigInteger, nullable=True),
        sa.Column("rows_written_total", sa.BigInteger, nullable=True),
        sa.Column("error_count", sa.Integer, server_default="0", nullable=False),
        sa.Column("last_error", sa.Text, nullable=True),
        sa.Column("phase", sa.String(16), nullable=True),
        sa.PrimaryKeyConstraint("pipeline_id", "observed_at"),
    )
    op.create_index(
        "idx_cdc_metrics_recent",
        "cdc_stream_metrics",
        ["pipeline_id", sa.text("observed_at DESC")],
    )


def downgrade() -> None:
    op.drop_index("idx_cdc_metrics_recent", table_name="cdc_stream_metrics")
    op.drop_table("cdc_stream_metrics")
