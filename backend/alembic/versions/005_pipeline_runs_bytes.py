"""add bytes_read/bytes_written to pipeline_runs (Phase 3.4)

Revision ID: 005_pipeline_runs_bytes
Revises: 004_pipelines
Create Date: 2026-05-13

Phase 3.4 — real-time observability: lưu bytes throughput parsed từ SeaTunnel
metrics (SourceReceivedBytes / SinkWriteBytes). Cho phép FE compute MB/sec.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "005_pipeline_runs_bytes"
down_revision: Union[str, None] = "004_pipelines"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "pipeline_runs",
        sa.Column("bytes_read", sa.BigInteger(), nullable=True),
    )
    op.add_column(
        "pipeline_runs",
        sa.Column("bytes_written", sa.BigInteger(), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("pipeline_runs", "bytes_written")
    op.drop_column("pipeline_runs", "bytes_read")
