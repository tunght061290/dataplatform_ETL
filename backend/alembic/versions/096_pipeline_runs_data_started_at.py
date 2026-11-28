"""Thêm pipeline_runs.data_started_at cho rec/s chính xác.

Revision ID: 096_data_started_at
Revises: 095_watermark_initial_widen
Create Date: 2026-06-23

`started_at` = thời điểm Dagster mark run='running' (ngay khi submit). Trước
khi SeaTunnel đọc dòng đầu tiên có 30-60s overhead (numeric profile probe,
truncate sink, REST catalog submit). Trước fix này rec/s = rows / (now -
started_at) → con số hiển thị thấp 2-5× so với throughput thực.

`data_started_at` = thời điểm có rows_written > 0 lần đầu (poll loop set
một lần, sau đó immutable). FE tính rec/s = rows / (now - data_started_at).
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

revision: str = "096_data_started_at"
down_revision: Union[str, None] = "095_watermark_initial_widen"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "pipeline_runs",
        sa.Column(
            "data_started_at",
            sa.DateTime(timezone=True),
            nullable=True,
        ),
    )


def downgrade() -> None:
    op.drop_column("pipeline_runs", "data_started_at")
