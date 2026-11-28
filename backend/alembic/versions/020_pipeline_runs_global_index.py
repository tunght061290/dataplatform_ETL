"""pipeline_runs global firehose index — Plan A D5 (2026-05-16)

Revision ID: 020_runs_global_idx
Revises: 019_settings_sso
Create Date: 2026-05-16

Thêm composite index (created_at DESC, id DESC) cho endpoint
`GET /pipelines/runs` (global firehose). Index hiện tại
`idx_runs_pipeline(pipeline_id, created_at DESC)` chỉ cover per-pipeline,
không dùng được cho keyset pagination cross-pipeline.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op


revision: str = "020_runs_global_idx"
down_revision: Union[str, None] = "019_settings_sso"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # SQLAlchemy `Index` builder doesn't expose per-column DESC for index
    # column lists in a portable way → use raw SQL. Table is still small in
    # this phase, plain CREATE INDEX (non-concurrent) is fine.
    op.execute(
        sa.text(
            "CREATE INDEX IF NOT EXISTS idx_runs_created_at_id "
            "ON pipeline_runs (created_at DESC, id DESC)"
        )
    )


def downgrade() -> None:
    op.execute(sa.text("DROP INDEX IF EXISTS idx_runs_created_at_id"))
