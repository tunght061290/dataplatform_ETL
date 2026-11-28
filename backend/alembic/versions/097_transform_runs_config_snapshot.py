"""Transform runs config snapshot + active run index.

Revision ID: 097_transform_runs_snapshot
Revises: 096_data_started_at
Create Date: 2026-06-23

Bối cảnh
--------
Trước fix này, Dagster `transform_run_op` đọc `transform_models.sql_content`
LIVE tại thời điểm execute. Nếu user sửa SQL ngay sau khi bấm Build → worker
đọc SQL MỚI thay vì SQL lúc trigger → run kết quả không khớp ý định. Redis
lock chỉ ngăn 2 build đồng thời, không snapshot.

Migration này:
  1. Thêm `transform_runs.config_snapshot JSONB` — chứa toàn bộ field cần
     thiết để rebuild model lúc run: sql_content, source_dialect, engine,
     materialization, layer, incremental_strategy, unique_key,
     incremental_predicate, on_schema_change, target_database,
     target_schema, params, run_date, model_version_no.
     Backfill = NULL cho row cũ; op fallback đọc live model nếu snapshot
     trống (back-compat, vì row cũ đã chạy xong từ lâu).
  2. Thêm partial index `ix_transform_runs_active` để API `ModelOut` join
     nhanh lấy active run (status IN ('pending','running')) — không quét
     toàn bảng mỗi list-models call.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "097_transform_runs_snapshot"
down_revision: Union[str, None] = "096_data_started_at"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "transform_runs",
        sa.Column(
            "config_snapshot",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=True,
        ),
    )
    # Partial index — only matters for active rows. Small bitmap, fast
    # latest-active lookup per model. WHERE clause matches the predicate
    # used by repository.active_run_for_models().
    op.create_index(
        "ix_transform_runs_active",
        "transform_runs",
        ["model_id", "created_at"],
        postgresql_where=sa.text("status IN ('pending', 'running')"),
    )


def downgrade() -> None:
    op.drop_index("ix_transform_runs_active", table_name="transform_runs")
    op.drop_column("transform_runs", "config_snapshot")
