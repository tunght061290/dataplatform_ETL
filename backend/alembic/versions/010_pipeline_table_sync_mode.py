"""pipeline_tables.sync_mode — D-056 Smart Auto Incremental (Phase 3.7d)

Revision ID: 010_pipeline_table_sync_mode
Revises: 009_pipeline_mapping_rules
Create Date: 2026-05-14

Phase 3.7d (D-056) — Per-table sync_mode:
- Drop "multi-table incremental defer v3.0" restriction (D-022 amended).
- Mỗi `pipeline_tables` row có riêng `sync_mode` ('full_load'|'incremental')
  để pipeline đa bảng có thể trộn mode: vài bảng incremental theo
  `updated_at`, vài bảng full_load (không có cột timestamp).
- Pipeline-level `pipelines.sync_mode` vẫn giữ làm DEFAULT khi user không
  chỉ định riêng — backfill: copy pipelines.sync_mode xuống mọi
  pipeline_tables hiện có để giữ behavior cũ.
- Codegen sẽ dùng `pipeline_tables.sync_mode` (KHÔNG dùng pipelines.sync_mode)
  khi build SeaTunnel HOCON cho từng table.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "010_pipeline_table_sync_mode"
down_revision: Union[str, None] = "009_pipeline_mapping_rules"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # Default 'full_load' cho cột mới — backfill ngay sau đó từ pipelines.sync_mode.
    op.add_column(
        "pipeline_tables",
        sa.Column(
            "sync_mode",
            sa.String(20),
            nullable=False,
            server_default=sa.text("'full_load'"),
        ),
    )
    # Backfill: pipeline_tables.sync_mode = pipelines.sync_mode (giữ behavior
    # cũ — pipeline incremental single-table vẫn còn watermark + mode đúng).
    op.execute(
        """
        UPDATE pipeline_tables pt
        SET sync_mode = p.sync_mode
        FROM pipelines p
        WHERE pt.pipeline_id = p.id
          AND p.sync_mode IN ('full_load', 'incremental')
        """
    )


def downgrade() -> None:
    op.drop_column("pipeline_tables", "sync_mode")
