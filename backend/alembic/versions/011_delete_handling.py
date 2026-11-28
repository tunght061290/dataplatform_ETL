"""pipeline_tables.delete_handling — D-056 Phase 2 (2026-05-14)

Revision ID: 011_delete_handling
Revises: 010_pipeline_table_sync_mode
Create Date: 2026-05-14

Phase 2 (D-056 Y items) — DELETE handling per-table cho incremental sync:
- `delete_handling` ENUM-like VARCHAR(20): 'none' | 'soft' | 'hard'.
  * none: bỏ qua signal DELETE, không propagate sang sink (default — backward compat).
  * soft: propagate cột `is_deleted`/`deleted_at` từ source sang sink (giữ row, flag).
  * hard: emit DELETE statement ở sink (CHƯA implement codegen — defer Phase 3 vì
    SeaTunnel Zeta không native support; hiện validator BE từ chối với hint message).
- Áp dụng PER ROW; chỉ có nghĩa khi `pipeline_tables.sync_mode='incremental'`.
- Backfill default 'none' để mọi pipeline cũ giữ behavior cũ.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "011_delete_handling"
down_revision: Union[str, None] = "010_pipeline_table_sync_mode"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "pipeline_tables",
        sa.Column(
            "delete_handling",
            sa.String(20),
            nullable=False,
            server_default=sa.text("'none'"),
        ),
    )


def downgrade() -> None:
    op.drop_column("pipeline_tables", "delete_handling")
