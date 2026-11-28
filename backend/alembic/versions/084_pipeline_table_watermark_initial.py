"""pipeline_tables — thêm cột `watermark_initial` (Mốc bắt đầu incremental)

Revision ID: 084_watermark_initial
Revises: 083_merge_heads
Create Date: 2026-06-11

Background
----------
Incremental hiện chỉ có cận dưới TỰ ĐỘNG lớn dần (`wm_col > MAX lần trước`);
lần chạy ĐẦU không có cận → rơi về `1=1` = quét sạch nguồn. Hệ quả:
  - Bảng nguồn khổng lồ (vd 10 tỷ dòng, chỉ cần 2 năm) → kéo full.
  - Chuyển full_load→incremental khi đích đã có data → lần đầu `1=1` APPEND
    → nhân đôi toàn bộ.

`watermark_initial` là INTENT do user đặt (TÁCH khỏi tiến độ
`pipelines.last_sync_state`). Lần đầu (chưa có run watermark) + có giá trị này
→ codegen/substitution sinh `wm_col >= initial` (inclusive) thay vì `1=1`.
NULL = giữ hành vi cũ (full lần đầu — hợp bảng nhỏ/tĩnh). Re-save KHÔNG đụng
tiến độ nên không reset incremental đang chạy.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "084_watermark_initial"
down_revision: Union[str, None] = "083_merge_heads"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "pipeline_tables",
        sa.Column("watermark_initial", sa.String(length=64), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("pipeline_tables", "watermark_initial")
