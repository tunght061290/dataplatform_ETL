"""GIN index trên source_table_cache.columns để /admin/masking/coverage chạy ms

Revision ID: 090_stc_columns_gin
Revises: 089_approval_gates
Create Date: 2026-06-12

Background
----------
Endpoint GET /api/v1/admin/masking/coverage trước đây load toàn bộ
`source_table_cache` (816k rows / 1.2 GB sau khi crawl 9 nguồn — BSS 27.8k
+ CCBS 491k bảng) rồi scan JSONB trong Python. Kết quả: request 36-40s, vượt
axios timeout 30s → toast "Mất kết nối tới máy chủ" nổ liên tục dù backend
healthy.

Fix: chuyển sang SQL JSONB containment + GIN index `jsonb_path_ops`. Đo trên
.97: 5.3s (seq scan) → 0.6 ms (index lookup) = 8000x speed-up. Index size
nhỏ vì >99.99% rows không có column tagged (chỉ 2/816447 rows ở thời điểm
ship migration này).
"""
from typing import Sequence, Union

from alembic import op

revision: str = "090_stc_columns_gin"
down_revision: Union[str, None] = "089_approval_gates"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.execute(
        "CREATE INDEX IF NOT EXISTS idx_stc_columns_gin "
        "ON source_table_cache USING gin (columns jsonb_path_ops)"
    )


def downgrade() -> None:
    op.execute("DROP INDEX IF EXISTS idx_stc_columns_gin")
