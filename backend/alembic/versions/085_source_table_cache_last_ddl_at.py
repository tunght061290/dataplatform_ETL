"""source_table_cache — thêm cột `last_ddl_at` cho incremental crawl

Revision ID: 085_last_ddl_at
Revises: 084_watermark_initial
Create Date: 2026-06-11

Background
----------
Crawl Oracle nguồn lớn (CCBS 491k bảng, BSS 27k) hôm nay phải scan toàn bộ
ALL_TAB_COLUMNS mỗi lần — 15M+ rows cho CCBS, tốn 20 phút. Khi user mở wizard
2 lần liên tiếp trong ngày: re-crawl lặp lại đúng công việc đã làm.

`last_ddl_at` lưu `ALL_OBJECTS.LAST_DDL_TIME` của bảng từ Oracle. Lần sau crawl
chỉ cần probe DDL time (1 query nhẹ/schema), diff với cache: bảng có
ddl == cache → bỏ qua ALL_TAB_COLUMNS; chỉ ALTER/CREATE/COMMENT mới re-fetch.

NULL = chưa biết (lần đầu sau migration, hoặc nguồn không phải Oracle). NULL
luôn = mismatch → full fetch lần đầu sau migration; sau đó tăng tốc.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op


revision: str = "085_last_ddl_at"
down_revision: Union[str, None] = "084_watermark_initial"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "source_table_cache",
        sa.Column("last_ddl_at", sa.DateTime(timezone=True), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("source_table_cache", "last_ddl_at")
