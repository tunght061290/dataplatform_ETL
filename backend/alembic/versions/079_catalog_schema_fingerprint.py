"""catalog schema_fingerprint — detect column-level changes (MỨC 1)

Revision ID: 079_catalog_schema_fingerprint
Revises: 078_lake_storage_snapshot
Create Date: 2026-06-04

Background
----------
Crawler chỉ phát hiện bảng MỚI (so pair set trước/sau crawl) nhưng KHÔNG
phát hiện thay đổi ở cấp cột (add/drop column, type/length change). Đây là
nguồn lỗi runtime của SeaTunnel/CDC khi DBA nguồn đổi schema âm thầm.

`schema_fingerprint` = sha256 hex của canonical-JSON columns list (sort by
name, chỉ giữ field stable: name/data_type/nullable/is_primary_key). Crawler
so sánh fingerprint cũ vs mới trong upsert_batch:
- match  → chỉ refresh last_crawled_at (skip JSONB write + diff)
- khác   → emit notification SCHEMA_CHANGE + ghi đè columns

Cột nullable (legacy rows = NULL) → trên lần crawl tiếp theo sẽ tự bù.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "079_catalog_schema_fingerprint"
down_revision: Union[str, None] = "078_lake_storage_snapshot"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "source_table_cache",
        sa.Column("schema_fingerprint", sa.String(length=64), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("source_table_cache", "schema_fingerprint")
