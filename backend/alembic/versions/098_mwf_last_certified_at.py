"""Metadata workflow — last_certified_at cho recert định kỳ.

Revision ID: 098_mwf_last_certified
Revises: 097_transform_runs_snapshot
Create Date: 2026-07-20

Bối cảnh
--------
Recert định kỳ (re-attestation hằng năm — chuẩn DAMA/kiểm toán ngân hàng) cần
một mốc "được chứng nhận gần nhất" để tính "quá N tháng chưa tái chứng nhận".
`published_at` KHÔNG dùng được vì nó không đổi sau khi confirm_recert → workflow
đã tái chứng nhận vẫn bị coi là "cũ". Cột mới set khi publish VÀ khi
confirm_recert, nên luôn phản ánh lần chứng nhận gần nhất.

Backfill: hàng published cũ chưa có mốc → dùng published_at (xấp xỉ đúng: lần
chứng nhận gần nhất chính là lúc công bố nếu chưa từng recert).
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "098_mwf_last_certified"
down_revision: Union[str, None] = "097_transform_runs_snapshot"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "metadata_workflows",
        sa.Column("last_certified_at", sa.DateTime(timezone=True), nullable=True),
    )
    # Backfill: mốc chứng nhận = published_at cho các asset đã công bố.
    op.execute(
        "UPDATE metadata_workflows SET last_certified_at = published_at "
        "WHERE published_at IS NOT NULL AND last_certified_at IS NULL"
    )


def downgrade() -> None:
    op.drop_column("metadata_workflows", "last_certified_at")
