"""Data Gov S12 — cờ tái chứng nhận metadata khi nguồn đổi schema.

Revision ID: 082_mwf_recert_due
Revises: 081_mwf_stale_alert_matrix
Create Date: 2026-06-10

Metadata đã published nhưng source đổi schema → KHÔNG kéo cả spine về review
(sẽ phá access đang cấp), mà gắn cờ overlay `recert_due` (như Atlan/Collibra
"needs review"): asset vẫn published + truy cập được, nhưng UI cảnh báo + Data
Steward bấm xác nhận lại. batch_drift_service tự set; lịch sử recert nằm ở
transition log.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op


revision: str = "082_mwf_recert_due"
down_revision: Union[str, None] = "081_mwf_stale_alert_matrix"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column("metadata_workflows", sa.Column(
        "recert_due", sa.Boolean, nullable=False, server_default=sa.false()))
    op.add_column("metadata_workflows", sa.Column(
        "recert_reason", sa.Text, nullable=True))
    op.add_column("metadata_workflows", sa.Column(
        "recert_flagged_at", sa.DateTime(timezone=True), nullable=True))
    # Index riêng cho /stats đếm cờ (partial — chỉ vài asset due).
    op.create_index(
        "ix_mwf_recert_due", "metadata_workflows", ["recert_due"],
        postgresql_where=sa.text("recert_due = true"),
    )


def downgrade() -> None:
    op.drop_index("ix_mwf_recert_due", table_name="metadata_workflows")
    op.drop_column("metadata_workflows", "recert_flagged_at")
    op.drop_column("metadata_workflows", "recert_reason")
    op.drop_column("metadata_workflows", "recert_due")
