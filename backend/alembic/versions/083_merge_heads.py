"""Merge 2 chain alembic: 081_connection_extra (deploy/company-97) ↔ 082_mwf_recert_due (main).

Revision ID: 083_merge_heads
Revises: 081_connection_extra, 082_mwf_recert_due
Create Date: 2026-06-10

Background
----------
Nhánh `deploy/company-97` và `main` phát triển song song từ điểm chung
`078_lake_storage_snapshot`:

  deploy/company-97 chain:
    078_lake_storage_snapshot
      → 079_catalog_schema_fingerprint
      → 080_cdc_kafka_job_b_id
      → 081_connection_extra          (head A)

  main chain (10 commit feature metadata-gov 2026-06-10):
    078_lake_storage_snapshot
      → 079_metadata_workflow
      → 080_metadata_access_request
      → 081_mwf_stale_alert_matrix
      → 082_mwf_recert_due             (head B)

Sau `git merge origin/main` → alembic thấy 2 head → `alembic upgrade head`
fail "Multiple head revisions are present". Migration này là **node hội tụ
KHÔNG-OP** — chỉ làm graph node để 2 chain gặp nhau, không thay đổi schema.

Trên prod .97 (DB hiện ở 081_connection_extra):
  alembic upgrade head → apply tuần tự 079_meta..082_meta (4 bảng MWF mới)
  → apply 083_merge_heads (no-op) → kết thúc với 1 head duy nhất.

Đây là pattern chuẩn `alembic merge`, không phải hack.
"""
from typing import Sequence, Union

# Alembic identifiers
revision: str = "083_merge_heads"
down_revision: Union[str, Sequence[str], None] = (
    "081_connection_extra",
    "082_mwf_recert_due",
)
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # No-op: chỉ hội tụ 2 chain, không có DDL.
    pass


def downgrade() -> None:
    # No-op: đối xứng với upgrade.
    pass
