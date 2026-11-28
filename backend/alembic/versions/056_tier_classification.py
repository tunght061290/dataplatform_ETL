"""Transform tier classification — 3-tier scheduling M0.

Revision ID: 056_tier_classification
Revises: 055_pipeline_last_reconciled_at
Create Date: 2026-05-21

Background
----------
Phase M0 của 3-tier scheduling proposal (docs/proposals/scheduling_3tier_migration.md):
backend chuẩn bị field metadata mà classifier ghi nhãn để M1 sau này hiển thị
inline hint trên Transform list + SQL Workspace. Runtime KHÔNG đổi — cron sensor
chạy y như cũ; cột này chỉ là derived data.

Schema
------
`transform_models.tier_classification JSONB NULL` — payload classifier:
```
{
  "label": "STRONG_TIER2_CANDIDATE" | "TIER2_CANDIDATE"
         | "LEGITIMATE_TIER1" | "SLA_PINNED_TIER1",
  "show_banner": bool,
  "note": Optional[str],
  "tier_state": "ROOT_CRON" | "CASCADE" | "MANUAL_ONLY" | "HYBRID_SLA"
}
```
NULL = chưa classify HOẶC user đã action banner (Switch / Keep cron) → banner ẩn
vĩnh viễn (per user constraint: KHÔNG expire).

No index this phase — read pattern là single-model lookup theo PK đã có.
Bulk admin trang Migration Helper (M1) sẽ scan với GIN-like filter trên label
nếu cần — defer index decision tới khi có query plan thực tế.

Rollback
--------
DROP COLUMN. Không ảnh hưởng runtime vì classifier output là derived metadata.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql


revision: str = "056_tier_classification"
down_revision: Union[str, None] = "055_pipeline_last_reconciled_at"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "transform_models",
        sa.Column(
            "tier_classification",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=True,
        ),
    )


def downgrade() -> None:
    op.drop_column("transform_models", "tier_classification")
