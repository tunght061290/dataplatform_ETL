"""pipeline_runs — thêm `heartbeat_at` cho liveness-based orphan sweeping

Revision ID: 088_runs_heartbeat
Revises: 087_mask_preset_params
Create Date: 2026-06-11

Background
----------
Sự cố run b4c38dcd (2026-06-11): orphan_run_sweeper reap theo TUỔI (60 phút)
trong khi SeaTunnel job batch lớn chạy hợp lệ 2h13' → run bị đánh failed lúc
11:05 dù job sống tới 12:17 (không ai stop → đốt nguồn vô ích thêm 1h).

`heartbeat_at` = nhịp tim của ingest poll loop (update mỗi ~30s khi op còn
sống). Sweeper chuyển sang liveness-based:
  - heartbeat tươi → KHÔNG BAO GIỜ reap, dù run chạy bao lâu;
  - heartbeat stale >10' + tuổi >15' → op chết thật → reap (nhanh hơn 60'),
    kèm best-effort stop SeaTunnel job;
  - heartbeat NULL (run cũ trước migration / op version cũ) → fallback
    threshold tuổi 60' như trước.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op


revision: str = "088_runs_heartbeat"
down_revision: Union[str, None] = "087_mask_preset_params"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "pipeline_runs",
        sa.Column("heartbeat_at", sa.DateTime(timezone=True), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("pipeline_runs", "heartbeat_at")
