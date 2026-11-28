"""merge cdc_bulk_snapshot + table_metrics heads

Revision ID: 092_merge_heads
Revises: 091_cdc_bulk_snapshot, eb3a379ef7b0
Create Date: 2026-06-15

Hai head song song (091 bulk_snapshot_state + eb3a table_metrics) cùng nhánh từ
090. Merge thuần — không có DDL — để alembic head trở về 1 head.
"""

from typing import Sequence, Union

revision: str = "092_merge_heads"
down_revision: Union[str, Sequence[str], None] = ("091_cdc_bulk_snapshot", "eb3a379ef7b0")
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    pass


def downgrade() -> None:
    pass
