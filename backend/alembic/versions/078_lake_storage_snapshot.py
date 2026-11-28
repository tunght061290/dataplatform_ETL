"""lake_storage_snapshot — daily storage size collector (ISS-29-BE)

Revision ID: 078_lake_storage_snapshot
Revises: 077_dq_owner_alert_matrix
Create Date: 2026-05-30

Backs the Storage Analytics "size-growth" chart. information_schema only
holds a point-in-time size, so we accumulate one row per (date, catalog)
via a daily arq cron (app/queue/tasks/storage_snapshot.py). The endpoint
GET /storage-analytics/size-growth reads back the time series.

bytes_total source per catalog:
- default_catalog (mart, SR Internal): SUM(information_schema DATA_LENGTH)
- iceberg_catalog (raw, MinIO):        SUM(Iceberg snapshot total-files-size)
  (SR DATA_LENGTH is 0 for external Iceberg — files live on MinIO)
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "078_lake_storage_snapshot"
down_revision: Union[str, None] = "077_dq_owner_alert_matrix"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "lake_storage_snapshot",
        sa.Column("snapshot_date", sa.Date(), nullable=False),
        sa.Column("catalog", sa.String(length=64), nullable=False),
        sa.Column("bytes_total", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("table_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column(
            "captured_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("NOW()"),
        ),
        sa.PrimaryKeyConstraint("snapshot_date", "catalog"),
    )


def downgrade() -> None:
    op.drop_table("lake_storage_snapshot")
