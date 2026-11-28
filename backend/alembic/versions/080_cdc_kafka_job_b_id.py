"""cdc kafka — thêm seatunnel_job_id_b cho Job B (Kafka→Iceberg)

Revision ID: 080_cdc_kafka_job_b_id
Revises: 079_catalog_schema_fingerprint
Create Date: 2026-06-04

Background
----------
CDC 2-tầng (qua Kafka, Tăng 2): mỗi pipeline = 2 SeaTunnel job độc lập.
  - Job A (DB-CDC → Kafka)        : seatunnel_job_id (legacy column)
  - Job B (Kafka → Iceberg upsert): seatunnel_job_id_b (mới)

Pipeline CDC trực-tiếp (legacy) chỉ có 1 job → seatunnel_job_id_b = NULL.
Service code đọc CDC_VIA_KAFKA_ENABLED + via_kafka flag trên pipeline.cdc_config
để biết có 2 job hay không.

Cũng thêm seatunnel_job_config_b (TEXT) để lưu HOCON Job B tách bạch
(resume/redeploy không phải re-gen lúc có thể source_table_cache đã đổi).
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "080_cdc_kafka_job_b_id"
down_revision: Union[str, None] = "079_catalog_schema_fingerprint"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "pipelines",
        sa.Column("seatunnel_job_id_b", sa.String(length=100), nullable=True),
    )
    op.add_column(
        "pipelines",
        sa.Column("seatunnel_job_config_b", sa.Text(), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("pipelines", "seatunnel_job_config_b")
    op.drop_column("pipelines", "seatunnel_job_id_b")
