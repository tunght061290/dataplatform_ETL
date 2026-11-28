"""Widen pipeline_tables.watermark_initial to 255 cho biểu thức Jinja động.

Revision ID: 095_watermark_initial_widen
Revises: 094_transform_vars_params
Create Date: 2026-06-23

User có thể nhập biểu thức `{{ run_date_offset(-1, fmt='yyyymmdd') }}` để
mỗi run scheduler tự resolve giá trị watermark thực tế. 64 ký tự không đủ
cho biểu thức lồng nhau; nâng lên 255 (vẫn rẻ trên BTREE/index, không index
trên cột này).
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

revision: str = "095_watermark_initial_widen"
down_revision: Union[str, None] = "094_transform_vars_params"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.alter_column(
        "pipeline_tables",
        "watermark_initial",
        existing_type=sa.String(length=64),
        type_=sa.String(length=255),
        existing_nullable=True,
    )


def downgrade() -> None:
    op.alter_column(
        "pipeline_tables",
        "watermark_initial",
        existing_type=sa.String(length=255),
        type_=sa.String(length=64),
        existing_nullable=True,
    )
