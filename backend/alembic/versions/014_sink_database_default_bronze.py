"""sink_database default: datalake → bronze — Sprint E lakehouse cleanup (2026-05-15)

Revision ID: 014_sink_default_bronze
Revises: 013_dq_engine
Create Date: 2026-05-15

Sprint E cleanup: pipeline default sink_database chuyển từ legacy PG `datalake`
sang Iceberg `bronze` namespace.

LƯU Ý: Migration CHỈ đổi server_default cho pipeline mới. Pipeline cũ giữ
nguyên giá trị 'datalake' để tương thích ngược (PG datalake DB chưa bị drop).
"""
from typing import Sequence, Union

from alembic import op


revision: str = "014_sink_default_bronze"
down_revision: Union[str, None] = "013_dq_engine"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.alter_column(
        "pipelines",
        "sink_database",
        server_default="bronze",
    )


def downgrade() -> None:
    op.alter_column(
        "pipelines",
        "sink_database",
        server_default="datalake",
    )
