"""pipelines.source_selector (D-033, Phase 3.6.1)

Revision ID: 008_pipeline_source_selector
Revises: 007_source_table_cache
Create Date: 2026-05-13

Phase 3.6.1 — Lazy source selector cho Pipeline (D-033):
- `pipelines.source_selector` JSONB: `{mode, schema_name, pattern, exclude[]}`
  với `mode ∈ {explicit, pattern, schema_all}`.
- `explicit` (default): legacy path, dùng `pipeline_tables` rows đã persist
  ở create-time. `pattern` / `schema_all`: expand TẠI TRIGGER bằng cách
  query `source_table_cache` (KHÔNG hit source DB — D-035).
- Default `{"mode": "explicit"}` cho mọi row hiện có. NULL không hợp lệ.
- `source_table` / `sink_table` chuyển sang NULLABLE — pattern/schema_all
  pipeline KHÔNG có "single table". Legacy/explicit row giữ nguyên NOT NULL
  ngầm qua validator service layer.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "008_pipeline_source_selector"
down_revision: Union[str, None] = "007_source_table_cache"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "pipelines",
        sa.Column(
            "source_selector",
            postgresql.JSONB(),
            nullable=False,
            server_default=sa.text("""'{"mode": "explicit"}'::jsonb"""),
        ),
    )
    op.alter_column("pipelines", "source_table", nullable=True)
    op.alter_column("pipelines", "sink_table", nullable=True)


def downgrade() -> None:
    op.alter_column("pipelines", "source_table", nullable=False)
    op.alter_column("pipelines", "sink_table", nullable=False)
    op.drop_column("pipelines", "source_selector")
