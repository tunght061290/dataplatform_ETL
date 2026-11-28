"""pipelines.mapping_rules (D-038, Phase 3.7b)

Revision ID: 009_pipeline_mapping_rules
Revises: 008_pipeline_source_selector
Create Date: 2026-05-14

Phase 3.7b — Wizard v2 Mapping core (D-038 Step 2/3/4):
- `pipelines.mapping_rules` JSONB nullable cho 3 nhóm config từ wizard v2:
  * `schema`: { auto_add_tables: bool, auto_update_schema: bool,
                on_breaking_change: "pause"|"version" } — Step 2
  * `rules`: [{kind, value?, pattern?, replacement?}] — Step 4 global mode
  * `sink_schema`: str (default lấy từ pipelines.sink_schema)
- Default `'{}'::jsonb` cho mọi row hiện có. NULL hợp lệ để tương thích
  ngược với pipeline cũ (wizard v1) — service layer dùng `.get(..., default)`.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "009_pipeline_mapping_rules"
down_revision: Union[str, None] = "008_pipeline_source_selector"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "pipelines",
        sa.Column(
            "mapping_rules",
            postgresql.JSONB(),
            nullable=True,
            server_default=sa.text("'{}'::jsonb"),
        ),
    )


def downgrade() -> None:
    op.drop_column("pipelines", "mapping_rules")
