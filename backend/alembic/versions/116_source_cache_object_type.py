"""Source catalog cache records whether an object is a TABLE or a VIEW.

The Oracle crawler listed TABLE objects only, so a view an operator can
SELECT (BSS QLSC.V_BC_SUCO_CSHT, 13/10/2026) never reached the table
picker. Views are now crawled when a connection opts in
(`crawl_filter.include_views`) or looked up one at a time; the picker labels
them and the CDC picker leaves them out, since LogMiner cannot capture a view.

Existing rows are all tables, which the server default records.

Revision ID: 116_source_cache_object_type
Revises: 115_backfill_scheduling
Create Date: 2026-10-13
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = "116_source_cache_object_type"
down_revision: Union[str, None] = "115_backfill_scheduling"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "source_table_cache",
        sa.Column(
            "object_type", sa.String(16), nullable=False, server_default="TABLE",
        ),
    )


def downgrade() -> None:
    op.drop_column("source_table_cache", "object_type")
