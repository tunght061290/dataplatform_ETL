"""query_profiles for T1.1 Query Profile Visualizer (2026-05-16)

Revision ID: 022_query_profiles
Revises: 021_iceberg_dropped
Create Date: 2026-05-16

Stores StarRocks EXPLAIN ANALYZE output keyed by query_id (same UUID as
query_history.id). Schema is JSONB for the parsed operator tree + raw text
fallback for cases where parsing fails. Retention is 30d in prod / 7d on dev
via the existing query_profile_cleanup_schedule.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB, UUID


revision: str = "022_query_profiles"
down_revision: Union[str, None] = "021_iceberg_dropped"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "query_profiles",
        sa.Column(
            "query_id",
            UUID(as_uuid=True),
            sa.ForeignKey("query_history.id", ondelete="CASCADE"),
            primary_key=True,
        ),
        sa.Column("plan_text", sa.Text, nullable=True),
        sa.Column("profile_json", JSONB, nullable=True),
        sa.Column("bytes_scanned", sa.BigInteger, nullable=True),
        sa.Column("rows_in", sa.BigInteger, nullable=True),
        sa.Column("rows_out", sa.BigInteger, nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
    )
    op.create_index(
        "idx_query_profiles_created", "query_profiles", ["created_at"]
    )


def downgrade() -> None:
    op.drop_index("idx_query_profiles_created", table_name="query_profiles")
    op.drop_table("query_profiles")
