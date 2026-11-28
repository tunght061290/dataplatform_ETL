"""iceberg_dropped_tables trash for UNDROP — T1.6 (2026-05-16)

Revision ID: 021_iceberg_dropped
Revises: 020_runs_global_idx
Create Date: 2026-05-16

Backing store for Snowflake-parity `UNDROP TABLE` (BUILD_ROADMAP_FINAL.md §T1.6).
When a user DROPs an Iceberg table, the metadata + last snapshot id are moved
here (table itself stays on MinIO until purge). Admin can restore within the
retention window by registering the snapshot back into the Iceberg catalog.

Retention: default 30 days. Older rows are swept by the existing
`audit_log_cleanup_schedule` family in `orchestration/schedules/retention.py`
(separate follow-up — sweep purges underlying Iceberg files too).
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB, UUID


revision: str = "021_iceberg_dropped"
down_revision: Union[str, None] = "020_runs_global_idx"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "iceberg_dropped_tables",
        sa.Column(
            "id",
            UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column("namespace", sa.String(255), nullable=False),
        sa.Column("table_name", sa.String(255), nullable=False),
        sa.Column("fqn", sa.String(512), nullable=False),
        sa.Column("snapshot_id", sa.BigInteger, nullable=True),
        sa.Column("metadata_location", sa.Text, nullable=True),
        sa.Column("schema_snapshot", JSONB, nullable=True),
        sa.Column(
            "dropped_by",
            UUID(as_uuid=True),
            sa.ForeignKey("users.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column(
            "dropped_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "restored_at",
            sa.DateTime(timezone=True),
            nullable=True,
        ),
        sa.Column(
            "restored_by",
            UUID(as_uuid=True),
            sa.ForeignKey("users.id", ondelete="SET NULL"),
            nullable=True,
        ),
    )
    op.create_index(
        "idx_dropped_tables_fqn", "iceberg_dropped_tables", ["fqn"]
    )
    # Active = not yet restored. Partial index so list-droppable stays fast.
    op.execute(
        sa.text(
            "CREATE INDEX idx_dropped_tables_active ON iceberg_dropped_tables "
            "(dropped_at DESC) WHERE restored_at IS NULL"
        )
    )


def downgrade() -> None:
    op.drop_index("idx_dropped_tables_active", table_name="iceberg_dropped_tables")
    op.drop_index("idx_dropped_tables_fqn", table_name="iceberg_dropped_tables")
    op.drop_table("iceberg_dropped_tables")
