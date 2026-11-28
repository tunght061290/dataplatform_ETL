"""metadata catalog cache (D-032/D-035/D-037, Phase 3.6)

Revision ID: 007_source_table_cache
Revises: 006_pipeline_tables
Create Date: 2026-05-13

Phase 3.6 — Metadata Catalog Architecture:
- `source_table_cache`: snapshot metadata các bảng nguồn theo connection
  (schema/table/row_count_est/size_bytes_est/columns/last_crawled_at).
  Populated bởi Dagster `catalog_sync_job`, UI/picker chỉ đọc từ cache.
- `catalog_crawl_runs`: tracking crawl history (status/started/finished/
  tables_crawled/error_message) — giống `pipeline_runs`.
- `connections.crawl_filter` JSONB: user khai báo includes/excludes pattern
  schemas/tables khi tạo connection → crawler apply filter ở SQL nguồn,
  không "crawl all rồi lọc" (D-037).
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "007_source_table_cache"
down_revision: Union[str, None] = "006_pipeline_tables"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # ─── connections.crawl_filter (D-037) ───────────────────────────────────
    op.add_column(
        "connections",
        sa.Column(
            "crawl_filter",
            postgresql.JSONB(),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
    )

    # ─── source_table_cache (D-032) ─────────────────────────────────────────
    op.create_table(
        "source_table_cache",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("uuid_generate_v4()"),
        ),
        sa.Column("connection_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("schema_name", sa.String(255), nullable=False),
        sa.Column("table_name", sa.String(255), nullable=False),
        # reltuples estimate, KHÔNG SELECT COUNT(*) — D-036
        sa.Column("row_count_est", sa.BigInteger(), nullable=True),
        # pg_relation_size estimate
        sa.Column("size_bytes_est", sa.BigInteger(), nullable=True),
        # JSONB: [{name, data_type, nullable, is_pii?}, ...]
        sa.Column(
            "columns",
            postgresql.JSONB(),
            nullable=False,
            server_default=sa.text("'[]'::jsonb"),
        ),
        sa.Column(
            "last_crawled_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.ForeignKeyConstraint(
            ["connection_id"], ["connections.id"], ondelete="CASCADE"
        ),
        sa.UniqueConstraint(
            "connection_id",
            "schema_name",
            "table_name",
            name="uq_source_table_cache",
        ),
    )
    op.create_index(
        "idx_stc_conn_schema",
        "source_table_cache",
        ["connection_id", "schema_name"],
    )
    # Cho server-side search bằng ILIKE
    op.create_index(
        "idx_stc_table_search",
        "source_table_cache",
        ["connection_id", "table_name"],
    )

    # ─── catalog_crawl_runs (D-035) ─────────────────────────────────────────
    op.create_table(
        "catalog_crawl_runs",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("uuid_generate_v4()"),
        ),
        sa.Column("connection_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column(
            "status",
            sa.String(20),
            nullable=False,
            server_default=sa.text("'pending'"),
        ),
        sa.Column(
            "trigger_source",
            sa.String(20),
            nullable=False,
            server_default=sa.text("'manual'"),
        ),
        sa.Column(
            "tables_crawled",
            sa.Integer(),
            nullable=False,
            server_default=sa.text("0"),
        ),
        sa.Column(
            "tables_skipped",
            sa.Integer(),
            nullable=False,
            server_default=sa.text("0"),
        ),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column("dagster_run_id", sa.String(64), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.ForeignKeyConstraint(
            ["connection_id"], ["connections.id"], ondelete="CASCADE"
        ),
    )
    op.create_index(
        "idx_ccr_conn",
        "catalog_crawl_runs",
        ["connection_id", sa.text("created_at DESC")],
    )


def downgrade() -> None:
    op.drop_index("idx_ccr_conn", table_name="catalog_crawl_runs")
    op.drop_table("catalog_crawl_runs")
    op.drop_index("idx_stc_table_search", table_name="source_table_cache")
    op.drop_index("idx_stc_conn_schema", table_name="source_table_cache")
    op.drop_table("source_table_cache")
    op.drop_column("connections", "crawl_filter")
