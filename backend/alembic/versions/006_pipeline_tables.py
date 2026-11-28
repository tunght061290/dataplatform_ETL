"""multi-table pipeline (D-028, Phase 3.5)

Revision ID: 006_pipeline_tables
Revises: 005_pipeline_runs_bytes
Create Date: 2026-05-13

D-028 — Schema-level Sync:
- `pipeline_tables`: 1-N rows per pipeline (source_schema/source_table/sink_table/
  field_mappings/where_filter/watermark_column/ordinal)
- `pipeline_table_runs`: per-table execution result (rows/bytes/duration/error)
  + denormalized source_table/sink_table snapshot (giữ display khi
  pipeline_tables row bị delete/replace)
- Thêm `pipeline_runs.total_tables/tables_succeeded/tables_failed` (nullable INT)
- Backfill: seed 1 row vào `pipeline_tables` cho mỗi pipeline cũ (ordinal=0)
  từ `pipelines.source_schema/source_table/field_mappings/where_filter/
  watermark_column` + `pipelines.sink_table`. Pipeline cũ giữ data nguyên,
  không xóa column legacy ở 006 (defer v3.0 — xem D-028 backward compat).
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "006_pipeline_tables"
down_revision: Union[str, None] = "005_pipeline_runs_bytes"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # ─── pipeline_tables ────────────────────────────────────────────────────
    op.create_table(
        "pipeline_tables",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("uuid_generate_v4()"),
        ),
        sa.Column("pipeline_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("source_schema", sa.String(255), nullable=True),
        sa.Column("source_table", sa.String(255), nullable=False),
        sa.Column("sink_table", sa.String(255), nullable=False),
        sa.Column(
            "field_mappings",
            postgresql.JSONB(),
            nullable=False,
            server_default=sa.text("'[]'::jsonb"),
        ),
        sa.Column("where_filter", sa.Text(), nullable=True),
        sa.Column("watermark_column", sa.String(255), nullable=True),
        sa.Column(
            "ordinal", sa.Integer(), nullable=False, server_default=sa.text("0")
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.ForeignKeyConstraint(
            ["pipeline_id"], ["pipelines.id"], ondelete="CASCADE"
        ),
        # Trong cùng pipeline, KHÔNG cho 2 tables ghi vào cùng sink_table
        # → tránh race write ghi đè.
        sa.UniqueConstraint(
            "pipeline_id", "sink_table", name="uq_pipe_tables_sink"
        ),
    )
    op.create_index(
        "idx_pipe_tables_pipeline",
        "pipeline_tables",
        ["pipeline_id", "ordinal"],
    )

    # ─── pipeline_table_runs ────────────────────────────────────────────────
    # FK pipeline_table_id = SET NULL: cho phép xóa/replace pipeline_tables
    # row (khi user sửa cấu hình) mà KHÔNG mất history runs cũ. Source/sink
    # name được denormalize vào row này để display vẫn đúng.
    op.create_table(
        "pipeline_table_runs",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("uuid_generate_v4()"),
        ),
        sa.Column("run_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column(
            "pipeline_table_id", postgresql.UUID(as_uuid=True), nullable=True
        ),
        # Snapshot tại thời điểm run (không đổi khi pipeline_tables update sau)
        sa.Column("source_schema", sa.String(255), nullable=True),
        sa.Column("source_table", sa.String(255), nullable=False),
        sa.Column("sink_table", sa.String(255), nullable=False),
        sa.Column(
            "ordinal", sa.Integer(), nullable=False, server_default=sa.text("0")
        ),
        sa.Column(
            "status",
            sa.String(20),
            nullable=False,
            server_default=sa.text("'pending'"),
        ),
        sa.Column(
            "rows_read",
            sa.BigInteger(),
            nullable=True,
            server_default=sa.text("0"),
        ),
        sa.Column(
            "rows_written",
            sa.BigInteger(),
            nullable=True,
            server_default=sa.text("0"),
        ),
        sa.Column(
            "rows_errored",
            sa.BigInteger(),
            nullable=True,
            server_default=sa.text("0"),
        ),
        sa.Column("bytes_read", sa.BigInteger(), nullable=True),
        sa.Column("bytes_written", sa.BigInteger(), nullable=True),
        sa.Column("duration_seconds", sa.Integer(), nullable=True),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.ForeignKeyConstraint(
            ["run_id"], ["pipeline_runs.id"], ondelete="CASCADE"
        ),
        sa.ForeignKeyConstraint(
            ["pipeline_table_id"],
            ["pipeline_tables.id"],
            ondelete="SET NULL",
        ),
    )
    op.create_index(
        "idx_ptr_run",
        "pipeline_table_runs",
        ["run_id", "ordinal"],
    )

    # ─── pipeline_runs: counters cho multi-table ────────────────────────────
    op.add_column(
        "pipeline_runs",
        sa.Column("total_tables", sa.Integer(), nullable=True),
    )
    op.add_column(
        "pipeline_runs",
        sa.Column("tables_succeeded", sa.Integer(), nullable=True),
    )
    op.add_column(
        "pipeline_runs",
        sa.Column("tables_failed", sa.Integer(), nullable=True),
    )

    # ─── Backfill: seed pipeline_tables từ pipelines cũ ─────────────────────
    # Mỗi pipeline cũ → 1 row pipeline_tables ordinal=0, copy nguyên các
    # field source/sink/mapping/filter/watermark.
    op.execute(
        """
        INSERT INTO pipeline_tables (
            id, pipeline_id, source_schema, source_table, sink_table,
            field_mappings, where_filter, watermark_column, ordinal, created_at
        )
        SELECT
            uuid_generate_v4(),
            p.id,
            p.source_schema,
            p.source_table,
            p.sink_table,
            COALESCE(p.field_mappings, '[]'::jsonb),
            p.where_filter,
            p.watermark_column,
            0,
            p.created_at
        FROM pipelines p
        WHERE NOT EXISTS (
            SELECT 1 FROM pipeline_tables pt WHERE pt.pipeline_id = p.id
        )
        """
    )


def downgrade() -> None:
    op.drop_column("pipeline_runs", "tables_failed")
    op.drop_column("pipeline_runs", "tables_succeeded")
    op.drop_column("pipeline_runs", "total_tables")
    op.drop_index("idx_ptr_run", table_name="pipeline_table_runs")
    op.drop_table("pipeline_table_runs")
    op.drop_index("idx_pipe_tables_pipeline", table_name="pipeline_tables")
    op.drop_table("pipeline_tables")
