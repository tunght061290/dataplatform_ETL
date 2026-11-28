"""CDC schema drifts inbox (M2.7, D-121).

Revision ID: 029_cdc_schema_drifts
Revises: 028_cdc_stream_metrics
Create Date: 2026-05-17

Per `docs/archive/CDC_INGESTION_PLAN.md` §5. Mỗi pipeline `pipeline_type='cdc'` có
poller (Dagster sensor `cdc_drift_poller`) chạy 5min compare source DDL
với snapshot trước đó → ghi 1 row mỗi change detected (per column-level).

Policy enforcement (decided M2.7):
- `manual` → row trạng thái `pending`, user duyệt qua UI
- `auto_additive` → ADD COLUMN auto resolve (`approved` + `applied_at`)
- `ignore` → row `ignored` ngay khi detected
- DROP / type-change ALWAYS `pending` bất kể policy.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB, UUID


revision: str = "029_cdc_schema_drifts"
down_revision: Union[str, None] = "028_cdc_stream_metrics"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "cdc_schema_drifts",
        sa.Column(
            "id",
            UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column(
            "pipeline_id",
            UUID(as_uuid=True),
            sa.ForeignKey("pipelines.id", ondelete="CASCADE"),
            nullable=False,
        ),
        # Table identification (source side)
        sa.Column("source_schema", sa.String(128), nullable=False),
        sa.Column("source_table", sa.String(128), nullable=False),
        sa.Column("sink_table", sa.String(128), nullable=False),
        # Drift type: add_column | drop_column | type_change
        sa.Column("change_type", sa.String(32), nullable=False),
        sa.Column("column_name", sa.String(128), nullable=False),
        # Source type info (raw + canonical) — canonical for safer Iceberg map
        sa.Column("source_data_type", sa.String(64), nullable=True),
        sa.Column("prev_data_type", sa.String(64), nullable=True),  # type_change only
        sa.Column("is_nullable", sa.Boolean, nullable=True),
        # Status: pending | approved | rejected | ignored | applied | failed
        sa.Column(
            "status",
            sa.String(16),
            nullable=False,
            server_default="pending",
        ),
        sa.Column(
            "detected_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("resolved_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("applied_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("resolved_by", UUID(as_uuid=True), nullable=True),
        sa.Column("error_message", sa.Text, nullable=True),
        # Extra payload (e.g., for type_change: precision/scale)
        sa.Column("metadata", JSONB, nullable=True),
    )
    # 1 active row per (pipeline, table, column, change_type) — prevent dup
    # rows nếu poller chạy nhiều lần trước khi user resolve. Partial idx skip
    # resolved rows.
    op.create_index(
        "idx_cdc_drift_unique_pending",
        "cdc_schema_drifts",
        ["pipeline_id", "source_schema", "source_table", "column_name", "change_type"],
        unique=True,
        postgresql_where=sa.text("status = 'pending'"),
    )
    op.create_index(
        "idx_cdc_drift_pipe_status",
        "cdc_schema_drifts",
        ["pipeline_id", "status", sa.text("detected_at DESC")],
    )


def downgrade() -> None:
    op.drop_index("idx_cdc_drift_pipe_status", table_name="cdc_schema_drifts")
    op.drop_index("idx_cdc_drift_unique_pending", table_name="cdc_schema_drifts")
    op.drop_table("cdc_schema_drifts")
