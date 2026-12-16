"""Snapshot SSH registry (a snapshot source server) for the Iceberg lake.

The models, API and service for Snapshot SSH pipelines were ported with the
batch work (99b53e0), but the two tables they read and write never were, so a
snapshot pipeline could not exist here. This creates them in the shape the SS
deployment reached after its migrations 105, 106 and 109 — control-plane state
only. The snapshot data itself lands in Iceberg tables written by
`app.services.hrm_snapshot_loader`.

Revision ID: 112_snapshot_ssh_registry
Revises: 111_batch_publish_intents
Create Date: 2026-09-25
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "112_snapshot_ssh_registry"
down_revision: Union[str, None] = "111_batch_publish_intents"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def _timestamps() -> list[sa.Column]:
    return [
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False,
                  server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False,
                  server_default=sa.func.now()),
    ]


def upgrade() -> None:
    op.execute("ALTER TABLE pipelines ADD COLUMN IF NOT EXISTS snapshot_config JSONB")
    op.create_table(
        "snapshot_instances",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("pipeline_id", postgresql.UUID(as_uuid=True),
                  sa.ForeignKey("pipelines.id", ondelete="CASCADE"), nullable=False),
        sa.Column("snapshot_key", sa.String(15), nullable=False),
        sa.Column("snapshot_window", sa.String(4), nullable=False),
        sa.Column("source_path", sa.Text(), nullable=False),
        sa.Column("state", sa.String(32), nullable=False, server_default="discovered"),
        sa.Column("manifest_hash", sa.String(128)),
        sa.Column("schema_hash", sa.String(128)),
        sa.Column("table_count", sa.Integer()),
        sa.Column("column_count", sa.Integer()),
        sa.Column("source_row_count", sa.BigInteger()),
        sa.Column("target_row_count", sa.BigInteger()),
        sa.Column("diff_count", sa.BigInteger()),
        sa.Column("dq_error_count", sa.BigInteger()),
        sa.Column("observed_at", sa.DateTime(timezone=True), nullable=False,
                  server_default=sa.func.now()),
        sa.Column("ready_at", sa.DateTime(timezone=True)),
        sa.Column("completed_at", sa.DateTime(timezone=True)),
        sa.Column("metadata", postgresql.JSONB(), nullable=False,
                  server_default=sa.text("'{}'::jsonb")),
        *_timestamps(),
        sa.UniqueConstraint("pipeline_id", "snapshot_key", name="uq_snapshot_pipeline_key"),
        sa.CheckConstraint("snapshot_window IN ('1200','2300')", name="ck_snapshot_window"),
        sa.CheckConstraint(
            "state IN ('discovered','waiting_files','ready','validated',"
            "'legacy_success','gold_running','gold_success','gold_failed',"
            "'validation_failed','missing')",
            name="ck_snapshot_state",
        ),
    )
    op.create_index("idx_snapshot_pipeline_observed", "snapshot_instances",
                    ["pipeline_id", "observed_at"])
    op.create_index("idx_snapshot_pipeline_state", "snapshot_instances",
                    ["pipeline_id", "state"])
    op.create_table(
        "snapshot_files",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("snapshot_id", postgresql.UUID(as_uuid=True),
                  sa.ForeignKey("snapshot_instances.id", ondelete="CASCADE"),
                  nullable=False),
        sa.Column("source_table", sa.String(255), nullable=False),
        sa.Column("file_name", sa.String(512), nullable=False),
        sa.Column("size_bytes", sa.BigInteger()),
        sa.Column("modified_at", sa.DateTime(timezone=True)),
        sa.Column("row_count", sa.BigInteger()),
        sa.Column("column_count", sa.Integer()),
        sa.Column("state", sa.String(32), nullable=False, server_default="observed"),
        sa.Column("error_message", sa.Text()),
        sa.Column("metadata", postgresql.JSONB(), nullable=False,
                  server_default=sa.text("'{}'::jsonb")),
        *_timestamps(),
        sa.UniqueConstraint("snapshot_id", "file_name", name="uq_snapshot_file_name"),
        sa.CheckConstraint(
            "state IN ('observed','stable','validated','loading','reconciled',"
            "'load_failed','mismatch','invalid','missing')",
            name="ck_snapshot_file_state",
        ),
    )
    op.create_index("idx_snapshot_file_snapshot", "snapshot_files", ["snapshot_id"])
    op.create_index("idx_snapshot_file_table", "snapshot_files", ["source_table"])


def downgrade() -> None:
    op.drop_index("idx_snapshot_file_table", table_name="snapshot_files")
    op.drop_index("idx_snapshot_file_snapshot", table_name="snapshot_files")
    op.drop_table("snapshot_files")
    op.drop_index("idx_snapshot_pipeline_state", table_name="snapshot_instances")
    op.drop_index("idx_snapshot_pipeline_observed", table_name="snapshot_instances")
    op.drop_table("snapshot_instances")
