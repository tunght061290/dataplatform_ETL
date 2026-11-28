"""create pipelines + pipeline_runs + dbt_models + dbt_model_versions (M2)

Revision ID: 004_pipelines
Revises: 003_query
Create Date: 2026-05-13

Schema theo docs/02_DATABASE_SCHEMA.md mục pipelines/pipeline_runs/dbt_models.
DQ tables (dq_rules, dq_results) sẽ tạo ở Phase 5.2 — KHÔNG include ở migration này.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "004_pipelines"
down_revision: Union[str, None] = "003_query"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # ─── pipelines ──────────────────────────────────────────────────────────
    op.create_table(
        "pipelines",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("uuid_generate_v4()"),
        ),
        sa.Column("name", sa.String(200), nullable=False, unique=True),
        sa.Column("description", sa.Text(), nullable=True),
        # Source
        sa.Column(
            "source_connection_id", postgresql.UUID(as_uuid=True), nullable=False
        ),
        sa.Column("source_schema", sa.String(255), nullable=True),
        sa.Column("source_table", sa.String(255), nullable=False),
        # Sink
        sa.Column(
            "sink_database",
            sa.String(255),
            nullable=False,
            server_default=sa.text("'datalake'"),
        ),
        sa.Column(
            "sink_schema",
            sa.String(255),
            nullable=False,
            server_default=sa.text("'raw'"),
        ),
        sa.Column("sink_table", sa.String(255), nullable=False),
        # Sync
        sa.Column(
            "sync_mode",
            sa.String(20),
            nullable=False,
            server_default=sa.text("'full_load'"),
        ),
        sa.Column("watermark_column", sa.String(255), nullable=True),
        # Field mapping + filter
        sa.Column(
            "field_mappings",
            postgresql.JSONB(),
            nullable=False,
            server_default=sa.text("'[]'::jsonb"),
        ),
        sa.Column("where_filter", sa.Text(), nullable=True),
        sa.Column(
            "batch_size",
            sa.Integer(),
            nullable=False,
            server_default=sa.text("10000"),
        ),
        sa.Column("partition_column", sa.String(255), nullable=True),
        sa.Column(
            "parallelism",
            sa.Integer(),
            nullable=False,
            server_default=sa.text("2"),
        ),
        sa.Column(
            "error_handling",
            sa.String(20),
            nullable=False,
            server_default=sa.text("'abort_job'"),
        ),
        # Schedule
        sa.Column(
            "schedule_type",
            sa.String(20),
            nullable=False,
            server_default=sa.text("'manual'"),
        ),
        sa.Column("cron_expression", sa.String(100), nullable=True),
        sa.Column(
            "depends_on_pipeline_id", postgresql.UUID(as_uuid=True), nullable=True
        ),
        sa.Column(
            "retry_count", sa.Integer(), nullable=False, server_default=sa.text("3")
        ),
        sa.Column(
            "retry_interval_minutes",
            sa.Integer(),
            nullable=False,
            server_default=sa.text("5"),
        ),
        # dbt + SeaTunnel artifacts
        sa.Column("dbt_model_name", sa.String(255), nullable=True),
        sa.Column("seatunnel_job_config", sa.Text(), nullable=True),
        sa.Column("seatunnel_job_id", sa.String(100), nullable=True),
        # [FIX-3] Incremental sync state
        sa.Column(
            "last_sync_state",
            postgresql.JSONB(),
            nullable=True,
            server_default=sa.text("'{}'::jsonb"),
        ),
        # Status
        sa.Column(
            "status",
            sa.String(20),
            nullable=False,
            server_default=sa.text("'draft'"),
        ),
        sa.Column(
            "version", sa.Integer(), nullable=False, server_default=sa.text("1")
        ),
        sa.Column("created_by", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.ForeignKeyConstraint(["source_connection_id"], ["connections.id"]),
        sa.ForeignKeyConstraint(["depends_on_pipeline_id"], ["pipelines.id"]),
        sa.ForeignKeyConstraint(["created_by"], ["users.id"]),
    )
    op.create_index("idx_pipe_status", "pipelines", ["status"])

    # ─── pipeline_runs ──────────────────────────────────────────────────────
    op.create_table(
        "pipeline_runs",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("uuid_generate_v4()"),
        ),
        sa.Column("pipeline_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("run_number", sa.Integer(), nullable=False),
        sa.Column("dagster_run_id", sa.String(100), nullable=True),
        sa.Column(
            "status",
            sa.String(20),
            nullable=False,
            server_default=sa.text("'pending'"),
        ),
        sa.Column(
            "triggered_by",
            sa.String(20),
            nullable=False,
            server_default=sa.text("'schedule'"),
        ),
        sa.Column(
            "triggered_by_user", postgresql.UUID(as_uuid=True), nullable=True
        ),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("duration_seconds", sa.Integer(), nullable=True),
        sa.Column(
            "rows_read", sa.BigInteger(), nullable=True, server_default=sa.text("0")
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
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column("log_content", sa.Text(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.ForeignKeyConstraint(
            ["pipeline_id"], ["pipelines.id"], ondelete="CASCADE"
        ),
        sa.ForeignKeyConstraint(["triggered_by_user"], ["users.id"]),
    )
    op.create_index(
        "idx_runs_pipeline",
        "pipeline_runs",
        ["pipeline_id", sa.text("created_at DESC")],
    )
    op.create_index(
        "idx_runs_number",
        "pipeline_runs",
        ["pipeline_id", "run_number"],
        unique=True,
    )

    # ─── dbt_models ─────────────────────────────────────────────────────────
    op.create_table(
        "dbt_models",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("uuid_generate_v4()"),
        ),
        sa.Column("model_name", sa.String(255), nullable=False, unique=True),
        sa.Column("layer", sa.String(20), nullable=False),  # staging | mart
        sa.Column("file_path", sa.String(500), nullable=False),
        sa.Column("sql_content", sa.Text(), nullable=False),
        sa.Column(
            "materialization",
            sa.String(20),
            nullable=False,
            server_default=sa.text("'view'"),
        ),
        sa.Column("description", sa.Text(), nullable=True),
        sa.Column(
            "depends_on",
            postgresql.ARRAY(sa.String(255)),
            nullable=True,
            server_default=sa.text("'{}'::varchar[]"),
        ),
        sa.Column(
            "version", sa.Integer(), nullable=False, server_default=sa.text("1")
        ),
        sa.Column(
            "last_build_status",
            sa.String(20),
            nullable=True,
            server_default=sa.text("'pending'"),
        ),
        sa.Column("last_build_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_by", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("updated_by", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.ForeignKeyConstraint(["created_by"], ["users.id"]),
        sa.ForeignKeyConstraint(["updated_by"], ["users.id"]),
    )
    op.create_index("idx_dbt_models_layer", "dbt_models", ["layer"])

    # ─── dbt_model_versions ─────────────────────────────────────────────────
    op.create_table(
        "dbt_model_versions",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("uuid_generate_v4()"),
        ),
        sa.Column("model_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column("sql_content", sa.Text(), nullable=False),
        sa.Column("changed_by", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("change_note", sa.String(500), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.ForeignKeyConstraint(
            ["model_id"], ["dbt_models.id"], ondelete="CASCADE"
        ),
        sa.ForeignKeyConstraint(["changed_by"], ["users.id"]),
    )
    op.create_index(
        "idx_dbt_ver_model",
        "dbt_model_versions",
        ["model_id", sa.text("version DESC")],
    )


def downgrade() -> None:
    op.drop_index("idx_dbt_ver_model", table_name="dbt_model_versions")
    op.drop_table("dbt_model_versions")
    op.drop_index("idx_dbt_models_layer", table_name="dbt_models")
    op.drop_table("dbt_models")
    op.drop_index("idx_runs_number", table_name="pipeline_runs")
    op.drop_index("idx_runs_pipeline", table_name="pipeline_runs")
    op.drop_table("pipeline_runs")
    op.drop_index("idx_pipe_status", table_name="pipelines")
    op.drop_table("pipelines")
