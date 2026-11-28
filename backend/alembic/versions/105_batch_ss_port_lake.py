"""Port batch operability metadata to the Iceberg/StarRocks Lake runtime.

Revision ID: 105_batch_ss_port_lake
Revises: 104_batch_verification_result
"""

import uuid

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB, UUID


revision = "105_batch_ss_port_lake"
down_revision = "104_batch_verification_result"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "connections",
        sa.Column("sink_table_prefix", sa.String(length=30), nullable=True),
    )
    op.execute("UPDATE connections SET sink_table_prefix = slug")
    op.alter_column("connections", "sink_table_prefix", nullable=False)

    op.add_column(
        "pipelines",
        sa.Column("last_event_run_id", UUID(as_uuid=True), nullable=True),
    )
    op.add_column("pipelines", sa.Column("snapshot_config", JSONB(), nullable=True))
    op.create_index(
        "ix_pipelines_event_chain",
        "pipelines",
        ["depends_on_pipeline_id"],
        postgresql_where=sa.text("schedule_type = 'event'"),
    )
    # New pipelines use the safer source-aware planner default. Existing
    # pipeline rows retain their explicit value.
    op.alter_column("pipelines", "parallelism", server_default="8")
    op.alter_column("pipelines", "retry_count", server_default="0")

    op.add_column("pipeline_tables", sa.Column("partition_column", sa.String(255)))
    op.add_column("pipeline_tables", sa.Column("reader_parallelism", sa.Integer()))
    op.add_column("pipeline_tables", sa.Column("partition_splits", sa.Integer()))
    op.add_column(
        "pipeline_tables", sa.Column("partition_lower_bound", sa.String(100))
    )
    op.add_column(
        "pipeline_tables", sa.Column("partition_upper_bound", sa.String(100))
    )
    op.add_column("pipeline_tables", sa.Column("partition_values", sa.Text()))
    op.add_column("pipeline_tables", sa.Column("partition_value_costs", JSONB()))
    op.add_column(
        "pipeline_tables", sa.Column("watermark_value_kind", sa.String(32))
    )
    op.add_column(
        "pipeline_tables", sa.Column("last_success_at", sa.DateTime(timezone=True))
    )
    op.add_column(
        "pipeline_tables", sa.Column("last_success_run_id", UUID(as_uuid=True))
    )
    op.create_check_constraint(
        "ck_pipeline_tables_reader_parallelism",
        "pipeline_tables",
        "reader_parallelism IS NULL OR (reader_parallelism >= 1 AND reader_parallelism <= 32)",
    )
    op.create_check_constraint(
        "ck_pipeline_tables_partition_splits",
        "pipeline_tables",
        "partition_splits IS NULL OR (partition_splits >= 1 AND partition_splits <= 10000)",
    )
    op.create_index(
        "idx_pipeline_tables_last_success", "pipeline_tables", ["last_success_at"]
    )
    op.execute(
        """
        UPDATE pipeline_tables pt
        SET last_success_at = latest.finished_at,
            last_success_run_id = latest.run_id
        FROM (
            SELECT DISTINCT ON (pipeline_table_id)
                   pipeline_table_id, finished_at, run_id
            FROM pipeline_table_runs
            WHERE status = 'success'
              AND finished_at IS NOT NULL
              AND pipeline_table_id IS NOT NULL
            ORDER BY pipeline_table_id, finished_at DESC
        ) latest
        WHERE latest.pipeline_table_id = pt.id
        """
    )

    op.add_column("source_table_cache", sa.Column("source_object_id", sa.BigInteger()))
    op.add_column(
        "source_table_cache", sa.Column("source_object_status", sa.String(16))
    )
    op.add_column(
        "source_table_cache",
        sa.Column(
            "oracle_partition_metadata_loaded",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
        ),
    )
    op.add_column(
        "source_table_cache", sa.Column("partition_strategy", sa.String(16))
    )
    op.add_column("source_table_cache", sa.Column("partition_count", sa.Integer()))

    op.create_table(
        "pipeline_revisions",
        sa.Column("id", UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "pipeline_id",
            UUID(as_uuid=True),
            sa.ForeignKey("pipelines.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column("config", JSONB(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.UniqueConstraint(
            "pipeline_id", "version", name="uq_pipeline_revision_version"
        ),
    )
    op.create_index(
        "ix_pipeline_revisions_pipeline_id", "pipeline_revisions", ["pipeline_id"]
    )
    op.create_table(
        "batch_backfills",
        sa.Column("id", UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "pipeline_id",
            UUID(as_uuid=True),
            sa.ForeignKey("pipelines.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "created_by",
            UUID(as_uuid=True),
            sa.ForeignKey("users.id", ondelete="SET NULL"),
        ),
        sa.Column("name", sa.String(200), nullable=False),
        sa.Column("status", sa.String(20), nullable=False),
        sa.Column("pipeline_version", sa.Integer(), nullable=False),
        sa.Column("plan", JSONB(), nullable=False),
        sa.Column("cursor", sa.Integer(), nullable=False),
        sa.Column(
            "active_run_id",
            UUID(as_uuid=True),
            sa.ForeignKey("pipeline_runs.id", ondelete="SET NULL"),
        ),
        sa.Column("run_ids", JSONB(), nullable=False),
        sa.Column("error", sa.String(2000)),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
    )
    op.create_index(
        "ix_batch_backfills_pipeline_id", "batch_backfills", ["pipeline_id"]
    )
    op.create_index("ix_batch_backfills_status", "batch_backfills", ["status"])
    op.create_table(
        "pipeline_operation_policies",
        sa.Column(
            "pipeline_id",
            UUID(as_uuid=True),
            sa.ForeignKey("pipelines.id", ondelete="CASCADE"),
            primary_key=True,
        ),
        sa.Column("freshness_minutes", sa.Integer()),
        sa.Column("alerted_for", sa.String(100)),
    )

    # Kept for shared orchestration SQL. Iceberg runs bypass its mutation path,
    # but list/detail queries still join it and therefore require the table.
    op.create_table(
        "batch_table_refresh_states",
        sa.Column("target_table", sa.String(255), primary_key=True),
        sa.Column(
            "state", sa.String(20), nullable=False, server_default="ready"
        ),
        sa.Column(
            "active_run_id",
            UUID(as_uuid=True),
            sa.ForeignKey("pipeline_runs.id", ondelete="SET NULL"),
        ),
        sa.Column(
            "last_ready_run_id",
            UUID(as_uuid=True),
            sa.ForeignKey("pipeline_runs.id", ondelete="SET NULL"),
        ),
        sa.Column(
            "state_changed_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.Column("maintenance_started_at", sa.DateTime(timezone=True)),
        sa.Column("truncate_started_at", sa.DateTime(timezone=True)),
        sa.Column("truncated_at", sa.DateTime(timezone=True)),
        sa.Column("error_message", sa.Text()),
        sa.CheckConstraint(
            "state IN ('ready','maintenance','loading','verifying','failed')",
            name="ck_batch_table_refresh_state",
        ),
    )
    op.create_index(
        "ix_batch_table_refresh_states_active_run",
        "batch_table_refresh_states",
        ["active_run_id"],
    )

    for role, scope in (("admin", "all"), ("de", "own")):
        op.execute(
            sa.text(
                """
                INSERT INTO subscription_matrix (id, role_name, event_type, scope, enabled)
                SELECT :id, :role_name, 'PIPELINE_FRESHNESS_LATE', :scope, true
                WHERE NOT EXISTS (
                    SELECT 1 FROM subscription_matrix
                    WHERE role_name=:role_name
                      AND event_type='PIPELINE_FRESHNESS_LATE'
                      AND scope=:scope
                )
                """
            ).bindparams(id=uuid.uuid4(), role_name=role, scope=scope)
        )


def downgrade() -> None:
    op.execute(
        "DELETE FROM subscription_matrix WHERE event_type='PIPELINE_FRESHNESS_LATE'"
    )
    op.drop_index(
        "ix_batch_table_refresh_states_active_run",
        table_name="batch_table_refresh_states",
    )
    op.drop_table("batch_table_refresh_states")
    op.drop_table("pipeline_operation_policies")
    op.drop_index("ix_batch_backfills_status", table_name="batch_backfills")
    op.drop_index("ix_batch_backfills_pipeline_id", table_name="batch_backfills")
    op.drop_table("batch_backfills")
    op.drop_index("ix_pipeline_revisions_pipeline_id", table_name="pipeline_revisions")
    op.drop_table("pipeline_revisions")

    op.drop_column("source_table_cache", "partition_count")
    op.drop_column("source_table_cache", "partition_strategy")
    op.drop_column("source_table_cache", "oracle_partition_metadata_loaded")
    op.drop_column("source_table_cache", "source_object_status")
    op.drop_column("source_table_cache", "source_object_id")

    op.drop_index("idx_pipeline_tables_last_success", table_name="pipeline_tables")
    op.drop_constraint(
        "ck_pipeline_tables_partition_splits", "pipeline_tables", type_="check"
    )
    op.drop_constraint(
        "ck_pipeline_tables_reader_parallelism", "pipeline_tables", type_="check"
    )
    for column in (
        "last_success_run_id",
        "last_success_at",
        "watermark_value_kind",
        "partition_value_costs",
        "partition_values",
        "partition_upper_bound",
        "partition_lower_bound",
        "partition_splits",
        "reader_parallelism",
        "partition_column",
    ):
        op.drop_column("pipeline_tables", column)

    op.alter_column("pipelines", "retry_count", server_default="3")
    op.alter_column("pipelines", "parallelism", server_default="4")
    op.drop_index("ix_pipelines_event_chain", table_name="pipelines")
    op.drop_column("pipelines", "snapshot_config")
    op.drop_column("pipelines", "last_event_run_id")
    op.drop_column("connections", "sink_table_prefix")
