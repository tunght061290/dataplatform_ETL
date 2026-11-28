"""A durable, resumable operation for changing a CDC pipeline's table set.

Adding a table to a running capture has no route today: `POST /pipelines/cdc`
on a connection that already has a capture returns 400, no add-table endpoint
exists, and `capture_context` never sets `table_set_edit_available`. The only
way to get a table into a pipeline has been to delete the pipeline and create
it again with the full list — verified by doing exactly that on 2026-09-17.

The reason it cannot be one HTTP request is that the sequence crosses four
systems and is destructive in the middle of it. With
`schema.history.internal.store.only.captured.tables.ddl=true`, which this
deployment sets, Debezium's own documented procedure for adding a table is:
stop the connector, delete the schema history topic, set `snapshot.mode` to
`recovery`, add the table to the capture list, and restart. Between the delete
and a verified restart the capture has no schema history at all. A request that
times out there must be resumable, and a double-clicked button must not run it
twice.

Hence a persisted operation with a stage, per-table state, an idempotency key,
and the connector config revision it was planned against.

Revision ID: 107_cdc_table_operations
Revises: 106_cdc_table_backfill_state
Create Date: 2026-09-18
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql


revision: str = "107_cdc_table_operations"
down_revision: Union[str, None] = "106_cdc_table_backfill_state"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "cdc_table_operations",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column(
            "pipeline_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("pipelines.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("kind", sa.String(20), nullable=False, server_default="add_tables"),
        # planned / validating / preparing / capture_update / target_provision
        # / sink_deploy / verifying / completed / failed
        sa.Column("stage", sa.String(32), nullable=False, server_default="planned"),
        sa.Column("status", sa.String(16), nullable=False, server_default="running"),
        # Retrying a timed-out request must return the same operation rather
        # than starting a second one against the same capture.
        sa.Column("idempotency_key", sa.String(64), nullable=False),
        # Proves the plan still describes reality when apply runs: the capture
        # config and table set are hashed at plan time and re-checked.
        sa.Column("plan_id", sa.String(32), nullable=False),
        sa.Column("plan", postgresql.JSONB(), nullable=False),
        # Per-table progress, so a failure names which table is short rather
        # than marking the whole pipeline successful.
        sa.Column("table_states", postgresql.JSONB(), nullable=False, server_default="{}"),
        # What was captured before the destructive step, for recovery: Kafka
        # boundaries per group and the connector config as it was.
        sa.Column("recovery", postgresql.JSONB(), nullable=True),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("actor_id", postgresql.UUID(as_uuid=True), nullable=True),
        # A crashed worker must not hold the operation forever.
        sa.Column("lease_expires_at", sa.TIMESTAMP(timezone=True), nullable=True),
        sa.Column(
            "created_at",
            sa.TIMESTAMP(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "updated_at",
            sa.TIMESTAMP(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column("finished_at", sa.TIMESTAMP(timezone=True), nullable=True),
    )
    op.create_index(
        "idx_cdc_table_ops_pipeline",
        "cdc_table_operations",
        ["pipeline_id", "created_at"],
    )
    op.create_unique_constraint(
        "uq_cdc_table_ops_idempotency",
        "cdc_table_operations",
        ["pipeline_id", "idempotency_key"],
    )
    # At most one operation may be in flight per pipeline. Two concurrent
    # add-table operations would both rewrite `table.include.list` from their
    # own stale copy, and the second would drop the first one's tables.
    op.execute(
        """
        CREATE UNIQUE INDEX uq_cdc_table_ops_one_active
        ON cdc_table_operations (pipeline_id)
        WHERE status = 'running'
        """
    )


def downgrade() -> None:
    op.execute("DROP INDEX IF EXISTS uq_cdc_table_ops_one_active")
    op.drop_constraint(
        "uq_cdc_table_ops_idempotency", "cdc_table_operations", type_="unique"
    )
    op.drop_index("idx_cdc_table_ops_pipeline", table_name="cdc_table_operations")
    op.drop_table("cdc_table_operations")
