"""Record, per CDC table, whether the target actually holds the history.

Measured on the live DB60 run (2026-09-15): every CDC target table in
`raw_daily` held zero rows older than the run date — the 88,200-row
baseline was still in `coe_gold_zone`, the pre-cutover database. While in that
state the pipeline reported `phase=stream`, `conditions: []`, `last_error:
None`, and reconciliation reported `recon_mode=light_offset`, which by design
never compares source and target contents. A changes-only stream into an empty
target is a legitimate configuration; presenting it as a complete replica is
not, and nothing on any surface distinguished the two.

The state model follows Google Datastream's per-object backfill job states
(NOT_STARTED / PENDING / ACTIVE / COMPLETED / FAILED / UNSUPPORTED), which is
the same shape AWS DMS exposes per table as Before load / Full load / Table
completed / Table error. One state is added that neither needs, because
neither lets the target database move underneath a running stream:
`target_changed`.

Three companion columns make the state auditable rather than merely asserted:
the moment it was reached, the source position the target is complete from,
and the target identity it was loaded into.

Revision ID: 106_cdc_table_backfill_state
Revises: 105_batch_ss_port_lake
Create Date: 2026-09-18
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql


revision: str = "106_cdc_table_backfill_state"
down_revision: Union[str, None] = "105_batch_ss_port_lake"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "pipeline_tables",
        sa.Column(
            "backfill_state",
            sa.String(20),
            nullable=False,
            # Default keeps every non-CDC row explicitly out of scope: a batch
            # table reloads its target each run, so "history loaded from where"
            # is not a question it answers. CDC rows are set on creation.
            server_default="not_applicable",
        ),
    )
    op.add_column(
        "pipeline_tables",
        sa.Column("backfill_state_at", sa.TIMESTAMP(timezone=True), nullable=True),
    )
    # Source position the target is complete from: {"scn": ..., "captured_at":
    # ...} for Oracle, {"lsn"/"file"+"pos"} for the other engines. Free-form
    # because the engines do not share a position type.
    op.add_column(
        "pipeline_tables",
        sa.Column("backfill_source_position", postgresql.JSONB(), nullable=True),
    )
    # `lakehouse_target_fingerprint()` at load time — host:port/database. When
    # the resolved target no longer matches this, the recorded completeness
    # describes a database the pipeline no longer writes to.
    op.add_column(
        "pipeline_tables",
        sa.Column("backfill_target_fingerprint", sa.String(32), nullable=True),
    )

    # Existing CDC tables: infer the state from how the pipeline was created
    # rather than defaulting everything to `not_started`, which would raise a
    # false alarm on every pipeline that did run a full snapshot. A pipeline
    # whose `initial_load_strategy` is `no_snapshot` never loaded history;
    # anything else asked Debezium for an initial snapshot.
    op.execute(
        """
        UPDATE pipeline_tables pt
        SET backfill_state = CASE
                WHEN COALESCE(p.cdc_config ->> 'initial_load_strategy', '')
                     = 'no_snapshot' THEN 'not_started'
                WHEN COALESCE(p.cdc_config ->> 'snapshot_mode', 'initial')
                     IN ('never', 'schema_only') THEN 'not_started'
                ELSE 'completed'
            END,
            backfill_state_at = p.created_at,
            backfill_target_fingerprint =
                p.cdc_config ->> '_lakehouse_target_fingerprint'
        FROM pipelines p
        WHERE p.id = pt.pipeline_id
          AND p.pipeline_type = 'cdc'
        """
    )
    op.create_index(
        "idx_pipeline_tables_backfill_state",
        "pipeline_tables",
        ["pipeline_id", "backfill_state"],
    )


def downgrade() -> None:
    op.drop_index(
        "idx_pipeline_tables_backfill_state", table_name="pipeline_tables"
    )
    op.drop_column("pipeline_tables", "backfill_target_fingerprint")
    op.drop_column("pipeline_tables", "backfill_source_position")
    op.drop_column("pipeline_tables", "backfill_state_at")
    op.drop_column("pipeline_tables", "backfill_state")
