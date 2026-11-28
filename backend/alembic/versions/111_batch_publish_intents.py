"""Record a publish before it starts, so a crash mid-way is healed.

On this deployment the serving tables are Iceberg, and a publish is not two
renames but one reference move: the run writes into a staging branch, the
branch is verified, and `main` is moved onto the branch head in a single
compare-and-swap commit. The intent row is what makes that recoverable — it
records the branch, the snapshot `main` stood on when the branch was forked
(`detail.base_snapshot_id`) and the rollback tag, so a promoter that dies at
any point leaves enough to either finish the move or drop the branch while
`main` still serves the last verified data. Column mapping for Iceberg:

  database_name     → Iceberg namespace
  base_table        → serving table
  candidate_table   → staging branch name
  backup_table      → rollback tag on the snapshot main held before publish
  candidate_version → sink version (1 on Iceberg)

The SingleStore reasoning this table was designed for follows.


Publishing a full load on SingleStore is two renames — serving table to a
backup name, candidate to the serving name — because SingleStore has no atomic
multi-table swap. A process killed between them (SIGKILL, lost node, a deploy
that stops the run) runs no exception handler, and the serving name simply does
not exist until someone runs the pipeline again.

An intent row is written before the first rename and advanced after each one,
and the promoting process holds a Postgres advisory lock for the table while it
works. A healer on the worker looks for intents that are not resolved and whose
lock nobody holds — i.e. whose promoter died — and finishes or undoes exactly
the step that is missing, decided from the objects that exist, not from a
guess. One unresolved intent per serving table at a time.

Revision ID: 111_batch_publish_intents
Revises: 110_custom_roles
Create Date: 2026-09-23
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql


revision: str = "111_batch_publish_intents"
down_revision: Union[str, None] = "110_custom_roles"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "batch_publish_intents",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column(
            "pipeline_table_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("pipeline_tables.id", ondelete="CASCADE"),
            nullable=True,
        ),
        sa.Column("run_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("table_run_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("database_name", sa.String(128), nullable=False),
        sa.Column("base_table", sa.String(128), nullable=False),
        sa.Column("candidate_table", sa.String(128), nullable=False),
        sa.Column("backup_table", sa.String(128), nullable=False),
        sa.Column("candidate_version", sa.Integer(), nullable=False),
        # pending → base_moved → published → resolved; or abandoned / failed.
        sa.Column("phase", sa.String(16), nullable=False, server_default="pending"),
        sa.Column("validated_rows", sa.BigInteger(), nullable=True),
        sa.Column("detail", postgresql.JSONB(), nullable=False, server_default="{}"),
        sa.Column(
            "created_at", sa.TIMESTAMP(timezone=True), nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "updated_at", sa.TIMESTAMP(timezone=True), nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column("resolved_at", sa.TIMESTAMP(timezone=True), nullable=True),
    )
    op.execute(
        """
        CREATE UNIQUE INDEX uq_batch_publish_intent_open
        ON batch_publish_intents (database_name, base_table)
        WHERE phase IN ('pending', 'base_moved', 'published')
        """
    )


def downgrade() -> None:
    op.execute("DROP INDEX IF EXISTS uq_batch_publish_intent_open")
    op.drop_table("batch_publish_intents")
