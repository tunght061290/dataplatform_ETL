"""Per-table read split policy for Oracle full loads (port of SS migration 135).

NULL = automatic (the platform picks the read method for the source type:
Oracle cuts a physical segment that would hold up the run, or a plain table
read by one reader, into ROWID ranges); 'off' keeps the existing read.

Revision ID: 121_pipeline_table_read_split
Revises: 120_batch_period_ledger
"""
from alembic import op
import sqlalchemy as sa

revision = "121_pipeline_table_read_split"
down_revision = "120_batch_period_ledger"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("pipeline_tables", sa.Column("read_split_mode", sa.String(16), nullable=True))


def downgrade():
    op.drop_column("pipeline_tables", "read_split_mode")
