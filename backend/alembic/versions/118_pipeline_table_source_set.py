"""A pipeline table can read a set of source tables into one target.

`source_set` is the configuration (OpenSpec 011, shared with the SingleStore
fork): which schemas/tables make up the set, how the period resolves the
table name, which columns are added on the way in. `source_set_state` is what
the platform learned running it: each period's load count and whether two
consecutive loads came out equal.

Revision ID: 118_pipeline_table_source_set
Revises: 117_transform_replacement_scope
"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = "118_pipeline_table_source_set"
down_revision = "117_transform_replacement_scope"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("pipeline_tables", sa.Column("source_set", postgresql.JSONB(), nullable=True))
    op.add_column("pipeline_tables", sa.Column("source_set_state", postgresql.JSONB(), nullable=True))


def downgrade():
    op.drop_column("pipeline_tables", "source_set_state")
    op.drop_column("pipeline_tables", "source_set")
