"""Explicit replacement scope for native Transform publication.

Revision ID: 117_transform_replacement_scope
Revises: 116_source_cache_object_type
"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = "117_transform_replacement_scope"
down_revision = "116_source_cache_object_type"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("transform_models", sa.Column("replacement_scope", postgresql.JSONB(), nullable=True))


def downgrade():
    op.drop_column("transform_models", "replacement_scope")
