"""add table_metrics to cdc_stream_metrics

Revision ID: eb3a379ef7b0
Revises: 090_stc_columns_gin
Create Date: 2026-06-12 10:28:52.463701

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = 'eb3a379ef7b0'
down_revision: Union[str, None] = '090_stc_columns_gin'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column('cdc_stream_metrics', sa.Column('table_metrics', postgresql.JSONB(astext_type=sa.Text()), nullable=True))


def downgrade() -> None:
    op.drop_column('cdc_stream_metrics', 'table_metrics')
