"""Add engine field to transform_models (DuckDB v1.1).

Default 'starrocks' for all existing rows. DuckDB engine opt-in per model.

Revision ID: 051_transform_engine_field
Revises: 050_reconciliation_alert_matrix_seed
"""
from alembic import op
import sqlalchemy as sa

revision = "051_transform_engine_field"
down_revision = "050_reconciliation_alert_matrix_seed"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "transform_models",
        sa.Column(
            "engine",
            sa.String(20),
            nullable=False,
            server_default="starrocks",
        ),
    )


def downgrade() -> None:
    op.drop_column("transform_models", "engine")
