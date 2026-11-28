"""Add transform_models.on_schema_change (2026-05-27)

Revision ID: 074_transform_on_schema_change
Revises: 073_dq_cleansing
Create Date: 2026-05-27

Background
----------
Schema-evolution policy for `materialization='incremental'`. Pattern aligned
with dbt's `on_schema_change` config so SRE/data engineers carrying dbt
muscle memory don't need to relearn the lexicon.

Modes (4):
- ignore               (default — current behaviour, no schema reconcile)
- fail                 (raise if compiled query columns ≠ target columns)
- append_new_columns   (ALTER TABLE ADD COLUMN for new ones; drop none)
- sync_all_columns     (additive ADD + drop missing; type-change reported)

Table-mode rebuilds use CTAS+SWAP unconditionally — schema drift always
absorbed there, so this column has no effect when materialization='table'
or 'view'.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op


revision: str = "074_transform_on_schema_change"
down_revision: Union[str, None] = "073_dq_cleansing"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "transform_models",
        sa.Column(
            "on_schema_change",
            sa.String(length=32),
            nullable=False,
            server_default="ignore",
        ),
    )
    op.create_check_constraint(
        "transform_models_on_schema_change_check",
        "transform_models",
        "on_schema_change IN ('ignore', 'fail', 'append_new_columns', "
        "'sync_all_columns')",
    )


def downgrade() -> None:
    op.drop_constraint(
        "transform_models_on_schema_change_check",
        "transform_models",
        type_="check",
    )
    op.drop_column("transform_models", "on_schema_change")
