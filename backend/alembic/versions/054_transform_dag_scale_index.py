"""Index transform_models(updated_at DESC) for DAG overview at scale.

Revision ID: 054_transform_dag_scale_index
Revises: 053_seed_llm_base_url
Create Date: 2026-05-20

Background
----------
Telecom-scale deployments (>1k transform_models) need a fast "recently
updated" landing query for the DAG page overview. Without this index a
`ORDER BY updated_at DESC LIMIT 50` does a full table sort and the page
TTFB blows past 2s at ~5k rows.

The index is a plain btree on `updated_at DESC` — Postgres can use it
for both the ORDER BY and any future "updated since" cutoff filters.

Also adds idx on `(layer, status)` for the cluster-aggregate counts
shown on the overview landing (one query per layer × status combo).
"""
from typing import Sequence, Union

from alembic import op


revision: str = "054_transform_dag_scale_index"
down_revision: Union[str, None] = "053_seed_llm_base_url"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_index(
        "idx_transform_models_updated_at_desc",
        "transform_models",
        [op.f("updated_at")],
        postgresql_using="btree",
        postgresql_ops={"updated_at": "DESC"},
    )
    op.create_index(
        "idx_transform_models_layer_status",
        "transform_models",
        ["layer", "status"],
    )


def downgrade() -> None:
    op.drop_index("idx_transform_models_layer_status", table_name="transform_models")
    op.drop_index(
        "idx_transform_models_updated_at_desc", table_name="transform_models"
    )
