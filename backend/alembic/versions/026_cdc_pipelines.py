"""CDC pipelines — pipeline_type + cdc_config (M1 POC, D-121/D-122).

Revision ID: 026_cdc_pipelines
Revises: 025_audit_append_only
Create Date: 2026-05-17

M1 POC scope:
- Add `pipeline_type` enum ('batch'|'cdc') to pipelines, default 'batch'.
- Add `cdc_config` JSONB nullable (only used when type='cdc').

`cdc_stream_metrics` + `cdc_schema_drifts` deferred M2/M3 (not needed for
POC latency measurement — POC reads directly from SeaTunnel REST API).
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB


revision: str = "026_cdc_pipelines"
down_revision: Union[str, None] = "025_audit_append_only"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "pipelines",
        sa.Column(
            "pipeline_type",
            sa.String(16),
            nullable=False,
            server_default="batch",
        ),
    )
    op.create_check_constraint(
        "ck_pipelines_pipeline_type",
        "pipelines",
        "pipeline_type IN ('batch','cdc')",
    )
    op.add_column(
        "pipelines",
        sa.Column("cdc_config", JSONB, nullable=True),
    )
    op.create_index(
        "idx_pipelines_type",
        "pipelines",
        ["pipeline_type"],
    )


def downgrade() -> None:
    op.drop_index("idx_pipelines_type", table_name="pipelines")
    op.drop_constraint("ck_pipelines_pipeline_type", "pipelines", type_="check")
    op.drop_column("pipelines", "cdc_config")
    op.drop_column("pipelines", "pipeline_type")
