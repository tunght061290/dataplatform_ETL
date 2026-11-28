"""Pipeline readiness checks — Phase M1a (Source Readiness).

Revision ID: 057_pipeline_readiness_checks
Revises: 056_tier_classification
Create Date: 2026-05-21

Background
----------
M1a của 3-tier scheduling proposal (`docs/proposals/scheduling_3tier_migration.md`
§RC-1..RC-5). Cho ingest pipeline batch một cách khai báo (declarative) để
chờ một SQL flag/condition ở DWH nguồn trước khi pull. Banks cần điều này khi
hệ thống nguồn phải publish cờ "ready" sau khi nightly aggregation chạy xong.

Schema
------
`pipeline_readiness_checks`:
- `id`                       UUID PK
- `pipeline_id`              UUID FK pipelines(id) ON DELETE CASCADE
- `name`                     VARCHAR(128) — display name (e.g. "DWH cờ EOD")
- `connection_id`            UUID FK connections(id) — source DB to poll
- `check_sql`                TEXT — phải return ≥1 row to pass
- `poll_interval_seconds`    INTEGER default 60
- `timeout_seconds`          INTEGER default 7200 (2h)
- `enabled`                  BOOLEAN default true
- `created_at`/`updated_at`  TIMESTAMPTZ default now()

Index `idx_readiness_checks_pipeline_id` (pipeline_id) để FE list nhanh
theo từng pipeline (N≤10 thực tế, nhưng vẫn nên có).

`pipeline_runs.metadata` JSONB NULL — RC-5: lưu summary các poll attempt
cho run hiện tại (`{"readiness": {"attempts": [...], "ready": bool,
"failed_check_id": uuid|null, "elapsed_s": int}}`). Cột này được persist
sau khi readiness op chạy xong (success hoặc timeout) để giữ audit trail
mà không phải làm bảng `readiness_check_runs` riêng — operator chỉ cần
"ai chờ cái gì lâu nhất" chứ chưa cần phân tích historical.

Rollback
--------
DROP TABLE + DROP COLUMN. Pipeline runtime không phụ thuộc cứng vào
readiness (op chỉ pre-empt khi pipeline có check enabled).
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql


revision: str = "057_pipeline_readiness_checks"
down_revision: Union[str, None] = "056_tier_classification"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "pipeline_readiness_checks",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column(
            "pipeline_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("pipelines.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("name", sa.String(128), nullable=False),
        sa.Column(
            "connection_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("connections.id"),
            nullable=False,
        ),
        sa.Column("check_sql", sa.Text(), nullable=False),
        sa.Column(
            "poll_interval_seconds",
            sa.Integer(),
            nullable=False,
            server_default="60",
        ),
        sa.Column(
            "timeout_seconds",
            sa.Integer(),
            nullable=False,
            server_default="7200",
        ),
        sa.Column(
            "enabled",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("true"),
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
    )
    op.create_index(
        "idx_readiness_checks_pipeline_id",
        "pipeline_readiness_checks",
        ["pipeline_id"],
    )

    # RC-5: store poll attempt summary on the run row itself. JSONB so we
    # can extend shape later without migration churn (e.g. attempt-level
    # timing histograms if we ever decide to graph them).
    op.add_column(
        "pipeline_runs",
        sa.Column(
            "metadata",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=True,
        ),
    )


def downgrade() -> None:
    op.drop_column("pipeline_runs", "metadata")
    op.drop_index(
        "idx_readiness_checks_pipeline_id",
        table_name="pipeline_readiness_checks",
    )
    op.drop_table("pipeline_readiness_checks")
