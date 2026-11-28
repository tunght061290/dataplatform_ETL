"""Named Jobs — Phase M2 (3-tier scheduling proposal §M2).

Revision ID: 058_named_jobs
Revises: 057_pipeline_readiness_checks
Create Date: 2026-05-21

Background
----------
M2 / Tier 3 của 3-tier scheduling proposal
(`docs/proposals/scheduling_3tier_migration.md`).

Một "Named Job" = bundle nhiều `transform_models` cùng trigger qua 1 entry
duy nhất (manual / cron / API). dbt Cloud "jobs" tối giản cho v1.0.

Tables
------
1) `named_jobs`           — definition (name unique, schedule_type, cron).
2) `named_job_models`     — junction reference vào transform_models.
3) `named_job_runs`       — run history lite (mirror pipeline_runs).

Khi `transform_models` bị xoá → row `named_job_models` cascade. Job vẫn
tồn tại với 0 model (caller có thể attach lại).

Indexes
-------
- `idx_named_job_models_job_id`            — list models theo job.
- `idx_named_job_models_transform_id`      — reverse lookup "model này
  đang nằm trong job nào".
- `idx_named_jobs_enabled_cron`            — partial WHERE schedule_type
  ='cron' để sensor scan rẻ.
- `idx_named_job_runs_job_id_started`      — paginate run history.

Admin-only API; UI ẩn trong Settings page (không vào main nav).
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql


revision: str = "058_named_jobs"
down_revision: Union[str, None] = "057_pipeline_readiness_checks"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # ── named_jobs ──────────────────────────────────────────────────────
    op.create_table(
        "named_jobs",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column("name", sa.String(128), nullable=False, unique=True),
        sa.Column("description", sa.Text(), nullable=True),
        sa.Column(
            "schedule_type",
            sa.String(16),
            nullable=False,
            server_default="manual",
        ),
        sa.Column("cron_expression", sa.String(64), nullable=True),
        sa.Column(
            "enabled",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("true"),
        ),
        sa.Column(
            "created_by",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("users.id"),
            nullable=True,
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
    # Partial index: only cron-scheduled jobs need to be polled by sensor.
    op.create_index(
        "idx_named_jobs_enabled_cron",
        "named_jobs",
        ["enabled", "schedule_type"],
        postgresql_where=sa.text("schedule_type = 'cron'"),
    )

    # ── named_job_models (junction) ─────────────────────────────────────
    op.create_table(
        "named_job_models",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column(
            "named_job_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("named_jobs.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "transform_model_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("transform_models.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("order_hint", sa.Integer(), nullable=True),
        sa.UniqueConstraint(
            "named_job_id",
            "transform_model_id",
            name="uq_named_job_models_job_model",
        ),
    )
    op.create_index(
        "idx_named_job_models_job_id",
        "named_job_models",
        ["named_job_id"],
    )
    op.create_index(
        "idx_named_job_models_transform_id",
        "named_job_models",
        ["transform_model_id"],
    )

    # ── named_job_runs ──────────────────────────────────────────────────
    op.create_table(
        "named_job_runs",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column(
            "named_job_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("named_jobs.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "status",
            sa.String(16),
            nullable=False,
            server_default="pending",
        ),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column(
            "triggered_by",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("users.id"),
            nullable=True,
        ),
        sa.Column(
            "trigger_source",
            sa.String(16),
            nullable=False,
            server_default="manual",
        ),
        sa.Column(
            "model_run_ids",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'[]'::jsonb"),
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
    )
    op.create_index(
        "idx_named_job_runs_job_id_started",
        "named_job_runs",
        ["named_job_id", sa.text("started_at DESC")],
    )


def downgrade() -> None:
    op.drop_index("idx_named_job_runs_job_id_started", table_name="named_job_runs")
    op.drop_table("named_job_runs")
    op.drop_index("idx_named_job_models_transform_id", table_name="named_job_models")
    op.drop_index("idx_named_job_models_job_id", table_name="named_job_models")
    op.drop_table("named_job_models")
    op.drop_index("idx_named_jobs_enabled_cron", table_name="named_jobs")
    op.drop_table("named_jobs")
