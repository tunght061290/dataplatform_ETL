"""Transform scheduling + run history — pre-v1.0.0-mvp parity with Pipeline.

Revision ID: 034_transform_scheduling
Revises: 033_dq_scheduling
Create Date: 2026-05-17

Background
----------
Transform was the last user-facing job type without first-class scheduler +
monitor. Pipeline (ingestion) has had `schedule_type`+`cron_expression` and
a `pipeline_runs` history table since Phase 3.4 — Transform only stored
`last_build_status`/`last_build_at` on the model row (single state, no
history). For v1.0.0-mvp we cannot demo an asymmetric UX, so this migration:

1. Adds `schedule_type` + `cron_expression` to `transform_models` (mirrors
   `pipelines` columns exactly so FE/sensor patterns can be shared).
2. Adds `next_run_at` so the scheduler sensor can do a cheap indexed query
   instead of re-computing croniter on every poll.
3. Creates `transform_runs` table mirroring `pipeline_runs` minus the
   ingestion-only fields (bytes_*, rows_read/errored, table fan-out
   counters). Transform writes one output table per run → only
   `rows_written` is meaningful.

Frontend exposes 5 presets (Off / Hourly / Daily 4am / Weekly Mon 6am /
Custom cron) but the storage schema is just (schedule_type, cron_expression)
— the preset is a UI-only concept that maps to those two fields. This keeps
the sensor logic dead simple: if schedule_type='cron' and next_run_at<=now,
fire a run.

Retention: 90-day cleanup added in orchestration/schedules/retention.py.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql


revision: str = "034_transform_scheduling"
down_revision: Union[str, None] = "033_dq_scheduling"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # ── transform_models: schedule fields ──────────────────────────────────
    op.add_column(
        "transform_models",
        sa.Column(
            "schedule_type",
            sa.String(length=20),
            nullable=False,
            server_default="manual",
        ),
    )
    op.add_column(
        "transform_models",
        sa.Column("cron_expression", sa.String(length=100), nullable=True),
    )
    # next_run_at — sensor reads this to know when to fire. NULL = not
    # scheduled or already-fired-not-yet-recomputed.
    op.add_column(
        "transform_models",
        sa.Column(
            "next_run_at",
            sa.DateTime(timezone=True),
            nullable=True,
        ),
    )
    op.create_check_constraint(
        "ck_transform_models_schedule_type",
        "transform_models",
        "schedule_type IN ('manual', 'cron')",
    )
    # Partial index — only scheduled rows matter for the sensor scan.
    op.create_index(
        "ix_transform_models_next_run_at",
        "transform_models",
        ["next_run_at"],
        postgresql_where=sa.text(
            "schedule_type = 'cron' AND status = 'active'"
        ),
    )

    # ── transform_runs: history table ──────────────────────────────────────
    op.create_table(
        "transform_runs",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column(
            "model_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("transform_models.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("run_number", sa.Integer(), nullable=False),
        sa.Column("dagster_run_id", sa.String(length=100), nullable=True),
        sa.Column(
            "status",
            sa.String(length=20),
            nullable=False,
            server_default="pending",
        ),
        sa.Column(
            "triggered_by",
            sa.String(length=20),
            nullable=False,
            server_default="schedule",
        ),
        sa.Column(
            "triggered_by_user",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("users.id"),
            nullable=True,
        ),
        sa.Column(
            "started_at", sa.DateTime(timezone=True), nullable=True
        ),
        sa.Column(
            "finished_at", sa.DateTime(timezone=True), nullable=True
        ),
        sa.Column("duration_seconds", sa.Integer(), nullable=True),
        sa.Column(
            "rows_written",
            sa.BigInteger(),
            nullable=False,
            server_default="0",
        ),
        sa.Column("compiled_sql", sa.Text(), nullable=True),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column("log_content", sa.Text(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.CheckConstraint(
            "status IN ('pending', 'running', 'success', 'failed', 'canceled')",
            name="ck_transform_runs_status",
        ),
        sa.CheckConstraint(
            "triggered_by IN ('schedule', 'manual')",
            name="ck_transform_runs_triggered_by",
        ),
    )
    # Per-model history list (newest first).
    op.create_index(
        "ix_transform_runs_model_created",
        "transform_runs",
        ["model_id", sa.text("created_at DESC")],
    )
    # Cross-model firehose + retention cleanup scan.
    op.create_index(
        "ix_transform_runs_created_at",
        "transform_runs",
        [sa.text("created_at DESC")],
    )
    # Dedup safeguard — sensor uses (model_id, scheduled_at) as run_key
    # but the underlying uniqueness is dagster_run_id when populated.
    op.create_index(
        "ix_transform_runs_dagster_run_id",
        "transform_runs",
        ["dagster_run_id"],
        unique=True,
        postgresql_where=sa.text("dagster_run_id IS NOT NULL"),
    )


def downgrade() -> None:
    op.drop_index("ix_transform_runs_dagster_run_id", table_name="transform_runs")
    op.drop_index("ix_transform_runs_created_at", table_name="transform_runs")
    op.drop_index("ix_transform_runs_model_created", table_name="transform_runs")
    op.drop_table("transform_runs")
    op.drop_index(
        "ix_transform_models_next_run_at", table_name="transform_models"
    )
    op.drop_constraint(
        "ck_transform_models_schedule_type",
        "transform_models",
        type_="check",
    )
    op.drop_column("transform_models", "next_run_at")
    op.drop_column("transform_models", "cron_expression")
    op.drop_column("transform_models", "schedule_type")
