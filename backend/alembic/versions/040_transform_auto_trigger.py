"""Transform auto-trigger on upstream pipeline — A3 v1.1.

Revision ID: 040_transform_auto_trigger
Revises: 039_connection_test_latency
Create Date: 2026-05-18

Background
----------
v1.0.0-mvp shipped Transform với 2 trigger paths: manual `/build` và cron
`schedule_type='cron'`. Bank ops phàn nàn: sau khi pipeline SeaTunnel bronze
chạy xong, họ phải đợi cron hoặc bấm tay từng silver/gold model. Khi có
20+ models downstream của 1 bronze table, cron không deterministic
(silver_a chạy 04:00 nhưng silver_a phụ thuộc bronze ingest 03:55 — race),
manual không scale.

A3 thêm 1 đường thứ 3: post-pipeline event-driven trigger. Sau khi
`pipeline_runs.status='success'`, sensor `transform_post_pipeline_sensor`
tìm các transform_models có:
  - `auto_trigger_on_upstream=true`
  - SQL reference đến `iceberg_catalog.{db}.{schema}.{table}` của pipeline sink
... rồi enqueue 1 run với `triggered_by='pipeline'` + `trigger_pipeline_run_id`
trỏ về pipeline_run đã trigger nó (audit trail).

Schema changes
--------------
1. `transform_models.auto_trigger_on_upstream BOOL DEFAULT false NOT NULL`
   — opt-in toggle per model (FE: ScheduleDialog checkbox).
2. `transform_runs.trigger_pipeline_run_id UUID NULL FK pipeline_runs(id)`
   — populated chỉ khi `triggered_by='pipeline'`. ON DELETE SET NULL để xoá
   pipeline_run history không drop transform_run audit trail.
3. Extend CHECK `ck_transform_runs_triggered_by` để cho phép 'pipeline'.

Indexes
-------
- Partial index `ix_transform_models_auto_trigger` cho sensor scan
  (chỉ models có toggle bật + active mới matter).
- Plain FK index `ix_transform_runs_trigger_pipeline_run_id` cho join từ
  pipeline_run → downstream transform_runs trong impact analysis view.

Rollback
--------
Drop columns + indexes + restore narrow CHECK. Existing runs với
`triggered_by='pipeline'` sẽ vi phạm CHECK sau rollback — ops phải
DELETE chúng trước khi downgrade (rare edge case, document trong runbook).
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql


revision: str = "040_transform_auto_trigger"
down_revision: Union[str, None] = "039_connection_test_latency"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # ── transform_models: auto-trigger toggle ─────────────────────────────
    op.add_column(
        "transform_models",
        sa.Column(
            "auto_trigger_on_upstream",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
        ),
    )
    # Partial index — sensor only cares about active models with toggle on.
    op.create_index(
        "ix_transform_models_auto_trigger",
        "transform_models",
        ["auto_trigger_on_upstream"],
        postgresql_where=sa.text(
            "auto_trigger_on_upstream = true AND status = 'active'"
        ),
    )

    # ── transform_runs: pipeline trigger FK ───────────────────────────────
    op.add_column(
        "transform_runs",
        sa.Column(
            "trigger_pipeline_run_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("pipeline_runs.id", ondelete="SET NULL"),
            nullable=True,
        ),
    )
    op.create_index(
        "ix_transform_runs_trigger_pipeline_run_id",
        "transform_runs",
        ["trigger_pipeline_run_id"],
        postgresql_where=sa.text("trigger_pipeline_run_id IS NOT NULL"),
    )

    # ── Extend triggered_by CHECK to allow 'pipeline' ─────────────────────
    op.drop_constraint(
        "ck_transform_runs_triggered_by",
        "transform_runs",
        type_="check",
    )
    op.create_check_constraint(
        "ck_transform_runs_triggered_by",
        "transform_runs",
        "triggered_by IN ('schedule', 'manual', 'pipeline')",
    )


def downgrade() -> None:
    op.drop_constraint(
        "ck_transform_runs_triggered_by",
        "transform_runs",
        type_="check",
    )
    op.create_check_constraint(
        "ck_transform_runs_triggered_by",
        "transform_runs",
        "triggered_by IN ('schedule', 'manual')",
    )
    op.drop_index(
        "ix_transform_runs_trigger_pipeline_run_id",
        table_name="transform_runs",
    )
    op.drop_column("transform_runs", "trigger_pipeline_run_id")
    op.drop_index(
        "ix_transform_models_auto_trigger",
        table_name="transform_models",
    )
    op.drop_column("transform_models", "auto_trigger_on_upstream")
