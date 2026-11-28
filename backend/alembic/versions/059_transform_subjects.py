"""Transform Subjects (Chuyên đề) — classify models by business subject.

Revision ID: 059_transform_subjects
Revises: 058_named_jobs
Create Date: 2026-05-21

Background
----------
Business subject taxonomy for Transform models. Solves 3 user problems:
  1) Filter Transform list at 100+ models scale.
  2) Filter Named Jobs picker (admin selecting models for a scheduled job).
  3) Shared models (e.g. `dim_customer` used by multiple subjects).

PG is source of truth. Optional push to OpenMetadata `domains` field for
catalog enrichment (best-effort, defaults to enabled). Reconcile via daily
Dagster job to fix drift.

Tables
------
1) `transform_subjects`        — vocab (code unique, name_vi/en, color, etc.)
2) `transform_model_subjects`  — junction (M2M) with assignment audit.

Indexes
-------
- `idx_subjects_active_sort`           — Settings list ordering.
- `idx_tms_subject`                    — count + reverse filter (subject → models).
- PK on `transform_model_subjects(model_id, subject_id)`               — forward lookup (model → subjects).

is_system=true rows are seeded (10 banking + generic categories) and
cannot be hard-deleted. Soft-delete via is_active=false is allowed for
all rows; hard-delete only when 0 models reference + !is_system.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql


revision: str = "059_transform_subjects"
down_revision: Union[str, None] = "058_named_jobs"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # ── transform_subjects (vocab) ──────────────────────────────────────
    op.create_table(
        "transform_subjects",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column("code", sa.String(64), nullable=False, unique=True),
        sa.Column("name_vi", sa.String(128), nullable=False),
        sa.Column("name_en", sa.String(128), nullable=True),
        sa.Column("description", sa.Text(), nullable=True),
        sa.Column("color", sa.String(16), nullable=False),
        sa.Column("icon", sa.String(32), nullable=True),
        sa.Column(
            "sort_order",
            sa.Integer(),
            nullable=False,
            server_default=sa.text("0"),
        ),
        sa.Column(
            "is_active",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("true"),
        ),
        sa.Column(
            "is_system",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
        ),
        sa.Column(
            "om_domain_fqn",
            sa.String(255),
            nullable=True,
        ),  # cache of pushed OM Domain FQN; NULL = not yet synced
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
    op.create_index(
        "idx_subjects_active_sort",
        "transform_subjects",
        ["is_active", "sort_order"],
    )

    # ── transform_model_subjects (junction M2M) ─────────────────────────
    op.create_table(
        "transform_model_subjects",
        sa.Column(
            "model_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("transform_models.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "subject_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("transform_subjects.id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column(
            "assigned_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "assigned_by",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("users.id"),
            nullable=True,
        ),
        sa.PrimaryKeyConstraint("model_id", "subject_id"),
    )
    op.create_index(
        "idx_tms_subject",
        "transform_model_subjects",
        ["subject_id", "model_id"],
    )


def downgrade() -> None:
    op.drop_index("idx_tms_subject", table_name="transform_model_subjects")
    op.drop_table("transform_model_subjects")
    op.drop_index("idx_subjects_active_sort", table_name="transform_subjects")
    op.drop_table("transform_subjects")
