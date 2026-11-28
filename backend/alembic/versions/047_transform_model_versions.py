"""Transform Model Version History — snapshot SQL on every save.

Revision ID: 047_transform_model_versions
Revises: 046_encrypt_settings_secrets
Create Date: 2026-05-19

Background — Transform Observability Roadmap F2
-----------------------------------------------
Auditor question pattern: "tại sao số liệu T4 khác T5?" — answered by
diffing the model SQL between two points in time. v1.0 stored only the
*current* `transform_models.sql_content`; this table snapshots every
version so the diff is always available.

Backfill rule (roadmap line 32, hard requirement)
-------------------------------------------------
Every existing model must have a `version_no=1` row before this migration
returns, otherwise:
- the planned F2 "Version History" tab in TransformDetail renders empty
- F5 approval workflow has no target to bind to (`(model_id, version_no)`)

Backfill uses the model's current SQL + updated_at, attributing creator
as `updated_by` (falls back to `created_by` if updated_by is NULL — older
models written before the updated_by field was tracked).

Subsequent versions are written by the service layer on every successful
`update_model` / `update_sql_model` call (no app code in this migration).
"""
from __future__ import annotations

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql


revision: str = "047_transform_model_versions"
down_revision: Union[str, None] = "046_encrypt_settings_secrets"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "transform_model_versions",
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
        sa.Column("version_no", sa.Integer, nullable=False),
        sa.Column("sql_content", sa.Text, nullable=False),
        # Snapshot of target at version time — target_schema / database may
        # legitimately change over time (e.g. silver → gold promotion).
        sa.Column("target_database", sa.String(64), nullable=False),
        sa.Column("target_schema", sa.String(64), nullable=False),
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
            server_default=sa.func.now(),
        ),
        # NULL = draft (not yet deployed). Service layer sets this when F5
        # approval lands or when scheduler picks up the version for build.
        sa.Column(
            "deployed_at", sa.DateTime(timezone=True), nullable=True
        ),
        sa.UniqueConstraint(
            "model_id", "version_no", name="uq_transform_model_versions"
        ),
    )
    # Latest-version lookup pattern: ORDER BY version_no DESC LIMIT 1
    op.create_index(
        "ix_transform_model_versions_model_version",
        "transform_model_versions",
        ["model_id", sa.text("version_no DESC")],
    )

    # ── Backfill version_no=1 for every existing model ─────────────────
    # Hard requirement per F2 roadmap: no model may exist without v1.
    # Attribution: prefer updated_by, fall back to created_by (older models
    # predate updated_by tracking and may have it NULL).
    op.execute(
        sa.text(
            """
            INSERT INTO transform_model_versions (
                model_id, version_no, sql_content,
                target_database, target_schema,
                created_by, created_at, deployed_at
            )
            SELECT
                id, 1, sql_content,
                target_database, target_schema,
                COALESCE(updated_by, created_by),
                updated_at, updated_at
            FROM transform_models
            """
        )
    )


def downgrade() -> None:
    op.drop_index(
        "ix_transform_model_versions_model_version",
        table_name="transform_model_versions",
    )
    op.drop_table("transform_model_versions")
