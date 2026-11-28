"""transform_models — Phase 3.8a (2026-05-15)

Revision ID: 012_transform_models
Revises: 011_delete_handling
Create Date: 2026-05-15

Drop legacy `dbt_models` + `dbt_model_versions` (M2 IDE prototype).
Create `transform_models` cho Transform Studio 2-Mode (Form Builder + SQL).

Khác biệt schema cũ:
- layer: silver | gold (bỏ staging | mart legacy)
- materialization: table | view | incremental
- mode: form | sql (Phase 3.8a vs 3.8b)
- builder_state: JSONB — FormBuilderState lưu để re-edit Mode 1
- target_database / target_schema: FQN của output table trên StarRocks/Iceberg
- status: draft | active | archived
- source_dialect: chuẩn bị cho Phase 3.8c multi-dialect
- KHÔNG còn file_path, version table riêng — version history defer
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "012_transform_models"
down_revision: Union[str, None] = "011_delete_handling"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # Drop legacy dbt_* tables
    op.drop_index("idx_dbt_ver_model", table_name="dbt_model_versions")
    op.drop_table("dbt_model_versions")
    op.drop_index("idx_dbt_models_layer", table_name="dbt_models")
    op.drop_table("dbt_models")

    # Create transform_models
    op.create_table(
        "transform_models",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("uuid_generate_v4()"),
        ),
        sa.Column("model_name", sa.String(255), nullable=False, unique=True),
        sa.Column("layer", sa.String(20), nullable=False),  # silver | gold
        sa.Column(
            "materialization",
            sa.String(20),
            nullable=False,
            server_default=sa.text("'table'"),
        ),
        sa.Column(
            "mode",
            sa.String(10),
            nullable=False,
            server_default=sa.text("'form'"),
        ),  # form | sql
        sa.Column(
            "builder_state",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=True,
        ),
        sa.Column("sql_content", sa.Text(), nullable=False),
        sa.Column("target_database", sa.String(64), nullable=False),
        sa.Column("target_schema", sa.String(64), nullable=False),
        sa.Column(
            "depends_on",
            postgresql.ARRAY(sa.String(255)),
            nullable=True,
            server_default=sa.text("'{}'::varchar[]"),
        ),
        sa.Column("description", sa.Text(), nullable=True),
        sa.Column("source_dialect", sa.String(20), nullable=True),  # Phase 3.8c
        sa.Column(
            "status",
            sa.String(20),
            nullable=False,
            server_default=sa.text("'draft'"),
        ),  # draft | active | archived
        sa.Column(
            "last_build_status",
            sa.String(20),
            nullable=True,
            server_default=sa.text("'pending'"),
        ),  # pending | success | failed
        sa.Column("last_build_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_by", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("updated_by", postgresql.UUID(as_uuid=True), nullable=True),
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
        sa.ForeignKeyConstraint(["created_by"], ["users.id"]),
        sa.ForeignKeyConstraint(["updated_by"], ["users.id"]),
        sa.CheckConstraint(
            "layer IN ('silver', 'gold')", name="transform_models_layer_check"
        ),
        sa.CheckConstraint(
            "materialization IN ('table', 'view', 'incremental')",
            name="transform_models_mat_check",
        ),
        sa.CheckConstraint(
            "mode IN ('form', 'sql')", name="transform_models_mode_check"
        ),
        sa.CheckConstraint(
            "status IN ('draft', 'active', 'archived')",
            name="transform_models_status_check",
        ),
    )
    op.create_index(
        "idx_transform_models_layer", "transform_models", ["layer"]
    )
    op.create_index(
        "idx_transform_models_status", "transform_models", ["status"]
    )


def downgrade() -> None:
    op.drop_index("idx_transform_models_status", table_name="transform_models")
    op.drop_index("idx_transform_models_layer", table_name="transform_models")
    op.drop_table("transform_models")

    # Re-create legacy schema (best-effort rollback — KHÔNG restore data)
    op.create_table(
        "dbt_models",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("uuid_generate_v4()"),
        ),
        sa.Column("model_name", sa.String(255), nullable=False, unique=True),
        sa.Column("layer", sa.String(20), nullable=False),
        sa.Column("file_path", sa.String(500), nullable=False),
        sa.Column("sql_content", sa.Text(), nullable=False),
        sa.Column(
            "materialization",
            sa.String(20),
            nullable=False,
            server_default=sa.text("'view'"),
        ),
        sa.Column("description", sa.Text(), nullable=True),
        sa.Column(
            "depends_on",
            postgresql.ARRAY(sa.String(255)),
            nullable=True,
            server_default=sa.text("'{}'::varchar[]"),
        ),
        sa.Column(
            "version", sa.Integer(), nullable=False, server_default=sa.text("1")
        ),
        sa.Column(
            "last_build_status",
            sa.String(20),
            nullable=True,
            server_default=sa.text("'pending'"),
        ),
        sa.Column("last_build_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_by", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("updated_by", postgresql.UUID(as_uuid=True), nullable=True),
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
        sa.ForeignKeyConstraint(["created_by"], ["users.id"]),
        sa.ForeignKeyConstraint(["updated_by"], ["users.id"]),
    )
    op.create_index("idx_dbt_models_layer", "dbt_models", ["layer"])
    op.create_table(
        "dbt_model_versions",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("uuid_generate_v4()"),
        ),
        sa.Column("model_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column("sql_content", sa.Text(), nullable=False),
        sa.Column("changed_by", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("change_note", sa.String(500), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.ForeignKeyConstraint(
            ["model_id"], ["dbt_models.id"], ondelete="CASCADE"
        ),
        sa.ForeignKeyConstraint(["changed_by"], ["users.id"]),
    )
    op.create_index(
        "idx_dbt_ver_model",
        "dbt_model_versions",
        ["model_id", sa.text("version DESC")],
    )
