"""Metadata governance workflow — vòng đời chuẩn hoá metadata (Data Gov).

Revision ID: 079_metadata_workflow
Revises: 078_lake_storage_snapshot
Create Date: 2026-06-09

Background
----------
Đặt hàng Data Gov: chuẩn hoá workflow metadata với 10 trạng thái nghiệp vụ.
Triển khai bằng 1 state machine:
  - `metadata_workflows`: 1 row/asset, spine state + milestone columns cho 2
    nhánh song song (tech-dict / biz-glossary) + cổng DQ/lineage.
  - `metadata_workflow_transitions`: nhật ký append-only mọi lần chuyển trạng
    thái (kiểm toán NHNN/BCBS 239).

`change_type`/state để dạng string + CHECK (không enum) để Wave sau thêm
trạng thái không cần migration kiểu.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql


revision: str = "079_metadata_workflow"
down_revision: Union[str, None] = "078_lake_storage_snapshot"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "metadata_workflows",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True,
                  server_default=sa.text("gen_random_uuid()")),
        sa.Column("asset_fqn", sa.String(512), nullable=False),
        sa.Column("asset_label", sa.String(512), nullable=True),
        sa.Column("layer", sa.String(32), nullable=True),
        sa.Column("source_connection_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("state", sa.String(32), nullable=False, server_default="onboarding"),
        # Stewardship
        sa.Column("system_owner_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("business_steward_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("data_steward_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("data_owner_id", postgresql.UUID(as_uuid=True), nullable=True),
        # Milestones
        sa.Column("data_centralized_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("tech_dict_state", sa.String(16), nullable=False, server_default="pending"),
        sa.Column("tech_dict_confirmed_by", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("tech_dict_confirmed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("biz_glossary_state", sa.String(16), nullable=False, server_default="pending"),
        sa.Column("biz_glossary_confirmed_by", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("biz_glossary_confirmed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("taxonomy_confirmed_by", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("taxonomy_confirmed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("dq_passed", sa.Boolean, nullable=False, server_default=sa.false()),
        sa.Column("lineage_verified", sa.Boolean, nullable=False, server_default=sa.false()),
        sa.Column("published_by", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("deprecated_by", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("deprecated_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_by", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False,
                  server_default=sa.text("now()")),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False,
                  server_default=sa.text("now()")),
    )
    op.create_check_constraint(
        "ck_mwf_state", "metadata_workflows",
        "state IN ('onboarding','enriching','taxonomy_review','published','deprecated')",
    )
    op.create_check_constraint(
        "ck_mwf_tech_state", "metadata_workflows",
        "tech_dict_state IN ('pending','drafted','confirmed')",
    )
    op.create_check_constraint(
        "ck_mwf_biz_state", "metadata_workflows",
        "biz_glossary_state IN ('pending','collected','confirmed')",
    )
    op.create_unique_constraint(
        "uq_mwf_asset_fqn", "metadata_workflows", ["asset_fqn"],
    )
    op.create_index("ix_mwf_state", "metadata_workflows", ["state"])

    op.create_table(
        "metadata_workflow_transitions",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True,
                  server_default=sa.text("gen_random_uuid()")),
        sa.Column("workflow_id", postgresql.UUID(as_uuid=True),
                  sa.ForeignKey("metadata_workflows.id", ondelete="CASCADE"),
                  nullable=False),
        sa.Column("action", sa.String(48), nullable=False),
        sa.Column("from_state", sa.String(32), nullable=False),
        sa.Column("to_state", sa.String(32), nullable=False),
        sa.Column("actor_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("actor_email", sa.String(255), nullable=True),
        sa.Column("actor_role", sa.String(48), nullable=True),
        sa.Column("note", sa.Text, nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False,
                  server_default=sa.text("now()")),
    )
    op.create_index(
        "ix_mwf_trans_workflow", "metadata_workflow_transitions",
        ["workflow_id", "created_at"],
    )


def downgrade() -> None:
    op.drop_index("ix_mwf_trans_workflow", table_name="metadata_workflow_transitions")
    op.drop_table("metadata_workflow_transitions")
    op.drop_index("ix_mwf_state", table_name="metadata_workflows")
    op.drop_constraint("uq_mwf_asset_fqn", "metadata_workflows", type_="unique")
    op.drop_constraint("ck_mwf_biz_state", "metadata_workflows", type_="check")
    op.drop_constraint("ck_mwf_tech_state", "metadata_workflows", type_="check")
    op.drop_constraint("ck_mwf_state", "metadata_workflows", type_="check")
    op.drop_table("metadata_workflows")
