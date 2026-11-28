"""Metadata access request — S9/S10 vòng đời chuẩn hoá (yêu cầu + cấp quyền ABAC).

Revision ID: 080_metadata_access_request
Revises: 079_metadata_workflow
Create Date: 2026-06-09

Một metadata đã công bố (published) có thể nhận nhiều yêu cầu cấp quyền từ
nhiều user (quan hệ 1-N, nên tách bảng riêng). Approve = gọi ABAC apply_persona
→ sinh policy + binding trên ma trận; lưu valid_until cho quyền có thời hạn.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql


revision: str = "080_metadata_access_request"
down_revision: Union[str, None] = "079_metadata_workflow"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "metadata_access_requests",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True,
                  server_default=sa.text("gen_random_uuid()")),
        sa.Column("workflow_id", postgresql.UUID(as_uuid=True),
                  sa.ForeignKey("metadata_workflows.id", ondelete="CASCADE"),
                  nullable=False),
        sa.Column("asset_fqn", sa.String(512), nullable=False),
        sa.Column("requester_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("requester_email", sa.String(255), nullable=False),
        sa.Column("persona_code", sa.String(64), nullable=False),
        sa.Column("purpose", sa.Text, nullable=False),
        sa.Column("status", sa.String(16), nullable=False, server_default="pending"),
        sa.Column("decided_by", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("decided_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("decision_note", sa.Text, nullable=True),
        sa.Column("valid_until", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False,
                  server_default=sa.text("now()")),
    )
    op.create_check_constraint(
        "ck_mar_status", "metadata_access_requests",
        "status IN ('pending','approved','rejected','revoked')",
    )
    op.create_index(
        "ix_mar_workflow", "metadata_access_requests", ["workflow_id", "created_at"],
    )
    op.create_index(
        "ix_mar_requester", "metadata_access_requests", ["requester_id"],
    )
    # Chống tạo trùng yêu cầu đang chờ cho cùng (workflow, requester, persona).
    op.create_index(
        "uq_mar_pending", "metadata_access_requests",
        ["workflow_id", "requester_id", "persona_code"],
        unique=True, postgresql_where=sa.text("status = 'pending'"),
    )


def downgrade() -> None:
    op.drop_index("uq_mar_pending", table_name="metadata_access_requests")
    op.drop_index("ix_mar_requester", table_name="metadata_access_requests")
    op.drop_index("ix_mar_workflow", table_name="metadata_access_requests")
    op.drop_constraint("ck_mar_status", "metadata_access_requests", type_="check")
    op.drop_table("metadata_access_requests")
