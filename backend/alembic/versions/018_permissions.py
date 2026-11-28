"""permissions table — Sprint G2 (2026-05-15)

Revision ID: 018_permissions
Revises: 017_audit_logs
Create Date: 2026-05-15

Tạo bảng permissions (row-level + column masking, RBAC + ABAC).
Theo decision B (đã chốt 2026-05-15): GIỮ users.roles array, KHÔNG thêm
user_roles junction table.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql


revision: str = "018_permissions"
down_revision: Union[str, None] = "017_audit_logs"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "permissions",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True,
                  server_default=sa.text("gen_random_uuid()")),
        # WHO — exactly one of user_id / role must be set
        sa.Column("user_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("role", sa.String(64), nullable=True),
        # WHAT — resource pattern (FQN style: catalog.schema.table or catalog.schema.*)
        sa.Column("resource_type", sa.String(32), nullable=False),
        sa.Column("resource_pattern", sa.String(512), nullable=False),
        # ACTIONS — array of: read, write, delete, admin
        sa.Column("actions", postgresql.ARRAY(sa.String()), nullable=False,
                  server_default="{}"),
        # ROW-LEVEL — optional SQL WHERE clause appended on enforced queries
        sa.Column("row_filter", sa.Text(), nullable=True),
        # COLUMN MASKING — JSONB {column_name: mask_preset}
        sa.Column("column_masks", postgresql.JSONB(astext_type=sa.Text()),
                  nullable=True),
        sa.Column("description", sa.Text(), nullable=True),
        sa.Column("enabled", sa.Boolean(), nullable=False, server_default=sa.true()),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_by", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True),
                  server_default=sa.text("now()"), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True),
                  server_default=sa.text("now()"), nullable=False),
        sa.CheckConstraint(
            "(user_id IS NOT NULL AND role IS NULL) OR "
            "(user_id IS NULL AND role IS NOT NULL)",
            name="ck_permissions_user_xor_role",
        ),
        sa.CheckConstraint(
            "resource_type IN ('table','schema','catalog','connection','pipeline','transform')",
            name="ck_permissions_resource_type",
        ),
    )
    op.create_index("ix_permissions_user_id", "permissions", ["user_id"])
    op.create_index("ix_permissions_role", "permissions", ["role"])
    op.create_index(
        "ix_permissions_resource",
        "permissions",
        ["resource_type", "resource_pattern"],
    )
    op.create_index("ix_permissions_enabled", "permissions", ["enabled"])


def downgrade() -> None:
    op.drop_index("ix_permissions_enabled", table_name="permissions")
    op.drop_index("ix_permissions_resource", table_name="permissions")
    op.drop_index("ix_permissions_role", table_name="permissions")
    op.drop_index("ix_permissions_user_id", table_name="permissions")
    op.drop_table("permissions")
