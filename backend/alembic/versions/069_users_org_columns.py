"""Users + 5 columns for ABAC — Wave 1 (Proposal 001 v2).

Revision ID: 069_users_org_columns
Revises: 068_organizations
Create Date: 2026-05-26

Adds org/manager/clearance fields needed by UserContext builder + row_filter
Jinja2 interpolation (`{{ user.org_code }}`, `{{ user.managed_org_codes }}`).

Backfill strategy (idempotent):
1. Migration 068 already seeded org 'HO' (root, type=HO).
2. All existing users → org_id = HO. Manager NULL (HO has no parent).
3. clearance_level: admin role → 4 (CISO/auditor-tier), others → 1 (teller-tier).
4. employee_type defaults to FTE; existing users assumed permanent staff.

Why default clearance=1 not 0
-----------------------------
Policy engine treats 0 as "uninitialised / deny everything except own row".
Defaulting to 1 = "can read masked data within own scope" matches the role
semantics of the current 4-role RBAC.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql


revision: str = "069_users_org_columns"
down_revision: Union[str, None] = "068_organizations"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "users",
        sa.Column(
            "org_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("organizations.id", ondelete="SET NULL"),
            nullable=True,
        ),
    )
    op.add_column(
        "users",
        sa.Column(
            "manager_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("users.id", ondelete="SET NULL"),
            nullable=True,
        ),
    )
    op.add_column(
        "users",
        sa.Column("department", sa.String(64), nullable=True),
    )
    op.add_column(
        "users",
        sa.Column(
            "clearance_level",
            sa.Integer,
            nullable=False,
            server_default="1",
        ),
    )
    op.add_column(
        "users",
        sa.Column(
            "employee_type",
            sa.String(16),
            nullable=False,
            server_default="FTE",
        ),
    )
    op.create_check_constraint(
        "ck_users_clearance_range",
        "users",
        "clearance_level BETWEEN 1 AND 4",
    )
    op.create_check_constraint(
        "ck_users_employee_type",
        "users",
        "employee_type IN ('FTE','PT','CONTRACTOR','VENDOR')",
    )
    op.create_index("ix_users_org", "users", ["org_id"])
    op.create_index("ix_users_manager", "users", ["manager_id"])

    # ── Backfill ─────────────────────────────────────────────────────────
    # 1. Assign every existing user to HO (the seed from migration 068).
    op.execute(
        """
        UPDATE users
        SET org_id = (SELECT id FROM organizations WHERE code = 'HO')
        WHERE org_id IS NULL;
        """
    )
    # 2. Bump clearance for users whose roles include 'admin' to 4.
    #    `roles` is text[] — array containment with `&&` operator.
    op.execute(
        """
        UPDATE users
        SET clearance_level = 4
        WHERE roles && ARRAY['admin']::varchar[];
        """
    )


def downgrade() -> None:
    op.drop_index("ix_users_manager", table_name="users")
    op.drop_index("ix_users_org", table_name="users")
    op.drop_constraint("ck_users_employee_type", "users", type_="check")
    op.drop_constraint("ck_users_clearance_range", "users", type_="check")
    op.drop_column("users", "employee_type")
    op.drop_column("users", "clearance_level")
    op.drop_column("users", "department")
    op.drop_column("users", "manager_id")
    op.drop_column("users", "org_id")
