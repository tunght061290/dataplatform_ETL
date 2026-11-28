"""Organizations table — ABAC Wave 1 (Proposal 001 v2).

Revision ID: 068_organizations
Revises: 067_dq_freq_pipeline_only
Create Date: 2026-05-26

Background
----------
ABAC v1.1 (D-ABAC-v1.1) needs an org hierarchy for branch-scoped row filters
("teller sees own branch only", "regional director sees descendants").

Design (per design.md §11 + proposal v2 fix F2):
- 4 levels: HO → REGION → BRANCH → DEPT (CHECK constraint).
- Self-ref `parent_id` → recursive CTE for ancestors/descendants. NO LTREE
  (defer v1.2 if org tree >10K nodes — measured via prod metric).
- `manager_user_id` denormalised so list_managed_orgs(user_id) can index-scan
  this column instead of joining through subordinates.
- HO seed (idempotent) so `users.org_id` can default to it after migration 069.

Constraints rationale
---------------------
- `parent_id ON DELETE RESTRICT`: deleting a non-leaf org is an admin mistake;
  surface it as an error rather than orphan the subtree.
- `manager_user_id ON DELETE SET NULL`: user leaving the company shouldn't
  cascade-delete the entire branch.
- `code` unique global (not per-parent): branch codes are human-readable IDs
  used in row_filter templates — must be globally unique.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql


revision: str = "068_organizations"
down_revision: Union[str, None] = "067_dq_freq_pipeline_only"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "organizations",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column("code", sa.String(32), nullable=False),
        sa.Column("name", sa.String(200), nullable=False),
        sa.Column("type", sa.String(16), nullable=False),
        sa.Column(
            "parent_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("organizations.id", ondelete="RESTRICT"),
            nullable=True,
        ),
        sa.Column(
            "manager_user_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("users.id", ondelete="SET NULL"),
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
    op.create_unique_constraint(
        "uq_organizations_code", "organizations", ["code"]
    )
    op.create_check_constraint(
        "ck_organizations_type",
        "organizations",
        "type IN ('HO','REGION','BRANCH','DEPT')",
    )
    # HO is root: no parent. Non-HO must have parent.
    op.create_check_constraint(
        "ck_organizations_root_consistency",
        "organizations",
        "(type = 'HO' AND parent_id IS NULL) "
        "OR (type <> 'HO' AND parent_id IS NOT NULL)",
    )
    op.create_index(
        "ix_organizations_parent", "organizations", ["parent_id"]
    )
    op.create_index(
        "ix_organizations_manager", "organizations", ["manager_user_id"]
    )

    # Seed HO root idempotently — migration 069 backfill assigns all users
    # to it. Code 'HO' is reserved by convention.
    op.execute(
        """
        INSERT INTO organizations (code, name, type, parent_id)
        VALUES ('HO', 'Hội sở', 'HO', NULL)
        ON CONFLICT (code) DO NOTHING;
        """
    )


def downgrade() -> None:
    op.drop_index("ix_organizations_manager", table_name="organizations")
    op.drop_index("ix_organizations_parent", table_name="organizations")
    op.drop_constraint(
        "ck_organizations_root_consistency",
        "organizations",
        type_="check",
    )
    op.drop_constraint("ck_organizations_type", "organizations", type_="check")
    op.drop_constraint(
        "uq_organizations_code", "organizations", type_="unique"
    )
    op.drop_table("organizations")
