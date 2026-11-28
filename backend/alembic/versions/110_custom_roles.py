"""Let admins define roles without a code change.

The nine roles were a frozenset in code, so every new role needed an edit,
a migration and a deploy. That does not survive selling to a second customer,
each of which names and splits its roles differently.

A custom role carries a `base_role`. Endpoint guards compare against builtin
role names, so a key those guards have never seen would be refused on every
call; inheriting a builtin keeps the API answering while `modules` narrows
what the menu offers. Module access is a navigation concern, not the security
boundary — the same split the role matrix already documents.

Revision ID: 110_custom_roles
Revises: 109_cdc_backfill_bulk_then_cdc
Create Date: 2026-09-15
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql


revision: str = "110_custom_roles"
down_revision: Union[str, None] = "109_cdc_backfill_bulk_then_cdc"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "custom_roles",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column("key", sa.String(32), nullable=False),
        sa.Column("label", sa.String(100), nullable=False),
        sa.Column("description", sa.Text(), nullable=True),
        sa.Column("base_role", sa.String(32), nullable=False),
        sa.Column(
            "modules",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default="[]",
        ),
        sa.Column("created_by", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
    )
    op.create_index(
        "ix_custom_roles_key", "custom_roles", ["key"], unique=True
    )


def downgrade() -> None:
    op.drop_index("ix_custom_roles_key", table_name="custom_roles")
    op.drop_table("custom_roles")
