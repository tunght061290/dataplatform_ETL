"""Phase 3 Compliance Bundle: masking_policies + policy_tag_bindings + access_history.

Revision ID: 023_compliance_bundle
Revises: 022_query_profiles
Create Date: 2026-05-16

Tables added for BUILD_ROADMAP_FINAL.md:
- T1.4 (Tag-based masking):
    * masking_policies        — named CASE-expression policies
    * policy_tag_bindings     — bind a policy to a tag; auto-applies to any
                                column carrying that tag
- T2.8 (Access History table-level):
    * access_history          — per-query record of tables accessed (NO column-
                                level; cost-prohibitive on 100+ user dev box)
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import ARRAY, JSONB, UUID


revision: str = "023_compliance_bundle"
down_revision: Union[str, None] = "022_query_profiles"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # ── T1.4: Masking policies ───────────────────────────────────────────
    op.create_table(
        "masking_policies",
        sa.Column(
            "id",
            UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column("name", sa.String(255), nullable=False, unique=True),
        sa.Column("description", sa.Text, nullable=True),
        # Preset name from app.modules.permissions.masking.MaskPreset
        # (full / partial_phone / partial_email / partial_cccd) OR raw SQL expr.
        sa.Column("preset", sa.String(50), nullable=False, server_default="full"),
        sa.Column("custom_expression", sa.Text, nullable=True),
        # Roles that bypass the mask (e.g. admin/de see raw data)
        sa.Column(
            "bypass_roles",
            ARRAY(sa.String(50)),
            nullable=False,
            server_default="{admin,de}",
        ),
        sa.Column(
            "created_by",
            UUID(as_uuid=True),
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

    op.create_table(
        "policy_tag_bindings",
        sa.Column(
            "id",
            UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column(
            "policy_id",
            UUID(as_uuid=True),
            sa.ForeignKey("masking_policies.id", ondelete="CASCADE"),
            nullable=False,
        ),
        # Tag FQN (e.g. "PII.PHONE", "PII.EMAIL"). Free-form string —
        # references OM tag taxonomy but not FK'd to keep things decoupled.
        sa.Column("tag_fqn", sa.String(255), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.UniqueConstraint("policy_id", "tag_fqn", name="uq_policy_tag"),
    )
    op.create_index(
        "idx_policy_tag_lookup", "policy_tag_bindings", ["tag_fqn"]
    )

    # ── T2.8: Access History ─────────────────────────────────────────────
    op.create_table(
        "access_history",
        sa.Column(
            "id",
            UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column(
            "query_id",
            UUID(as_uuid=True),
            sa.ForeignKey("query_history.id", ondelete="CASCADE"),
            nullable=True,
        ),
        sa.Column(
            "user_id",
            UUID(as_uuid=True),
            sa.ForeignKey("users.id", ondelete="SET NULL"),
            nullable=True,
        ),
        # Array of fully-qualified table names (catalog.schema.table)
        sa.Column(
            "tables_accessed",
            ARRAY(sa.String(255)),
            nullable=False,
            server_default="{}",
        ),
        sa.Column("operation", sa.String(20), nullable=True),  # SELECT/INSERT/UPDATE/DELETE/DDL
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
    )
    # GIN on array for "who accessed table X" lookup
    op.execute(
        sa.text(
            "CREATE INDEX idx_access_history_tables "
            "ON access_history USING GIN (tables_accessed)"
        )
    )
    op.create_index(
        "idx_access_history_user_time",
        "access_history",
        ["user_id", "created_at"],
    )


def downgrade() -> None:
    op.drop_index("idx_access_history_user_time", table_name="access_history")
    op.drop_index("idx_access_history_tables", table_name="access_history")
    op.drop_table("access_history")
    op.drop_index("idx_policy_tag_lookup", table_name="policy_tag_bindings")
    op.drop_table("policy_tag_bindings")
    op.drop_table("masking_policies")
