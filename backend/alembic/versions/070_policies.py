"""ABAC Wave 2 — policies + policy_bindings + policy_templates.

Revision ID: 070_policies
Revises: 069_users_org_columns
Create Date: 2026-05-26

Schema follows design.md §5 exactly:
- `policies` — match conditions (subject + resource + actions) + effect payload
  (row_filter_template, column_masks) + context constraints (conditions JSONB).
- `policy_bindings` — bind policy to either a single user_id OR a role (XOR).
  Templates expand: BANK.TELLER.001 + bind_roles=[teller] → binding(role=teller).
- `policy_templates` — registry of bundled persona definitions (loaded from
  templates/bank.yaml). Used by persona_apply API + ops to track origin of a
  policy via policies.template_code.

`dataset_row_keys` was in design.md §5 but Wave 2 MVP-slim defers it (used only
when policies need to discover per-table column names beyond the canonical
`branch_code`/`segment` already present in bank.yaml). Add in v1.1+ if needed.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = "070_policies"
down_revision: Union[str, None] = "069_users_org_columns"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "policies",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column("name", sa.String(128), nullable=False),
        sa.Column("description", sa.Text, nullable=True),
        sa.Column("template_code", sa.String(64), nullable=True),
        sa.Column(
            "enabled",
            sa.Boolean,
            nullable=False,
            server_default=sa.text("true"),
        ),
        sa.Column(
            "priority", sa.Integer, nullable=False, server_default=sa.text("100")
        ),
        sa.Column("effect", sa.String(8), nullable=False),
        sa.Column(
            "subject_match",
            postgresql.JSONB(astext_type=sa.Text),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
        sa.Column(
            "resource_match",
            postgresql.JSONB(astext_type=sa.Text),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
        sa.Column(
            "actions",
            postgresql.ARRAY(sa.String(32)),
            nullable=False,
            server_default=sa.text("'{}'::varchar[]"),
        ),
        sa.Column("row_filter_template", sa.Text, nullable=True),
        sa.Column("column_masks", postgresql.JSONB(astext_type=sa.Text), nullable=True),
        sa.Column("conditions", postgresql.JSONB(astext_type=sa.Text), nullable=True),
        sa.Column("valid_from", sa.DateTime(timezone=True), nullable=True),
        sa.Column("valid_to", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_by",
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
        sa.CheckConstraint(
            "effect IN ('ALLOW','DENY')", name="ck_policies_effect"
        ),
    )
    op.create_index(
        "ix_policies_enabled_priority", "policies", ["enabled", "priority"]
    )
    op.create_index("ix_policies_template", "policies", ["template_code"])

    op.create_table(
        "policy_bindings",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column(
            "policy_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("policies.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "user_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("users.id", ondelete="CASCADE"),
            nullable=True,
        ),
        sa.Column("role", sa.String(64), nullable=True),
        sa.Column(
            "granted_by",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("users.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column("reason", sa.Text, nullable=True),
        sa.Column(
            "valid_from",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column("valid_to", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "(user_id IS NOT NULL AND role IS NULL) OR "
            "(user_id IS NULL AND role IS NOT NULL)",
            name="ck_pbind_user_xor_role",
        ),
    )
    op.create_index(
        "ix_pbind_user",
        "policy_bindings",
        ["user_id"],
        postgresql_where=sa.text("user_id IS NOT NULL"),
    )
    op.create_index(
        "ix_pbind_role",
        "policy_bindings",
        ["role"],
        postgresql_where=sa.text("role IS NOT NULL"),
    )

    op.create_table(
        "policy_templates",
        sa.Column(
            "code",
            sa.String(64),
            primary_key=True,
        ),
        sa.Column("industry", sa.String(32), nullable=False),
        sa.Column("name_vi", sa.String(128), nullable=False),
        sa.Column("description", sa.Text, nullable=True),
        sa.Column(
            "bind_roles",
            postgresql.ARRAY(sa.String(64)),
            nullable=False,
            server_default=sa.text("'{}'::varchar[]"),
        ),
        sa.Column(
            "suggested_clearance", sa.Integer, nullable=False, server_default="1"
        ),
        # full persona definition (policies array as authored in YAML) so we
        # can re-apply / revoke without re-parsing the YAML file at runtime.
        sa.Column(
            "definition",
            postgresql.JSONB(astext_type=sa.Text),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
        sa.Column(
            "loaded_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
    )
    op.create_index(
        "ix_policy_templates_industry", "policy_templates", ["industry"]
    )


def downgrade() -> None:
    op.drop_index("ix_policy_templates_industry", table_name="policy_templates")
    op.drop_table("policy_templates")
    op.drop_index("ix_pbind_role", table_name="policy_bindings")
    op.drop_index("ix_pbind_user", table_name="policy_bindings")
    op.drop_table("policy_bindings")
    op.drop_index("ix_policies_template", table_name="policies")
    op.drop_index("ix_policies_enabled_priority", table_name="policies")
    op.drop_table("policies")
