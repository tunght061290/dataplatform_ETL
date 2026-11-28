"""DQ multi-asset binding — m2m table `dq_rule_assets`.

Revision ID: 038_dq_rule_assets
Revises: 037_transform_tests
Create Date: 2026-05-18

Background
----------
Phase 1 of multi-table DQ support (pre-v1.0.0-mvp).

Cross-table DQ checks (FK integrity, row-count match, aggregate
reconciliation, multi-asset custom_sql) need a way to track which
*additional* assets a rule touches — not just the primary asset stored
on `dq_rules.asset_fqn`. This is required for:

- Lineage attribution (DQ score should attribute to all touched assets,
  not only the primary one).
- "Which rules touch this asset?" reverse lookup for impact analysis.
- Future drop of free-text `ref_table_fqn` params (Phase 2 surfaces
  asset pickers in the wizard).

Schema choice
-------------
Many-to-many bridging table — `dq_rule_assets(rule_id, asset_fqn, role)`
— matches Soda's `reference checks` lineage and dbt's `relationships`
test attribution. Two roles only ('primary' / 'reference') because the
template itself knows the semantic role of each asset via params
(rowcount-compare vs FK-target vs agg-recon-other-side).

Compat strategy: keep `dq_rules.asset_fqn` column for now. Every
existing single-asset rule is backfilled with role='primary'. Phase 2/3
UI populates 'reference' rows alongside. We can drop the column later
once all readers migrate to the m2m.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID


revision: str = "038_dq_rule_assets"
down_revision: Union[str, None] = "037_transform_tests"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "dq_rule_assets",
        sa.Column(
            "rule_id",
            UUID(as_uuid=True),
            sa.ForeignKey("dq_rules.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("asset_fqn", sa.String(length=500), nullable=False),
        sa.Column(
            "role",
            sa.String(length=20),
            nullable=False,
            server_default="reference",
        ),
        sa.Column(
            "column_name",
            sa.String(length=255),
            nullable=True,
            comment="Optional: which column on the additional asset the rule touches.",
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("rule_id", "asset_fqn", name="pk_dq_rule_assets"),
        sa.CheckConstraint(
            "role IN ('primary', 'reference')",
            name="ck_dq_rule_assets_role",
        ),
    )

    # Reverse-lookup index: "rules touching asset X" for lineage / impact
    # analysis. Keeps the m2m cheap on the secondary lookup direction.
    op.create_index(
        "ix_dq_rule_assets_asset_fqn",
        "dq_rule_assets",
        ["asset_fqn"],
    )

    # Backfill: every existing rule becomes role='primary' in the m2m.
    # New code can read uniformly from the bridge table; legacy code
    # reading `dq_rules.asset_fqn` keeps working.
    op.execute(
        """
        INSERT INTO dq_rule_assets (rule_id, asset_fqn, role)
        SELECT id, asset_fqn, 'primary'
        FROM dq_rules
        WHERE asset_fqn IS NOT NULL
        ON CONFLICT DO NOTHING
        """
    )


def downgrade() -> None:
    op.drop_index("ix_dq_rule_assets_asset_fqn", table_name="dq_rule_assets")
    op.drop_table("dq_rule_assets")
