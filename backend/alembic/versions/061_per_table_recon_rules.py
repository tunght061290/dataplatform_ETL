"""Per-table reconciliation rules — multi-table support for Đối soát tab.

Revision ID: 061_per_table_recon_rules
Revises: 060_lake_sync_status_views
Create Date: 2026-05-22

Background
----------
Reconciliation v1.1 (migrations 049 + 050) attached `count_source_sql` /
`count_condition` to `pipelines` row directly — i.e. ONE rule per pipeline.
With multi-table ingest pipelines (pipeline_tables has >1 row), only the
denormalized `pipeline.sink_table` (= first table) ever gets reconciled.
Other tables are silently skipped.

This migration adds a per-table rule table so every `pipeline_tables` row
can have its own count comparison config. Backward compat: existing
`pipelines.count_source_sql/condition` columns are kept; if no rules exist,
the service falls back to them (legacy path).

Auto mode
---------
Most rules don't need user SQL — derived from `pipeline_tables.sync_mode`
+ `watermark_column`. Schema stores `mode='auto'` with NULL SQL fields;
service generates SQL at execute time. Users can switch a row to
`mode='custom'` and supply the 2 strings when they need to override.

Backfill
--------
For each pipeline with `reconciliation_enabled=true` AND
`count_source_sql IS NOT NULL` AND EXACTLY ONE `pipeline_tables` row:
create a rule `mode='custom'` carrying the legacy SQL strings. This
preserves behaviour for pipelines already in production.

Multi-table pipelines with legacy single-SQL config are NOT backfilled —
they require operator review (the legacy SQL only made sense for 1 of
the N tables). They keep working via fallback until operator migrates.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql


revision: str = "061_per_table_recon_rules"
down_revision: Union[str, None] = "060_lake_sync_status_views"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "pipeline_reconciliation_rules",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("uuid_generate_v4()"),
        ),
        sa.Column(
            "pipeline_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("pipelines.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "pipeline_table_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("pipeline_tables.id", ondelete="CASCADE"),
            nullable=False,
        ),
        # 'auto' = service derives SQL from pipeline_tables metadata at runtime
        # 'custom' = user provides count_source_sql + count_condition explicitly
        sa.Column(
            "mode",
            sa.String(20),
            nullable=False,
            server_default="auto",
        ),
        sa.Column("count_source_sql", sa.Text, nullable=True),
        sa.Column("count_condition", sa.Text, nullable=True),
        # Per-rule tolerance override (CDC only). NULL → fall back to
        # pipeline.cdc_tolerance_seconds → fall back to 300s default.
        sa.Column("tolerance_seconds", sa.Integer, nullable=True),
        sa.Column(
            "enabled",
            sa.Boolean,
            nullable=False,
            server_default=sa.text("true"),
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.UniqueConstraint(
            "pipeline_id",
            "pipeline_table_id",
            name="uq_recon_rule_pipeline_table",
        ),
        sa.CheckConstraint(
            "mode IN ('auto','custom')",
            name="ck_recon_rule_mode",
        ),
        # custom mode requires both SQL strings — schema-level enforcement
        # so a bad UI / migration script can't sneak past.
        sa.CheckConstraint(
            "(mode='auto') OR "
            "(mode='custom' AND count_source_sql IS NOT NULL "
            " AND count_condition IS NOT NULL)",
            name="ck_recon_rule_custom_requires_sql",
        ),
    )

    op.create_index(
        "idx_recon_rules_pipeline",
        "pipeline_reconciliation_rules",
        ["pipeline_id", "enabled"],
    )

    # Add pipeline_table_id to reconciliation_log so per-rule history can be
    # joined back to its source rule. Nullable for legacy rows (pre-061).
    op.add_column(
        "reconciliation_log",
        sa.Column(
            "pipeline_table_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("pipeline_tables.id", ondelete="SET NULL"),
            nullable=True,
        ),
    )
    op.create_index(
        "idx_recon_log_pipeline_table",
        "reconciliation_log",
        ["pipeline_id", "pipeline_table_id", "log_time"],
    )

    # ── Backfill ────────────────────────────────────────────────────────
    # Only pipelines with EXACTLY 1 pipeline_tables row + non-null SQL fields
    # — the legacy single-table case where intent is unambiguous.
    op.execute(
        """
        INSERT INTO pipeline_reconciliation_rules
            (pipeline_id, pipeline_table_id, mode,
             count_source_sql, count_condition, enabled)
        SELECT
            p.id,
            pt.id,
            'custom',
            p.count_source_sql,
            p.count_condition,
            true
        FROM pipelines p
        JOIN pipeline_tables pt ON pt.pipeline_id = p.id
        WHERE p.count_source_sql IS NOT NULL
          AND p.count_condition  IS NOT NULL
          AND (
              SELECT COUNT(*) FROM pipeline_tables pt2
              WHERE pt2.pipeline_id = p.id
          ) = 1
        ON CONFLICT (pipeline_id, pipeline_table_id) DO NOTHING;
        """
    )


def downgrade() -> None:
    op.drop_index(
        "idx_recon_log_pipeline_table", table_name="reconciliation_log"
    )
    op.drop_column("reconciliation_log", "pipeline_table_id")
    op.drop_index(
        "idx_recon_rules_pipeline",
        table_name="pipeline_reconciliation_rules",
    )
    op.drop_table("pipeline_reconciliation_rules")
