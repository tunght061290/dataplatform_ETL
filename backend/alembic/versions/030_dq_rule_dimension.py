"""Add `dimension` column to dq_rules + backfill from template_name.

Revision ID: 030_dq_rule_dimension
Revises: 029_cdc_schema_drifts
Create Date: 2026-05-17

Adds the 6 DAMA dimensions (COMPLETENESS / ACCURACY / CONSISTENCY /
TIMELINESS / UNIQUENESS / VALIDITY) as a categorical label on every DQ
rule. Auto-derived from the template at create time; legacy rows are
backfilled here using the same `template_name → dimension` map exposed
by `app.modules.dq.templates` at runtime.

Why a plain VARCHAR + CHECK and not a PG ENUM type:
- Templates may add new dimensions later (e.g. "ACCESSIBILITY") — easier
  to evolve a CHECK constraint than ALTER TYPE.
- The set is small + closed at the API layer via Pydantic Literal anyway.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "030_dq_rule_dimension"
down_revision: Union[str, None] = "029_cdc_schema_drifts"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


# Mirror of the per-template mapping in app/modules/dq/templates/*.py.
# Keeping this hard-coded in the migration is intentional: the migration
# must remain reproducible even if the template registry is refactored
# later. New templates added post-030 will set `dimension` at create-time
# via DQService.create_rule, so they don't need to appear here.
_TEMPLATE_DIMENSION_MAP: dict[str, str] = {
    # generic
    "column_not_null": "COMPLETENESS",
    "column_unique": "UNIQUENESS",
    "column_values_in_set": "VALIDITY",
    "column_value_range": "VALIDITY",
    "column_regex_match": "VALIDITY",
    "column_null_percentage": "COMPLETENESS",
    "table_row_count_min": "COMPLETENESS",
    "table_freshness": "TIMELINESS",
    "foreign_key_integrity": "CONSISTENCY",
    "column_value_length": "VALIDITY",
    "table_row_count_match": "CONSISTENCY",
    "column_distinct_count": "VALIDITY",
    "column_blank_count": "COMPLETENESS",
    "column_blank_percentage": "COMPLETENESS",
    "column_invalid_json_count": "VALIDITY",
    "table_row_count_range": "COMPLETENESS",
    "column_numeric_stat_range": "ACCURACY",
    "column_approx_quantile_range": "ACCURACY",
    "column_string_length_stat": "ACCURACY",
    "table_schema_change_count": "CONSISTENCY",
    "table_volume_anomaly": "ACCURACY",
    # banking_vn
    "vn_phone_valid": "VALIDITY",
    "vn_cccd_valid": "VALIDITY",
    "vn_mst_valid": "VALIDITY",
    "vnd_amount_positive": "VALIDITY",
    "bank_account_format": "VALIDITY",
    "loan_group_valid": "VALIDITY",
    "loan_group_overdue_consistent": "CONSISTENCY",
    "npl_ratio_threshold": "ACCURACY",
    "ifrs9_stage_valid": "VALIDITY",
    "transaction_date_not_future": "VALIDITY",
}


def upgrade() -> None:
    # Nullable initially so existing rows pass; backfill below; UI treats
    # NULL as "Unlabeled" so custom (non-template) rules still work.
    op.add_column(
        "dq_rules",
        sa.Column("dimension", sa.String(20), nullable=True),
    )
    op.create_check_constraint(
        "ck_dq_rules_dimension",
        "dq_rules",
        "dimension IS NULL OR dimension IN ("
        "'COMPLETENESS', 'ACCURACY', 'CONSISTENCY', "
        "'TIMELINESS', 'UNIQUENESS', 'VALIDITY')",
    )

    # Backfill: derive from template_name. Custom rules whose template
    # isn't in the map stay NULL.
    conn = op.get_bind()
    for tpl_name, dim in _TEMPLATE_DIMENSION_MAP.items():
        conn.execute(
            sa.text(
                "UPDATE dq_rules SET dimension = :dim "
                "WHERE template_name = :tpl AND dimension IS NULL"
            ),
            {"dim": dim, "tpl": tpl_name},
        )

    # Index for filter-by-dimension list query (small cardinality, but
    # still cheaper than a full scan once rule count > a few thousand).
    op.create_index("idx_dq_rules_dimension", "dq_rules", ["dimension"])


def downgrade() -> None:
    op.drop_index("idx_dq_rules_dimension", table_name="dq_rules")
    op.drop_constraint("ck_dq_rules_dimension", "dq_rules", type_="check")
    op.drop_column("dq_rules", "dimension")
