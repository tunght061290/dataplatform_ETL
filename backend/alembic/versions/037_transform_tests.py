"""Transform inline data tests — G1 (v1.1).

Revision ID: 037_transform_tests
Revises: 036_seed_nhnn_masking_policies
Create Date: 2026-05-17

Background
----------
Bank audit compliance — every transform model SHOULD ship with declarative
data tests (not_null, unique, accepted_values, freshness, custom SQL).
Built-in tests = dbt-style: compile to `SELECT COUNT(*) FROM target WHERE
<failure condition>`; >0 rows ⇒ test fails.

Severity:
- `error`   → failed test halts pipeline (downstream models won't build)
- `warning` → failed test logged + surfaced in UI but pipeline continues

Storage: one row per (model_id, test_type, column_name?, params).
`params` JSONB for type-specific config:
- not_null:         {}
- unique:           {}
- accepted_values:  {"values": ["A", "B", "C"]}
- freshness:        {"column": "updated_at", "max_age_hours": 24}
- custom_sql:       {"sql": "SELECT * FROM {target} WHERE total < 0"}

`last_run_at` / `last_status` / `last_rows_failed` denormalized for list UI.
Detail history defer v1.2 (G7 — test result history table + trend chart).
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB, UUID


revision: str = "037_transform_tests"
down_revision: Union[str, None] = "036_seed_nhnn_masking_policies"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "transform_tests",
        sa.Column(
            "id",
            UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column(
            "model_id",
            UUID(as_uuid=True),
            sa.ForeignKey("transform_models.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("test_type", sa.String(length=32), nullable=False),
        sa.Column("column_name", sa.String(length=255), nullable=True),
        sa.Column(
            "params",
            JSONB,
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
        sa.Column(
            "severity",
            sa.String(length=16),
            nullable=False,
            server_default="error",
        ),
        sa.Column(
            "enabled",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("true"),
        ),
        sa.Column("last_run_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_status", sa.String(length=16), nullable=True),
        sa.Column("last_rows_failed", sa.BigInteger(), nullable=True),
        sa.Column("last_error", sa.Text(), nullable=True),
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
            onupdate=sa.func.now(),
        ),
        sa.CheckConstraint(
            "test_type IN ('not_null', 'unique', 'accepted_values', 'freshness', 'custom_sql')",
            name="ck_transform_tests_type",
        ),
        sa.CheckConstraint(
            "severity IN ('error', 'warning')",
            name="ck_transform_tests_severity",
        ),
        sa.CheckConstraint(
            "last_status IS NULL OR last_status IN ('pass', 'fail', 'error')",
            name="ck_transform_tests_last_status",
        ),
    )
    op.create_index(
        "ix_transform_tests_model_id",
        "transform_tests",
        ["model_id"],
    )


def downgrade() -> None:
    op.drop_index("ix_transform_tests_model_id", table_name="transform_tests")
    op.drop_table("transform_tests")
