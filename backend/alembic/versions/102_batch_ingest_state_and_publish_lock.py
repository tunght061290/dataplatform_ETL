"""Batch A infra tables: throughput EWMA/DOP state + Iceberg publish lock.

Revision ID: 102_batch_ingest_state_and_publish_lock
Revises: 101_approval_gate_integrity
Create Date: 2026-08-14

Two tables added together because they support the FINAL_BATCH Batch A
work items and share the same rollout cadence.

- `batch_ingest_state` — one row per (source_slug, source_schema,
  source_table).  Section 18 EWMA + Section 21/64 adaptive DOP state.
- `iceberg_publish_locks` — one row per logical Iceberg table.
  Section 67.2 fencing token + base snapshot ID + lease expiry.
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID


revision = "102_batch_ingest_state_and_publish_lock"
down_revision = "101_approval_gate_integrity"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "batch_ingest_state",
        sa.Column("id", UUID(as_uuid=True), primary_key=True),
        sa.Column("source_slug", sa.String(255), nullable=False),
        sa.Column("source_schema", sa.String(255), nullable=False),
        sa.Column("source_table", sa.String(255), nullable=False),
        sa.Column(
            "ewma_bytes_per_sec",
            sa.Float(),
            nullable=False,
            server_default=sa.text("0"),
        ),
        sa.Column("ewma_avg_row_width", sa.Float()),
        sa.Column(
            "lifetime_bytes",
            sa.BigInteger(),
            nullable=False,
            server_default=sa.text("0"),
        ),
        sa.Column(
            "lifetime_rows",
            sa.BigInteger(),
            nullable=False,
            server_default=sa.text("0"),
        ),
        sa.Column(
            "sample_count",
            sa.Integer(),
            nullable=False,
            server_default=sa.text("0"),
        ),
        sa.Column(
            "current_dop",
            sa.Integer(),
            nullable=False,
            server_default=sa.text("1"),
        ),
        sa.Column(
            "healthy_samples",
            sa.Integer(),
            nullable=False,
            server_default=sa.text("0"),
        ),
        sa.Column(
            "last_dop_change_at",
            sa.DateTime(timezone=True),
        ),
        sa.Column("last_gain_pct", sa.Float()),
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
        "uq_batch_ingest_state_source",
        "batch_ingest_state",
        ["source_slug", "source_schema", "source_table"],
    )

    op.create_table(
        "iceberg_publish_locks",
        sa.Column("logical_table", sa.String(512), primary_key=True),
        sa.Column("lock_owner", UUID(as_uuid=True)),
        sa.Column(
            "fencing_token",
            sa.BigInteger(),
            nullable=False,
            server_default=sa.text("0"),
        ),
        sa.Column("base_main_snapshot_id", sa.BigInteger()),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True)),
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


def downgrade() -> None:
    op.drop_table("iceberg_publish_locks")
    op.drop_constraint(
        "uq_batch_ingest_state_source",
        "batch_ingest_state",
        type_="unique",
    )
    op.drop_table("batch_ingest_state")
