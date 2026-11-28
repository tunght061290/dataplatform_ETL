"""Wave A maker-checker — audit/queue hardening (audit pass 3).

Revision ID: 066_approval_audit_hardening
Revises: 065_approval_applied_flag
Create Date: 2026-05-25

Two unrelated-but-bundled audit findings shipped together to keep the
migration count low:

BE-P0-1 — `audit_logs.resource_id = String(255)` but
          `approval_requests.entity_id = String(512)`. A long OM 4-part
          FQN (StarRocks `external_catalog.lakehouse.silver.<name>`
          easily hits this) raises StringDataRightTruncation INSIDE the
          approve() transaction, AFTER the OM PATCH already executed.
          Net effect: OM mutated, approval row rolled back to 'pending',
          next admin re-approves → double-PATCH + audit trail loss.
          Fix: widen resource_id to match approval scope (512). Same for
          resource_name even though the input schemas cap at 512 — keeps
          the two columns symmetric and avoids the same trap for any
          future caller passing untrimmed labels.

BE-P1-5 — No uniqueness on (entity_type, entity_id, change_type)
          while status='pending'. Two operators racing on the same
          table description can both enqueue; both approve = silent
          last-writer-wins overwrite. Partial unique index prevents
          dup enqueue at the DB layer; the service-layer 409 message
          surfaces it to the maker.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op


revision: str = "066_approval_audit_hardening"
down_revision: Union[str, None] = "065_approval_applied_flag"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # ── BE-P0-1: widen audit_logs.resource_id (and resource_name for symmetry).
    # ALTER TYPE on Postgres VARCHAR is a metadata-only operation when the
    # new length >= old length, so this is fast even on large tables.
    op.alter_column(
        "audit_logs", "resource_id",
        existing_type=sa.String(length=255),
        type_=sa.String(length=512),
        existing_nullable=True,
    )
    # resource_name already 512 today per app/modules/audit/models.py; the
    # alter_column is a no-op idempotent guard for older deployments that
    # might have been on a stale schema.
    op.alter_column(
        "audit_logs", "resource_name",
        existing_type=sa.String(length=512),
        type_=sa.String(length=512),
        existing_nullable=True,
    )

    # ── BE-P1-5: partial unique idx so duplicate pending rows for the same
    # (entity, change_type) can't pile up. Approved/rejected rows are NOT
    # constrained — replay scenarios + history retention require multiple
    # resolved rows per entity over time.
    op.create_index(
        "ux_approval_pending_entity_change",
        "approval_requests",
        ["entity_type", "entity_id", "change_type"],
        unique=True,
        postgresql_where=sa.text("status = 'pending'"),
    )


def downgrade() -> None:
    op.drop_index(
        "ux_approval_pending_entity_change",
        table_name="approval_requests",
    )
    # Narrowing String(512) → String(255) requires a CAST + truncation
    # check; if any existing row exceeds 255, the migration fails. Caller
    # must clean up first.
    op.alter_column(
        "audit_logs", "resource_id",
        existing_type=sa.String(length=512),
        type_=sa.String(length=255),
        existing_nullable=True,
    )
    op.alter_column(
        "audit_logs", "resource_name",
        existing_type=sa.String(length=512),
        type_=sa.String(length=512),
        existing_nullable=True,
    )
