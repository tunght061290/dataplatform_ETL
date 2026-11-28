"""Approval requests — applied flag for replay UX.

Revision ID: 065_approval_applied_flag
Revises: 064_approval_requests
Create Date: 2026-05-25

Background
----------
Audit B4 (2026-05-25) — Wave A shipped without a column to track whether
the post-approval applier (OM PATCH) actually succeeded. The information
was only in audit_logs metadata, making it hard to surface "approved but
side-effect failed" rows in the UI for replay.

Adds:
  - applied        bool   — null=not-yet-applied, true=success, false=failed
  - applied_error  text   — populated when applied=false for ops triage

Backfill: existing approved rows are set to applied=null so admin sees
them as "unknown" rather than wrongly green. The UI replay button only
shows for applied IS NOT TRUE so they're still actionable.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op


revision: str = "065_approval_applied_flag"
down_revision: Union[str, None] = "064_approval_requests"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "approval_requests",
        sa.Column("applied", sa.Boolean, nullable=True),
    )
    op.add_column(
        "approval_requests",
        sa.Column("applied_error", sa.Text, nullable=True),
    )
    # Partial index for the "needs replay" admin view — approved rows
    # where the applier failed or hasn't run. Keeps the query cheap even
    # when the table grows.
    op.create_index(
        "ix_approval_needs_replay",
        "approval_requests",
        ["resolved_at"],
        postgresql_where=sa.text(
            "status = 'approved' AND (applied IS NULL OR applied = false)"
        ),
    )


def downgrade() -> None:
    op.drop_index("ix_approval_needs_replay", table_name="approval_requests")
    op.drop_column("approval_requests", "applied_error")
    op.drop_column("approval_requests", "applied")
