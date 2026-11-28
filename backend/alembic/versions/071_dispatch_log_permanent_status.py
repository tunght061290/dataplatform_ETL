"""Notification dispatch_log — allow `failed_permanent` status (P0 #6 backfill).

Revision ID: 071_dispatch_log_permanent_status
Revises: 070_policies
Create Date: 2026-05-26

Background
----------
P0 #6 (silent-failure bulletproofing bundle 2026-05-25) introduced a
`PermanentDispatchError` classifier in `notifications/service.py` and
sets `log.status = 'failed_permanent'` to distinguish permanent (auth,
blocked, malformed) failures from transient ones. The DB CHECK
constraint `ck_dispatch_log_status` was added by migration 016 with
only `('pending', 'success', 'failed')` and was never widened — every
permanent-error dispatch attempt now raises a CHECK violation that
rolls back the surrounding transaction.

Live impact (2026-05-26): the reconciliation sensor caught a
notification path on a recon UNMATCH alert with an SMTP permanent
auth error → CheckViolationError → entire sensor tick rolled back,
no `reconciliation_log` rows persisted, FE tab silently empty.

Fix
---
Drop + recreate the CHECK with `failed_permanent` added. Column is
`String(20)` so width already covers it (`failed_permanent` = 16).
"""
from typing import Sequence, Union

from alembic import op


revision: str = "071_dispatch_log_permanent_status"
down_revision: Union[str, None] = "070_policies"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.drop_constraint(
        "ck_dispatch_log_status",
        "notification_dispatch_log",
        type_="check",
    )
    op.create_check_constraint(
        "ck_dispatch_log_status",
        "notification_dispatch_log",
        "status IN ('pending', 'success', 'failed', 'failed_permanent')",
    )


def downgrade() -> None:
    # Demote any failed_permanent rows back to failed before narrowing
    # so the downgrade doesn't violate its own new constraint.
    op.execute(
        "UPDATE notification_dispatch_log SET status = 'failed' "
        "WHERE status = 'failed_permanent'"
    )
    op.drop_constraint(
        "ck_dispatch_log_status",
        "notification_dispatch_log",
        type_="check",
    )
    op.create_check_constraint(
        "ck_dispatch_log_status",
        "notification_dispatch_log",
        "status IN ('pending', 'success', 'failed')",
    )
