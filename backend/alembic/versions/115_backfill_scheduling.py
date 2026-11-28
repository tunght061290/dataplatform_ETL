"""Reload campaigns wait for their turn on the source instead of failing.

A campaign part used to be queued as soon as the previous one finished; on a
busy source it waited up to 90 minutes and then failed, pausing the campaign,
and nothing kept it out of the nightly window. The 225 history reloads of
27-29/09/2026 therefore ran from an external script that held one queue per
connection and never started between 00:00 and 07:30.

`policy` holds when a campaign's parts may start (quiet window, minutes to
yield to a due schedule on the same connection); `wait_reason` /
`waiting_since` say why the next part has not started yet.

Revision ID: 115_backfill_scheduling
Revises: 114_reconciliation_evidence
Create Date: 2026-10-01
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql


revision: str = "115_backfill_scheduling"
down_revision: Union[str, None] = "114_reconciliation_evidence"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column("batch_backfills", sa.Column("policy", postgresql.JSONB(), nullable=True))
    op.add_column("batch_backfills", sa.Column("wait_reason", sa.String(500), nullable=True))
    op.add_column(
        "batch_backfills",
        sa.Column("waiting_since", sa.DateTime(timezone=True), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("batch_backfills", "waiting_since")
    op.drop_column("batch_backfills", "wait_reason")
    op.drop_column("batch_backfills", "policy")
