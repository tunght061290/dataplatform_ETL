"""Connection: persist last test latency for at-a-glance health column.

Revision ID: 039_connection_test_latency
Revises: 038_dq_rule_assets
Create Date: 2026-05-18

Background
----------
Previously `last_test_latency_ms` was returned only in the immediate
`/connections/{id}/test` response and lost as soon as the toast dismissed.
Operators triaging "is this source slow today?" had to re-test manually.

Storing it next to `last_test_status` lets the list view surface a "47ms"
chip beside the green badge — same pattern as Fivetran / Airbyte source
list. Field is nullable: untested connections and failed-without-timing
runs (e.g. immediate driver error) legitimately have no value.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op


revision: str = "039_connection_test_latency"
down_revision: Union[str, None] = "038_dq_rule_assets"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "connections",
        sa.Column("last_test_latency_ms", sa.Integer(), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("connections", "last_test_latency_ms")
