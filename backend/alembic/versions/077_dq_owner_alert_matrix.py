"""DQ_OWNER_ALERT matrix seed — Proposal 003 W5 (2026-05-28)

Revision ID: 077_dq_owner_alert_matrix
Revises: 076_partial_retry
Create Date: 2026-05-28

Wave 1 Governance Metadata Propagation — W5 DQ failure notify asset owner.
Adds DQ_OWNER_ALERT event_type to the subscription_matrix.

Default policy:
- admin: scope=all, enabled=True (admin oversight of owner-scoped alerts)
- de:    scope=own, enabled=True (DE often owns data assets)
- da:    scope=own, enabled=True (DA may own marts)
- viewer: scope=all, enabled=False (opt-in only)

Owner-level opt-out is via the existing notification_subscriptions
watch/mute mechanism (resource_type='table', resource_id={fqn}), NOT a
new per-event-type preference.
"""
from typing import Sequence, Union

from alembic import op


revision: str = "077_dq_owner_alert_matrix"
down_revision: Union[str, None] = "076_partial_retry"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


_SEED_ROWS = [
    ("admin", "DQ_OWNER_ALERT", "all", True),
    ("de", "DQ_OWNER_ALERT", "own", True),
    ("da", "DQ_OWNER_ALERT", "own", True),
    ("viewer", "DQ_OWNER_ALERT", "all", False),
]


def upgrade() -> None:
    for role, event_type, scope, enabled in _SEED_ROWS:
        op.execute(
            f"""
            INSERT INTO subscription_matrix (role_name, event_type, scope, enabled)
            VALUES ('{role}', '{event_type}', '{scope}', {enabled})
            ON CONFLICT (role_name, event_type) DO NOTHING
            """
        )


def downgrade() -> None:
    op.execute(
        "DELETE FROM subscription_matrix WHERE event_type = 'DQ_OWNER_ALERT'"
    )
