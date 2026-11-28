"""Seed subscription_matrix với 2 Reconciliation event types — I5 v1.1.

Revision ID: 050_reconciliation_alert_matrix_seed
Revises: 049_reconciliation_log
Create Date: 2026-05-19

Background
----------
I5 (Ingest Reconciliation v1.1) thêm 2 EventType vào
`app/modules/notifications/schemas.py`:

- `RECONCILIATION_UNMATCH` — count_source ≠ count_dest beyond tolerance
- `RECONCILIATION_ERROR`   — recon query failed (source DB down, etc.)

`subscription_matrix` là source-of-truth cho NotificationService.dispatch
fan-out theo role. Migration này insert 6 rows (3 roles × 2 events):

- admin → all (admin xem mọi pipeline)
- de    → own (chỉ pipeline mình tạo)
- viewer → off (lurker, opt-in)

Idempotent qua `ON CONFLICT (role_name, event_type) DO NOTHING`.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op


revision: str = "050_reconciliation_alert_matrix_seed"
down_revision: Union[str, None] = "049_reconciliation_log"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


# (role_name, event_type, scope, enabled)
_NEW_ROWS = [
    # admin — see all reconciliation events
    ("admin", "RECONCILIATION_UNMATCH", "all", True),
    ("admin", "RECONCILIATION_ERROR", "all", True),
    # de — only own pipelines
    ("de", "RECONCILIATION_UNMATCH", "own", True),
    ("de", "RECONCILIATION_ERROR", "own", True),
    # viewer — opt-in (off by default, low signal:noise for them)
    ("viewer", "RECONCILIATION_UNMATCH", "all", False),
    ("viewer", "RECONCILIATION_ERROR", "all", False),
]


def upgrade() -> None:
    conn = op.get_bind()
    for role, event, scope, enabled in _NEW_ROWS:
        conn.execute(
            sa.text(
                """
                INSERT INTO subscription_matrix
                    (id, role_name, event_type, scope, enabled,
                     updated_by, updated_at)
                VALUES
                    (gen_random_uuid(), :role, :event, :scope, :enabled,
                     NULL, now())
                ON CONFLICT (role_name, event_type) DO NOTHING
                """
            ),
            {"role": role, "event": event, "scope": scope, "enabled": enabled},
        )


def downgrade() -> None:
    conn = op.get_bind()
    conn.execute(
        sa.text(
            """
            DELETE FROM subscription_matrix
            WHERE event_type IN (
                'RECONCILIATION_UNMATCH', 'RECONCILIATION_ERROR'
            )
            """
        )
    )
