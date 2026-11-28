"""Seed subscription_matrix với 4 CDC alert event types — M3 (D-121).

Revision ID: 031_cdc_alert_matrix_seed
Revises: 030_dq_rule_dimension
Create Date: 2026-05-17

Background
----------
CDC M3 thêm 4 EventType vào `app/modules/notifications/schemas.py`:

- `CDC_LAG_WARNING`  — target_lag_ms > 5 min
- `CDC_LAG_ERROR`    — target_lag_ms > 30 min
- `CDC_PIPELINE_FAILED` — phase=failed
- `CDC_DRIFT_STALE`  — pending drift > 24 h

`subscription_matrix` table (M016) là source-of-truth cho cách
NotificationService dispatch alerts theo role. Migration này insert 12
matrix rows (3 roles × 4 events) với scope mặc định mirror các CDC pipeline
hiện hữu:

- admin → all (admin xem mọi pipeline)
- de    → own (chỉ pipeline mình tạo)
- viewer → off (lurker, không nhận noise)

Idempotent: dùng `ON CONFLICT DO NOTHING` để re-run không lỗi
unique constraint `(role_name, event_type)`.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op


revision: str = "031_cdc_alert_matrix_seed"
down_revision: Union[str, None] = "030_dq_rule_dimension"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


# (role_name, event_type, scope, enabled)
_NEW_ROWS = [
    # admin — see all CDC alerts
    ("admin", "CDC_LAG_WARNING", "all", True),
    ("admin", "CDC_LAG_ERROR", "all", True),
    ("admin", "CDC_PIPELINE_FAILED", "all", True),
    ("admin", "CDC_DRIFT_STALE", "all", True),
    # de — only their own pipelines
    ("de", "CDC_LAG_WARNING", "own", True),
    ("de", "CDC_LAG_ERROR", "own", True),
    ("de", "CDC_PIPELINE_FAILED", "own", True),
    ("de", "CDC_DRIFT_STALE", "own", True),
    # viewer — opt-in only (disabled by default to avoid noise)
    ("viewer", "CDC_LAG_WARNING", "all", False),
    ("viewer", "CDC_LAG_ERROR", "all", False),
    ("viewer", "CDC_PIPELINE_FAILED", "all", False),
    ("viewer", "CDC_DRIFT_STALE", "all", False),
]


def upgrade() -> None:
    # ON CONFLICT DO NOTHING — idempotent vs re-run.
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
                'CDC_LAG_WARNING', 'CDC_LAG_ERROR',
                'CDC_PIPELINE_FAILED', 'CDC_DRIFT_STALE'
            )
            """
        )
    )
