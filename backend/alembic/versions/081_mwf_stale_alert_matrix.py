"""Data Gov W4 — seed subscription matrix cho cảnh báo workflow kẹt.

Revision ID: 081_mwf_stale_alert_matrix
Revises: 080_metadata_access_request
Create Date: 2026-06-10

Event METADATA_WORKFLOW_STALE: schedule daily phát hiện workflow chuẩn hoá
metadata không hoạt động quá WORKFLOW_STALE_DAYS → notify steward của bước
đang chờ (scope=own, event.owner_user_id = steward id). Admin nhận tất cả.
Seed DB-first theo bài học dispatcher: matrix thiếu row = không gửi gì cả.
"""
from typing import Sequence, Union

from alembic import op


revision: str = "081_mwf_stale_alert_matrix"
down_revision: Union[str, None] = "080_metadata_access_request"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_EVENT = "METADATA_WORKFLOW_STALE"
_SEED_ROWS = [
    ("admin", _EVENT, "all", True),
    ("data_steward", _EVENT, "own", True),
    ("system_owner", _EVENT, "own", True),
    ("business_steward", _EVENT, "own", True),
    ("data_owner", _EVENT, "own", True),
    ("de", _EVENT, "own", True),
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
    op.execute(f"DELETE FROM subscription_matrix WHERE event_type = '{_EVENT}'")
