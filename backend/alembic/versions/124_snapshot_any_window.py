"""Accept any delivery time HHMM for a snapshot, not only 12:00 and 23:00.

A pipeline could already declare any delivery hours (`expected_windows`), but
the registry's CHECK constraint — and the observation API — accepted only
'1200' and '2300', the first source's two deliveries, so a source delivering
at 08:00 could never record its snapshot (2026-12-03).
"""
from __future__ import annotations

from alembic import op

revision = "124_snapshot_any_window"
down_revision = "123_drop_llm_settings"
branch_labels = None
depends_on = None

_HHMM = "snapshot_window ~ '^([01][0-9]|2[0-3])[0-5][0-9]$'"


def upgrade() -> None:
    op.drop_constraint("ck_snapshot_window", "snapshot_instances", type_="check")
    op.create_check_constraint("ck_snapshot_window", "snapshot_instances", _HHMM)


def downgrade() -> None:
    # Rows recorded at other hours would violate the old constraint; refuse
    # rather than delete them.
    op.drop_constraint("ck_snapshot_window", "snapshot_instances", type_="check")
    op.create_check_constraint(
        "ck_snapshot_window", "snapshot_instances", "snapshot_window IN ('1200','2300')"
    )
