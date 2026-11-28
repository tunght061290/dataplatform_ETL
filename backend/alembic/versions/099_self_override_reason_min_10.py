"""Lower self-override reason floor from 30 to 10 characters.

Revision ID: 099_self_override_reason_min_10
Revises: 098_mwf_last_certified
Create Date: 2026-07-27
"""

from alembic import op


revision = "099_self_override_reason_min_10"
down_revision = "098_mwf_last_certified"
branch_labels = None
depends_on = None


_CONSTRAINT = "ck_approval_self_override_reason"
_TABLE = "approval_requests"


def upgrade() -> None:
    op.drop_constraint(_CONSTRAINT, _TABLE, type_="check")
    op.create_check_constraint(
        _CONSTRAINT,
        _TABLE,
        "(self_approved = false) OR "
        "(self_approved = true AND override_reason IS NOT NULL "
        "AND char_length(override_reason) >= 10)",
    )


def downgrade() -> None:
    op.drop_constraint(_CONSTRAINT, _TABLE, type_="check")
    op.create_check_constraint(
        _CONSTRAINT,
        _TABLE,
        "(self_approved = false) OR "
        "(self_approved = true AND override_reason IS NOT NULL "
        "AND char_length(override_reason) >= 30)",
    )
