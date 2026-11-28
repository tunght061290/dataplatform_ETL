"""Enforce compatibility and checker-list integrity for approval gates.

Revision ID: 101_approval_gate_integrity
Revises: 100_approval_policy_modes
Create Date: 2026-07-27
"""

from alembic import op


revision = "101_approval_gate_integrity"
down_revision = "100_approval_policy_modes"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_check_constraint(
        "ck_approval_gate_enabled_mode_sync",
        "approval_gates",
        "enabled = (decision_mode = 'approval')",
    )
    op.create_check_constraint(
        "ck_approval_gate_checker_roles_nonempty",
        "approval_gates",
        "cardinality(checker_roles) > 0",
    )


def downgrade() -> None:
    op.drop_constraint(
        "ck_approval_gate_checker_roles_nonempty",
        "approval_gates",
        type_="check",
    )
    op.drop_constraint(
        "ck_approval_gate_enabled_mode_sync",
        "approval_gates",
        type_="check",
    )
