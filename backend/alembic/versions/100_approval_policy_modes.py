"""Add three-mode approval policy and immutable request snapshots.

Revision ID: 100_approval_policy_modes
Revises: 099_self_override_reason_min_10
Create Date: 2026-07-27
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import ARRAY


revision = "100_approval_policy_modes"
down_revision = "099_self_override_reason_min_10"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "approval_gates",
        sa.Column(
            "decision_mode", sa.String(16), nullable=False,
            server_default="approval",
        ),
    )
    op.add_column(
        "approval_gates",
        sa.Column(
            "allow_self_override", sa.Boolean(), nullable=False,
            server_default=sa.true(),
        ),
    )
    op.add_column(
        "approval_gates",
        sa.Column(
            "expires_after_hours", sa.Integer(), nullable=False,
            server_default="168",
        ),
    )
    # Preserve the meaning of existing boolean overrides.
    op.execute(
        "UPDATE approval_gates SET decision_mode = "
        "CASE WHEN enabled THEN 'approval' ELSE 'direct' END"
    )
    op.create_check_constraint(
        "ck_approval_gate_decision_mode",
        "approval_gates",
        "decision_mode IN ('direct','notify','approval')",
    )
    op.create_check_constraint(
        "ck_approval_gate_expiry_hours",
        "approval_gates",
        "expires_after_hours BETWEEN 1 AND 720",
    )

    op.add_column(
        "approval_requests",
        sa.Column("gate_key", sa.String(64), nullable=True),
    )
    op.add_column(
        "approval_requests",
        sa.Column("decision_mode_snapshot", sa.String(16), nullable=True),
    )
    op.add_column(
        "approval_requests",
        sa.Column(
            "checker_roles_snapshot",
            ARRAY(sa.String(50)),
            nullable=True,
        ),
    )
    op.add_column(
        "approval_requests",
        sa.Column("allow_self_override_snapshot", sa.Boolean(), nullable=True),
    )
    op.create_check_constraint(
        "ck_approval_request_mode_snapshot",
        "approval_requests",
        "decision_mode_snapshot IS NULL OR "
        "decision_mode_snapshot IN ('direct','notify','approval')",
    )
    # Existing pending rows remain valid and get a finite review window.
    op.execute(
        "UPDATE approval_requests "
        "SET expires_at = created_at + INTERVAL '168 hours' "
        "WHERE status = 'pending' AND expires_at IS NULL"
    )

    matrix = sa.table(
        "subscription_matrix",
        sa.column("role_name", sa.String),
        sa.column("event_type", sa.String),
        sa.column("scope", sa.String),
        sa.column("enabled", sa.Boolean),
    )
    op.bulk_insert(matrix, [{
        "role_name": "admin",
        "event_type": "GOVERNANCE_CHANGE",
        "scope": "all",
        "enabled": True,
    }])


def downgrade() -> None:
    op.execute(
        "DELETE FROM subscription_matrix "
        "WHERE event_type = 'GOVERNANCE_CHANGE'"
    )
    op.drop_constraint(
        "ck_approval_request_mode_snapshot",
        "approval_requests",
        type_="check",
    )
    op.drop_column("approval_requests", "allow_self_override_snapshot")
    op.drop_column("approval_requests", "checker_roles_snapshot")
    op.drop_column("approval_requests", "decision_mode_snapshot")
    op.drop_column("approval_requests", "gate_key")
    op.drop_constraint(
        "ck_approval_gate_expiry_hours", "approval_gates", type_="check",
    )
    op.drop_constraint(
        "ck_approval_gate_decision_mode", "approval_gates", type_="check",
    )
    op.drop_column("approval_gates", "expires_after_hours")
    op.drop_column("approval_gates", "allow_self_override")
    op.drop_column("approval_gates", "decision_mode")
