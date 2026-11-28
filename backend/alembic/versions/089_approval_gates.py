"""Maker-checker per-function gates + status 'cancelled' + GOVERNANCE_GRANT seed

Revision ID: 089_approval_gates
Revises: 088_runs_heartbeat
Create Date: 2026-06-12

Background
----------
Maker-checker (Wave A) hiện hard-wire 3 change_type metadata; các mutation
quyền dữ liệu/masking đi thẳng. Gói 2026-06-12 nối thêm 6 change_type và —
theo mô hình Flexcube Auto-Authorization / T24 NO.OF.AUTH — cho admin BẬT/TẮT
từng cổng duyệt trên UI (bảng `approval_gates`), kèm `checker_roles` cấu hình
ai được duyệt per chức năng (mặc định admin).

Thêm:
1. Bảng `approval_gates` — runtime config, đổi là ăn ngay (cache TTL 15s),
   không cần restart như FEATURE_* env flags.
2. `approval_requests.status` nhận thêm 'cancelled' (maker tự rút yêu cầu).
3. Seed subscription_matrix: event GOVERNANCE_GRANT (tier-vàng "làm ngay +
   notify": gán persona / cấp permission) cho role admin scope=all.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import ARRAY, UUID

revision: str = "089_approval_gates"
down_revision: Union[str, None] = "088_runs_heartbeat"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "approval_gates",
        sa.Column("gate_key", sa.String(64), primary_key=True),
        sa.Column("enabled", sa.Boolean, nullable=False),
        sa.Column(
            "checker_roles",
            ARRAY(sa.String(50)),
            nullable=False,
            server_default="{admin}",
        ),
        sa.Column(
            "updated_by",
            UUID(as_uuid=True),
            sa.ForeignKey("users.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
    )

    # status 'cancelled' — maker rút yêu cầu đang pending.
    op.drop_constraint("ck_approval_status", "approval_requests", type_="check")
    op.create_check_constraint(
        "ck_approval_status",
        "approval_requests",
        "status IN ('pending','approved','rejected','expired','cancelled')",
    )
    op.drop_constraint(
        "ck_approval_resolve_consistency", "approval_requests", type_="check"
    )
    op.create_check_constraint(
        "ck_approval_resolve_consistency",
        "approval_requests",
        "(status = 'pending' AND reviewer_id IS NULL AND resolved_at IS NULL) "
        "OR (status IN ('approved','rejected','expired','cancelled') "
        "AND resolved_at IS NOT NULL)",
    )

    # GOVERNANCE_GRANT — notify admin khi có cấp quyền tier-vàng (detective).
    matrix = sa.table(
        "subscription_matrix",
        sa.column("role_name", sa.String),
        sa.column("event_type", sa.String),
        sa.column("scope", sa.String),
        sa.column("enabled", sa.Boolean),
    )
    op.bulk_insert(matrix, [
        {"role_name": "admin", "event_type": "GOVERNANCE_GRANT",
         "scope": "all", "enabled": True},
    ])


def downgrade() -> None:
    op.execute(
        "DELETE FROM subscription_matrix WHERE event_type = 'GOVERNANCE_GRANT'"
    )
    op.drop_constraint(
        "ck_approval_resolve_consistency", "approval_requests", type_="check"
    )
    op.create_check_constraint(
        "ck_approval_resolve_consistency",
        "approval_requests",
        "(status = 'pending' AND reviewer_id IS NULL AND resolved_at IS NULL) "
        "OR (status IN ('approved','rejected','expired') AND resolved_at IS NOT NULL)",
    )
    op.drop_constraint("ck_approval_status", "approval_requests", type_="check")
    op.create_check_constraint(
        "ck_approval_status",
        "approval_requests",
        "status IN ('pending','approved','rejected','expired')",
    )
    op.drop_table("approval_gates")
