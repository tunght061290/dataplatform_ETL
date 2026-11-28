"""Seed 3 NHNN-aligned MaskingPolicy + 4 PolicyTagBinding (2026-05-17).

Revision ID: 036_seed_nhnn_masking_policies
Revises: 035_transform_incremental
Create Date: 2026-05-17

Background
----------
Phase 4 NHNN compliance prep. Bank sales demo cần 3 policy mặc định + tag
binding sẵn để tester chỉ cần tag column là auto-mask:

- "NHNN — Mask SĐT"     → preset partial_phone   → tag PII.PHONE
- "NHNN — Mask CCCD"    → preset partial_cccd    → tag PII.CCCD / PII.ID
- "NHNN — Mask STK"     → preset partial_account → tag PII.ACCOUNT

Bypass roles mặc định = admin + de (data engineer xem raw để debug).

Idempotent: ON CONFLICT (name) DO NOTHING cho policies + UNIQUE constraint
(policy_id, tag_fqn) cho bindings — re-run an toàn.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op


revision: str = "036_seed_nhnn_masking_policies"
down_revision: Union[str, None] = "035_transform_incremental"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


# (name, preset, description)
_POLICIES = [
    (
        "NHNN — Mask SĐT",
        "partial_phone",
        "Mask số điện thoại theo NHNN TT09: giữ 3 số cuối.",
    ),
    (
        "NHNN — Mask CCCD",
        "partial_cccd",
        "Mask CCCD/CMND theo NHNN TT09: giữ 4 số cuối.",
    ),
    (
        "NHNN — Mask STK",
        "partial_account",
        "Mask số tài khoản theo NHNN TT09: giữ 4 số cuối.",
    ),
]

# (policy_name, tag_fqn) — PII.ID là alias phổ biến trong OM taxonomy.
_BINDINGS = [
    ("NHNN — Mask SĐT", "PII.PHONE"),
    ("NHNN — Mask CCCD", "PII.CCCD"),
    ("NHNN — Mask CCCD", "PII.ID"),
    ("NHNN — Mask STK", "PII.ACCOUNT"),
]


def upgrade() -> None:
    conn = op.get_bind()

    # Policies — bypass_roles mặc định = {admin, de} (đã có server_default
    # nhưng pass tường minh cho rõ ý đồ).
    for name, preset, description in _POLICIES:
        conn.execute(
            sa.text(
                """
                INSERT INTO masking_policies
                    (id, name, description, preset, bypass_roles,
                     created_at, updated_at)
                VALUES
                    (gen_random_uuid(), :name, :description, :preset,
                     ARRAY['admin','de']::varchar[], now(), now())
                ON CONFLICT (name) DO NOTHING
                """
            ),
            {"name": name, "description": description, "preset": preset},
        )

    # Bindings — phải lookup policy_id theo name vì gen_random_uuid() trên.
    for policy_name, tag_fqn in _BINDINGS:
        conn.execute(
            sa.text(
                """
                INSERT INTO policy_tag_bindings
                    (id, policy_id, tag_fqn, created_at)
                SELECT gen_random_uuid(), p.id, :tag_fqn, now()
                FROM masking_policies p
                WHERE p.name = :policy_name
                ON CONFLICT (policy_id, tag_fqn) DO NOTHING
                """
            ),
            {"policy_name": policy_name, "tag_fqn": tag_fqn},
        )


def downgrade() -> None:
    conn = op.get_bind()
    # Cascade — xoá policy là binding tự xoá theo FK ON DELETE CASCADE.
    conn.execute(
        sa.text(
            """
            DELETE FROM masking_policies
            WHERE name IN ('NHNN — Mask SĐT', 'NHNN — Mask CCCD', 'NHNN — Mask STK')
            """
        )
    )
