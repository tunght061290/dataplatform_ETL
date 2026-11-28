"""masking_policies — thêm cột `preset_params` cho preset tham số hóa

Revision ID: 087_mask_preset_params
Revises: 086_numeric_profile
Create Date: 2026-06-11

Background
----------
Masking trước nay chỉ có 5 preset cứng (full/partial_phone/partial_email/
partial_cccd/partial_account). Nghiệp vụ ngân hàng cần che các trường không
nằm trong 5 mẫu (số thẻ ATM, CIF, IBAN, mã hợp đồng...) → thêm 4 preset
tham số hóa: keep_first_n / keep_last_n (params {"n": 4}), constant
(params {"value": "[ĐÃ ẨN]"}), hash_sha256 (không params).

`preset_params` JSONB NULL = preset cũ không tham số; engine đọc qua
`mask_expression(col, preset, params)`.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision: str = "087_mask_preset_params"
down_revision: Union[str, None] = "086_numeric_profile"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "masking_policies",
        sa.Column("preset_params", JSONB(), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("masking_policies", "preset_params")
