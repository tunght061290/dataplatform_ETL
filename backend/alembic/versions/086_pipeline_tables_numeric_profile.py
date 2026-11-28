"""pipeline_tables — thêm cột `numeric_profile` cho derived decimal type

Revision ID: 086_numeric_profile
Revises: 085_last_ddl_at
Create Date: 2026-06-11

Background
----------
Oracle bare NUMBER (không khai precision) có domain rộng hơn mọi DECIMAL
Iceberg (38 digit). Fix cũ hardcode CAST NUMBER(38,6) → key 33 chữ số tràn
ORA-01438 (run b4c38dcd chết sau 2h13'). Không tồn tại MỘT hằng (p,s) đúng
cho mọi cột — phải đo data thật per-column.

`numeric_profile` lưu kết quả profile per-column cho codegen:
  {"columns": {"COL": {"p": 38, "s": 0, "origin": "stats|probe|sink|default",
                       "int_digits": 33}},
   "checked_at": "<iso>"}

- origin=stats : suy từ all_tab_col_statistics HIGH/LOW (dictionary, 0 scan)
- origin=probe : MAX(ABS(col)) trực tiếp (bảng thiếu stats, timeout-bounded)
- origin=sink  : khoá theo schema decimal của bảng Iceberg sink đang tồn tại
                 (backward compat — pipeline cũ giữ nguyên kiểu, guard bảo vệ)
- origin=default: không đo được → (38,6) legacy, guard chặn trước khi ghi

NULL = chưa profile (trigger kế tiếp sẽ tự tính — fully automatic).
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB


revision: str = "086_numeric_profile"
down_revision: Union[str, None] = "085_last_ddl_at"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "pipeline_tables",
        sa.Column("numeric_profile", JSONB, nullable=True),
    )


def downgrade() -> None:
    op.drop_column("pipeline_tables", "numeric_profile")
