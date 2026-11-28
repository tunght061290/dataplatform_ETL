"""Transform dynamic variables + per-schedule default params.

Revision ID: 094_transform_vars_params
Revises: 093_readiness_table_scope
Create Date: 2026-06-22

Bảng `transform_variables` lưu biến động dùng trong SQL transform (Jinja2 +
backwards-compat `@@VAR@@`). `transform_models.default_params` chứa override
mặc định khi schedule fire / không truyền params từ Run.

Thay thế hệ thống `DYNAMIC_SYSTEMVAR` cũ — render bằng Jinja2 sandbox, không
phải SQL formula tự dịch.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "094_transform_vars_params"
down_revision: Union[str, None] = "093_readiness_table_scope"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "transform_variables",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column("name", sa.String(128), nullable=False, unique=True),
        # value_type: 'string'|'number'|'date'|'expression'
        # 'expression' = value là Jinja expression (tham chiếu biến khác / dùng
        # built-ins như run_date / to_yyyymm). String/number/date = literal.
        sa.Column("value_type", sa.String(16), nullable=False),
        sa.Column("value", sa.Text, nullable=False),
        sa.Column("description", sa.Text, nullable=True),
        sa.Column(
            "scope",
            sa.String(16),
            nullable=False,
            server_default=sa.text("'global'"),
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("NOW()"),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("NOW()"),
        ),
        sa.Column(
            "updated_by", postgresql.UUID(as_uuid=True), nullable=True
        ),
        sa.CheckConstraint(
            "value_type IN ('string','number','date','expression')",
            name="ck_transform_variables_value_type",
        ),
        sa.CheckConstraint(
            "scope IN ('global','team')",
            name="ck_transform_variables_scope",
        ),
        sa.CheckConstraint(
            # Tên biến phải UPPER_SNAKE để khớp với cú pháp @@VAR@@ legacy +
            # convention SQL hằng số. Cũng giúp regex parser nhận dạng dễ.
            "name ~ '^[A-Z][A-Z0-9_]*$'",
            name="ck_transform_variables_name_fmt",
        ),
    )
    op.create_index(
        "idx_transform_variables_name", "transform_variables", ["name"], unique=True,
    )

    op.add_column(
        "transform_models",
        sa.Column(
            "default_params",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=True,
        ),
    )


def downgrade() -> None:
    op.drop_column("transform_models", "default_params")
    op.drop_index(
        "idx_transform_variables_name", table_name="transform_variables"
    )
    op.drop_table("transform_variables")
