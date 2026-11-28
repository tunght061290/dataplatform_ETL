"""connections — thêm cột `extra JSONB` + cho phép NULL với host/port/username/password

Revision ID: 081_connection_extra
Revises: 080_cdc_kafka_job_b_id
Create Date: 2026-06-10

Background
----------
Wave kết nối phase này mở rộng `db_type` sang CSV/JSON file (local, S3/MinIO)
và REST API. Các loại này KHÔNG có khái niệm host/port/username/password kiểu
RDBMS:
  - file/local: chỉ có `path` + `format` + csv_options/json_options.
  - file/s3:    có `path` + format, dùng S3 credentials chia chung từ
                settings (MinIO platform-managed) — không cần user/password.
  - rest_api:   có `base_url` + `auth_kind` + `token`/credentials.

Để KHÔNG nhân đôi bảng (giữ FK pipelines.source_connection_id) ta:
  1. Thêm cột `extra JSONB NOT NULL DEFAULT '{}'` chứa config riêng theo type.
  2. Cho phép NULL với host/port/username/encrypted_password/password_iv (Pydantic
     vẫn enforce theo db_type — db chỉ cần relax). database_name đã default ''.
  3. Connection cũ (RDBMS) không đổi gì — defaults '{}' không phá vỡ runtime.

Encrypted secret cho rest_api token vẫn dùng `encrypted_password`/`password_iv`
(1 secret/connection). Pydantic discriminated schema sẽ map `extra.api.token`
→ encrypt vào cùng cặp cột → tận dụng AES-256-GCM sẵn có.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "081_connection_extra"
down_revision: Union[str, None] = "080_cdc_kafka_job_b_id"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "connections",
        sa.Column(
            "extra",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
    )
    # Cho phép NULL — không cần thiết với RDBMS connection cũ, nhưng cần thiết
    # với file/local + file/s3 + rest_api (BE Pydantic vẫn enforce per-type).
    with op.batch_alter_table("connections") as b:
        b.alter_column("host", existing_type=sa.String(length=255), nullable=True)
        b.alter_column("port", existing_type=sa.Integer(), nullable=True)
        b.alter_column("username", existing_type=sa.String(length=64), nullable=True)
        b.alter_column("encrypted_password", existing_type=sa.LargeBinary(), nullable=True)
        b.alter_column("password_iv", existing_type=sa.LargeBinary(), nullable=True)


def downgrade() -> None:
    # WARN: nếu đã có connection file/api với host=NULL thì downgrade FAIL —
    # phải xóa các row đó trước. Migration mới (no compat shim) là chấp nhận.
    with op.batch_alter_table("connections") as b:
        b.alter_column("password_iv", existing_type=sa.LargeBinary(), nullable=False)
        b.alter_column("encrypted_password", existing_type=sa.LargeBinary(), nullable=False)
        b.alter_column("username", existing_type=sa.String(length=64), nullable=False)
        b.alter_column("port", existing_type=sa.Integer(), nullable=False)
        b.alter_column("host", existing_type=sa.String(length=255), nullable=False)
    op.drop_column("connections", "extra")
