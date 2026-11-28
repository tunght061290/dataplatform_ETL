"""system_settings + LDAP support on users — Sprint G3 (2026-05-15)

Revision ID: 019_settings_sso
Revises: 018_permissions
Create Date: 2026-05-15

- Tạo bảng system_settings (section, key) → JSONB value.
- Thêm users.auth_source, users.ldap_dn, users.last_login_at (idempotent guards).
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql


revision: str = "019_settings_sso"
down_revision: Union[str, None] = "018_permissions"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "system_settings",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True,
                  server_default=sa.text("gen_random_uuid()")),
        sa.Column("section", sa.String(64), nullable=False),
        sa.Column("key", sa.String(128), nullable=False),
        sa.Column("value", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("is_secret", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("description", sa.Text(), nullable=True),
        sa.Column("updated_by", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True),
                  server_default=sa.text("now()"), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True),
                  server_default=sa.text("now()"), nullable=False),
        sa.UniqueConstraint("section", "key", name="uq_system_settings_section_key"),
    )
    op.create_index("ix_system_settings_section", "system_settings", ["section"])

    # users — auth_source ('local' | 'ldap'), ldap_dn, last_login_at.
    op.execute(
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS auth_source VARCHAR(16) "
        "NOT NULL DEFAULT 'local'"
    )
    op.execute(
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS ldap_dn VARCHAR(512) NULL"
    )
    # users.last_login_at may already exist (M1). Use IF NOT EXISTS to stay safe.
    op.execute(
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS last_login_at TIMESTAMPTZ NULL"
    )

    # Seed minimal branding defaults so /public/branding never returns empty.
    op.execute("""
        INSERT INTO system_settings (section, key, value, is_secret, description)
        VALUES
          ('branding', 'app_name', '"Data Platform"'::jsonb, false, 'Tên hiển thị'),
          ('branding', 'logo_url', 'null'::jsonb, false, 'URL logo'),
          ('branding', 'favicon_url', 'null'::jsonb, false, 'URL favicon'),
          ('branding', 'primary_color', '"#0ea5e9"'::jsonb, false, 'Màu chủ đạo')
        ON CONFLICT (section, key) DO NOTHING
    """)


def downgrade() -> None:
    op.execute("ALTER TABLE users DROP COLUMN IF EXISTS ldap_dn")
    op.execute("ALTER TABLE users DROP COLUMN IF EXISTS auth_source")
    op.drop_index("ix_system_settings_section", table_name="system_settings")
    op.drop_table("system_settings")
