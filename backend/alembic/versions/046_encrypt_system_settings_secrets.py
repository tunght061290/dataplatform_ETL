"""Encrypt SMTP/LDAP/Telegram/LLM secrets in system_settings at rest.

Revision ID: 046_encrypt_settings_secrets
Revises: 045_audit_logs_trgm
Create Date: 2026-05-19

Background — Module 10 deep re-audit P0-1
-----------------------------------------
`system_settings.value` (JSONB) historically stored secret values in
plaintext for these four keys::

  smtp.password
  telegram.bot_token
  ldap.bind_password
  llm.api_key

NHNN TT09 §6.3 requires credentials to be encrypted at rest. The service
layer (`backend/app/modules/settings/service.py`) now wraps writes through
`encrypt_secret_str()` (AES-256-GCM, envelope prefix `enc:v1:`) and reads
through `decrypt_secret_str()`.

This migration backfills existing rows from prior deployments by reading
the plaintext JSONB string, wrapping it with the same envelope, and writing
it back. Idempotent — already-enveloped rows (prefix match) are skipped, so
re-running the migration after a partial run is safe.

Rollback decrypts back to plaintext using the same AES key. This is
destructive only in the sense that downgrade should be paired with a key
rotation if the rollback is being done because the key was compromised.
"""
from __future__ import annotations

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

from app.core.security import (
    ENC_PREFIX,
    decrypt_secret_str,
    encrypt_secret_str,
    is_encrypted_secret,
)


revision: str = "046_encrypt_settings_secrets"
down_revision: Union[str, None] = "045_audit_logs_trgm"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


# (section, key) pairs that must be encrypted at rest — keep in sync with
# `backend/app/modules/settings/service.py:_SECRET_KEYS`.
_SECRET_PAIRS: list[tuple[str, str]] = [
    ("smtp", "password"),
    ("telegram", "bot_token"),
    ("ldap", "bind_password"),
    ("llm", "api_key"),
]


def upgrade() -> None:
    bind = op.get_bind()
    for section, key in _SECRET_PAIRS:
        rows = bind.execute(
            sa.text(
                "SELECT id, value FROM system_settings "
                "WHERE section = :s AND key = :k"
            ),
            {"s": section, "k": key},
        ).fetchall()
        for row_id, value in rows:
            # JSONB → already python (str, list, dict). Only str secrets are
            # encrypted; everything else is left alone (config drift safety).
            if not isinstance(value, str) or not value:
                continue
            if is_encrypted_secret(value):
                continue
            enveloped = encrypt_secret_str(value)
            bind.execute(
                sa.text(
                    "UPDATE system_settings SET value = to_jsonb(:v::text) "
                    "WHERE id = :id"
                ),
                {"v": enveloped, "id": row_id},
            )


def downgrade() -> None:
    bind = op.get_bind()
    for section, key in _SECRET_PAIRS:
        rows = bind.execute(
            sa.text(
                "SELECT id, value FROM system_settings "
                "WHERE section = :s AND key = :k"
            ),
            {"s": section, "k": key},
        ).fetchall()
        for row_id, value in rows:
            if not isinstance(value, str) or not value.startswith(ENC_PREFIX):
                continue
            plain = decrypt_secret_str(value)
            bind.execute(
                sa.text(
                    "UPDATE system_settings SET value = to_jsonb(:v::text) "
                    "WHERE id = :id"
                ),
                {"v": plain, "id": row_id},
            )
