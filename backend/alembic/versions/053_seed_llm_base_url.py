"""Seed system_settings.llm.base_url for multi-provider support.

Revision ID: 053_seed_llm_base_url
Revises: 052_seed_llm_settings
Create Date: 2026-05-20

Background
----------
Multi-provider AI (Gemini / Groq / Ollama / OpenAI) lands; admin có thể
override `base_url` qua UI (đặc biệt quan trọng cho Ollama self-host khi
URL khác `http://ollama:11434/v1`).

`""` empty default = "use provider's hardcoded default" trong
`gemini_client._resolve()`. Idempotent qua ON CONFLICT.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op


revision: str = "053_seed_llm_base_url"
down_revision: Union[str, None] = "052_seed_llm_settings"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.execute(
        sa.text(
            """
            INSERT INTO system_settings (id, section, key, value, is_secret, created_at, updated_at)
            VALUES (gen_random_uuid(), 'llm', 'base_url', CAST('""' AS JSONB), false, NOW(), NOW())
            ON CONFLICT (section, key) DO NOTHING
            """
        )
    )


def downgrade() -> None:
    op.execute(
        sa.text("DELETE FROM system_settings WHERE section = 'llm' AND key = 'base_url'")
    )
