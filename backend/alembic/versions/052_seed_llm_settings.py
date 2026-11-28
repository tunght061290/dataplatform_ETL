"""Seed system_settings.llm.* rows so Settings → AI tab has visible fields.

Revision ID: 052_seed_llm_settings
Revises: 051_transform_engine_field
Create Date: 2026-05-20

Background
----------
Gemini AI sidebar previously required the operator to edit `.env` and
restart `app-api`. Settings → AI tab now lets admins paste the API key
through the UI; this migration seeds the 3 expected rows so a fresh
`GET /api/v1/settings/llm` returns visible empty fields (provider/model/api_key)
instead of `{}` — without that, the FE form would have no keys to PATCH.

Idempotent: `ON CONFLICT (section, key) DO NOTHING` guards re-runs.
`api_key` is left empty intentionally; admin fills it in via UI.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op


revision: str = "052_seed_llm_settings"
down_revision: Union[str, None] = "051_transform_engine_field"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


# (key, value_json, is_secret)
_ROWS = [
    ("provider", '"gemini"', False),
    ("model", '"gemini-2.5-flash"', False),
    ("api_key", '""', True),
]


def upgrade() -> None:
    for key, value_json, is_secret in _ROWS:
        op.execute(
            sa.text(
                """
                INSERT INTO system_settings (id, section, key, value, is_secret, created_at, updated_at)
                VALUES (gen_random_uuid(), 'llm', :key, CAST(:val AS JSONB), :is_secret, NOW(), NOW())
                ON CONFLICT (section, key) DO NOTHING
                """
            ).bindparams(key=key, val=value_json, is_secret=is_secret)
        )


def downgrade() -> None:
    # Wipe seeded keys — admin-supplied api_key is also dropped intentionally
    # (downgrade is a "remove this feature" operation).
    op.execute(
        sa.text(
            "DELETE FROM system_settings WHERE section = 'llm' "
            "AND key IN ('provider', 'model', 'api_key')"
        )
    )
