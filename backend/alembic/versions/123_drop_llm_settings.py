"""Delete the stored LLM settings (provider, model, base URL, encrypted key).

No feature calls an LLM any more and the settings screen and test endpoint
are gone, so the rows — including an encrypted API key — only kept a secret
around for nothing (2026-12-02). Downgrade cannot restore a deleted secret;
the admin re-enters it if the feature ever returns.
"""
from __future__ import annotations

from alembic import op

revision = "123_drop_llm_settings"
down_revision = "122_drop_abac_organizations"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("DELETE FROM system_settings WHERE section = 'llm'")


def downgrade() -> None:
    pass
