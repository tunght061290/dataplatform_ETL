"""AI Copilot feedback table — T2.2 follow-up (thumbs up/down).

Revision ID: 027_ai_feedback_table
Revises: 026_cdc_pipelines
Create Date: 2026-05-17

Captures user rating (up/down) on each AI Copilot response. Stores both
the natural-language request + the LLM output for offline quality analysis
+ future fine-tuning datasets.
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID


revision: str = "027_ai_feedback_table"
down_revision: Union[str, None] = "026_cdc_pipelines"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "ai_feedback",
        sa.Column(
            "id",
            UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("uuid_generate_v4()"),
        ),
        sa.Column(
            "user_id",
            UUID(as_uuid=True),
            sa.ForeignKey("users.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("rating", sa.String(8), nullable=False),
        sa.Column("request_text", sa.Text, nullable=False),
        sa.Column("response_text", sa.Text, nullable=False),
        sa.Column("provider", sa.String(32), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
    )
    op.create_check_constraint(
        "ck_ai_feedback_rating",
        "ai_feedback",
        "rating IN ('up','down')",
    )
    op.create_index(
        "idx_ai_feedback_user_created",
        "ai_feedback",
        ["user_id", "created_at"],
    )


def downgrade() -> None:
    op.drop_index("idx_ai_feedback_user_created", table_name="ai_feedback")
    op.drop_constraint("ck_ai_feedback_rating", "ai_feedback", type_="check")
    op.drop_table("ai_feedback")
