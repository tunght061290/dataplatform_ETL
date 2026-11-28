"""Widen notifications.resource_id from VARCHAR(255) to VARCHAR(512).

Revision ID: 103_notifications_resource_id_widen
Revises: 102_batch_ingest_state_and_publish_lock
Create Date: 2026-08-14

Full 4-part Iceberg FQN with deep table names (e.g. external_catalog.
lakehouse.silver.<128-char-name>) exceeds 255 chars and trips
StringDataRightTruncationError on notification emit, which rolls back
the audit session and masks the real event that fired.
"""

import sqlalchemy as sa
from alembic import op


revision = "103_notifications_resource_id_widen"
down_revision = "102_batch_ingest_state_and_publish_lock"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.alter_column(
        "notifications",
        "resource_id",
        existing_type=sa.String(255),
        type_=sa.String(512),
        existing_nullable=True,
    )


def downgrade() -> None:
    # Truncate any oversize row before shrinking — otherwise ALTER fails.
    op.execute(
        "UPDATE notifications SET resource_id = LEFT(resource_id, 255) "
        "WHERE octet_length(resource_id) > 255"
    )
    op.alter_column(
        "notifications",
        "resource_id",
        existing_type=sa.String(512),
        type_=sa.String(255),
        existing_nullable=True,
    )
