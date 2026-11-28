"""Make pipelines.source_connection_id FK explicit ON DELETE RESTRICT.

Revision ID: 043_pipeline_connection_ondelete_restrict
Revises: 042_connection_slug
Create Date: 2026-05-19

Background — Module 3 audit P0-1
--------------------------------
FK `pipelines.source_connection_id → connections.id` was declared without
an explicit `ondelete=`, which defaults to RESTRICT/NO ACTION in PostgreSQL.
That defaults are fine *in principle* — but at the API surface, ON DELETE
RESTRICT bubbles up as `IntegrityError 500 — internal_error` with a
generic toast, instead of a 409 Conflict with a VI-friendly message
("Không thể xóa — còn N pipeline đang dùng connection này").

Audit findings:
- `connection_service.delete()` had a stale Phase-2.1 TODO claiming
  pipelines table didn't exist yet — true at Phase 2.1, false now.
- FE AlertDialog ignored `pipelines_count` field.

This migration drops the implicit default constraint and re-creates it
with explicit `ondelete='RESTRICT'`. Pairs with service-layer count
check that raises ConflictException before the FK fires.

NHNN/banks: cascade-delete pipelines on connection delete would be
catastrophic (silent orchestration loss). RESTRICT is the only safe
default for this relationship.
"""
from alembic import op

# revision identifiers, used by Alembic.
revision = "043_pipeline_connection_ondelete_restrict"
down_revision = "042_connection_slug"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # PG creates the constraint name `pipelines_source_connection_id_fkey`
    # automatically when no name is supplied. Drop + recreate with explicit
    # RESTRICT semantics.
    op.drop_constraint(
        "pipelines_source_connection_id_fkey",
        "pipelines",
        type_="foreignkey",
    )
    op.create_foreign_key(
        "pipelines_source_connection_id_fkey",
        "pipelines",
        "connections",
        ["source_connection_id"],
        ["id"],
        ondelete="RESTRICT",
    )


def downgrade() -> None:
    op.drop_constraint(
        "pipelines_source_connection_id_fkey",
        "pipelines",
        type_="foreignkey",
    )
    op.create_foreign_key(
        "pipelines_source_connection_id_fkey",
        "pipelines",
        "connections",
        ["source_connection_id"],
        ["id"],
    )
