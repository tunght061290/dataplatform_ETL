"""Trigram (GIN) indices on audit_logs for ILIKE search.

Revision ID: 045_audit_logs_trgm
Revises: 044_runs_status_started_idx
Create Date: 2026-05-19

Background — Module 10 audit P1-9
---------------------------------
`backend/app/modules/audit/service.py:71-119` runs ILIKE on four columns
when the operator types into the AuditLogPage search box:
  - `message`
  - `username`
  - `resource_name`
  - `http_path`

Migration 041 added pg_trgm GIN on the `users` table columns but did NOT
cover `audit_logs`. With audit_logs accumulating at ~50k rows/day in a
banking deployment, ILIKE seq-scans against the search box will start
costing seconds within weeks of go-live.

Adds GIN trigram indices on the four search columns. pg_trgm extension
was already enabled by 041; we only re-assert via `IF NOT EXISTS` so
the migration is idempotent.

Rollback drops the indices but leaves the extension installed (matches
041's policy — other modules rely on it).
"""
from typing import Sequence, Union

from alembic import op


revision: str = "045_audit_logs_trgm"
down_revision: Union[str, None] = "044_runs_status_started_idx"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


_TRGM_INDICES: list[tuple[str, str, str]] = [
    ("audit_logs", "message", "ix_audit_logs_message_trgm"),
    ("audit_logs", "username", "ix_audit_logs_username_trgm"),
    ("audit_logs", "resource_name", "ix_audit_logs_resource_name_trgm"),
    ("audit_logs", "http_path", "ix_audit_logs_http_path_trgm"),
]


def upgrade() -> None:
    op.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm")
    for table, column, idx in _TRGM_INDICES:
        op.execute(
            f"CREATE INDEX IF NOT EXISTS {idx} ON {table} "
            f"USING gin ({column} gin_trgm_ops)"
        )


def downgrade() -> None:
    for _table, _column, idx in _TRGM_INDICES:
        op.execute(f"DROP INDEX IF EXISTS {idx}")
    # Leave pg_trgm installed — other migrations (041, future) rely on it.
