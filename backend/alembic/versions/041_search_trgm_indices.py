"""Search trigram (GIN) indices for ILIKE pattern matching.

Revision ID: 041_search_trgm_indices
Revises: 040_transform_auto_trigger
Create Date: 2026-05-18

Background
----------
2026-05-18 Search Audit (BE-4): `_search_pipelines`, `_search_connections`,
`_search_transforms`, `_search_saved_queries`, `_search_users` in
`backend/app/modules/search/service.py` use `ILIKE '%q%'` against the
name/description columns. Without trigram indices PG falls back to seq
scans — fine at <1k rows, but a bank with 10k+ pipelines/users will see
Cmd+K palette latency climb above the debounce window (250ms) and pile up
on the global search endpoint.

Adds `pg_trgm` extension + GIN indices on every name/description column
the search service queries. Index is `gin_trgm_ops` so the planner can
use it for `ILIKE '%substr%'` (the standard btree LIKE pattern-ops index
only helps with prefix `q%`, which is not what we use).

Rollback
--------
Drop indices + extension. Extension only dropped if no other DB uses it
(safe to leave installed).
"""
from typing import Sequence, Union

from alembic import op


revision: str = "041_search_trgm_indices"
down_revision: Union[str, None] = "040_transform_auto_trigger"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


# (table, column, index_name) — kept in one list so upgrade/downgrade stay in sync.
_TRGM_INDICES: list[tuple[str, str, str]] = [
    ("pipelines", "name", "ix_pipelines_name_trgm"),
    ("connections", "name", "ix_connections_name_trgm"),
    ("transform_models", "model_name", "ix_transform_models_name_trgm"),
    ("saved_queries", "name", "ix_saved_queries_name_trgm"),
    ("saved_queries", "description", "ix_saved_queries_desc_trgm"),
    ("users", "username", "ix_users_username_trgm"),
    ("users", "email", "ix_users_email_trgm"),
    ("users", "full_name", "ix_users_full_name_trgm"),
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
    # Leave pg_trgm installed — other modules may rely on it later.
