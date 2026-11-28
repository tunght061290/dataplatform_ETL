"""T2.8 — Access History logger (table-level only).

Extracts table references from a SQL via sqlglot, persists one row in
`access_history` per query. Called from query_service.execute after the query
completes (success or failure).

Production target is to push these events through the Arq queue → ES per
docs/INFRA_01_REDIS_QUEUE_DESIGN.md. Dev fallback writes directly to PG
because the queue worker isn't always running. The function signature is the
same in both modes; switching is a config flip later.
"""
from __future__ import annotations

import uuid
from typing import Optional

import structlog
import sqlglot
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.compliance import AccessHistory

logger = structlog.get_logger(__name__)


def extract_table_fqns(sql: str) -> list[str]:
    """Best-effort extract of FROM / JOIN / INTO table refs via sqlglot.

    Returns deduped list of dotted identifiers. Non-parsable SQL or empty
    string returns [] (don't break the request path).
    """
    try:
        parsed = sqlglot.parse_one(sql, error_level=sqlglot.ErrorLevel.IGNORE)
    except Exception:  # pragma: no cover — sqlglot internal
        return []
    if parsed is None:
        return []

    tables: set[str] = set()
    for tbl in parsed.find_all(sqlglot.exp.Table):
        # Reconstruct dotted name: db.schema.table or schema.table or table
        parts = [
            tbl.args.get("catalog"),
            tbl.args.get("db"),
            tbl.args.get("this"),
        ]
        names = [p.name for p in parts if p is not None]
        if names:
            tables.add(".".join(names))
    return sorted(tables)


def detect_operation(sql: str) -> Optional[str]:
    """Return SELECT/INSERT/UPDATE/DELETE/DDL based on first statement type."""
    try:
        parsed = sqlglot.parse_one(sql, error_level=sqlglot.ErrorLevel.IGNORE)
    except Exception:
        return None
    if parsed is None:
        return None
    cls = parsed.__class__.__name__.upper()
    for op in ("SELECT", "INSERT", "UPDATE", "DELETE"):
        if op in cls:
            return op
    if cls.startswith("CREATE") or cls.startswith("DROP") or cls.startswith("ALTER"):
        return "DDL"
    return None


async def record_access(
    session: AsyncSession,
    *,
    query_id: Optional[uuid.UUID],
    user_id: Optional[uuid.UUID],
    sql: str,
) -> AccessHistory:
    """Persist 1 access_history row. Caller commits as part of its transaction."""
    fqns = extract_table_fqns(sql)
    op_kind = detect_operation(sql)
    row = AccessHistory(
        query_id=query_id,
        user_id=user_id,
        tables_accessed=fqns,
        operation=op_kind,
    )
    session.add(row)
    await session.flush()
    if fqns:
        logger.info(
            "access_recorded",
            tables=fqns,
            operation=op_kind,
            user_id=str(user_id) if user_id else None,
        )
    return row
