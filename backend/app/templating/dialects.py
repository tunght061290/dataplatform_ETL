"""SQL dialect names accepted by the template renderer (sqlglot spelling)."""
from __future__ import annotations

import sqlglot

DIALECT_ALIASES = {"postgresql": "postgres", "sqlserver": "tsql", "sql_server": "tsql"}
# SQLGlot's PRQL frontend is not a SQL dialect a source speaks.
SOURCE_DIALECTS = tuple(sorted(set(sqlglot.Dialect.classes) - {"", "prql"}))


def normalize_dialect(value: str) -> str:
    value = DIALECT_ALIASES.get(value.lower(), value.lower())
    if value not in SOURCE_DIALECTS:
        raise ValueError(f"Dialect chưa được hỗ trợ: {value}")
    return value
