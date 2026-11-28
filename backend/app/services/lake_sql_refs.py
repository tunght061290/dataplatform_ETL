"""Spell lake table references the way StarRocks resolves them.

SQL Workspace lets a user type the short ``<namespace>.<table>`` (the name the
UI shows). StarRocks' current catalog is ``default_catalog``; every ingest
namespace lives in the external Iceberg catalog, so the short name is
expanded to ``<STARROCKS_ICEBERG_CATALOG>.<namespace>.<table>`` before the
query runs.
"""
from __future__ import annotations

import re

import sqlglot
from sqlglot import exp


def expand_short_iceberg_refs(sql: str, dialect: str = "starrocks") -> str:
    """Expand ``<ingest_namespace>.<table>`` → ``<iceberg catalog>.<ns>.<table>``.

    The catalog name is read from ``settings.STARROCKS_ICEBERG_CATALOG``
    (default ``iceberg_catalog``). References that already carry a catalog,
    and names outside the ingest namespaces, are left as written.
    """
    from app.core.lake_namespaces import ingest_namespaces, is_ingest_namespace

    lowered = (sql or "").lower()
    if not sql or not any(f"{ns.lower()}." in lowered for ns in ingest_namespaces()):
        return sql
    try:
        tree = sqlglot.parse_one(sql, dialect=dialect)
    except Exception:
        return sql
    from app.core.config import settings as _s
    sr_cat = _s.STARROCKS_ICEBERG_CATALOG or "iceberg_catalog"
    targets: set[str] = set()
    for tbl in tree.find_all(exp.Table):
        if not tbl.catalog and tbl.db and is_ingest_namespace(tbl.db) and tbl.name:
            targets.add(f"{tbl.db}.{tbl.name}")
    out = sql
    for full in targets:
        out = re.sub(
            r"(?<![\w.])" + re.escape(full) + r"\b",
            f"{sr_cat}.{full}",
            out,
        )
    return out
