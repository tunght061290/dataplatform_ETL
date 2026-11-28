"""Index health for the Oracle tables a batch pipeline reads (13/10/2026).

The batch read planner splits a table across readers on an index only when
the crawl verified, within 24 h, that the index is usable (no UNUSABLE
partition — a split on one turns every reader's MIN/MAX into a full scan).
The crawl used to verify every index of the database each night: one
database-wide scan of ALL_IND_PARTITIONS/ALL_IND_SUBPARTITIONS (≈3 M
subpartitions on BSS; 16–24 min cold, the bulk of a 36 min–4 h SS crawl)
plus an index query per schema (BCSS 135 s warm).

Only tables read by a pipeline need it (BSS: 41 on the lake, 34 on SS), so
the crawl now asks for exactly those, and a table that joins a pipeline gets
checked when the pipeline is saved or run — bounded, and on failure the run
keeps the old safe fallback (no index split). Measured on BSS, warm:
first-column indexes of the 41 tables 9.4 s; UNUSABLE check of their 127
partitioned indexes 7.6 s with one early-exit query per index (one IN-list
query over the same indexes took 92 s — it reads every subpartition).
"""
from __future__ import annotations

import asyncio
from collections.abc import Iterable
from datetime import datetime, timezone
from typing import Any

import structlog
from sqlalchemy import select, tuple_

from app.models.catalog import SourceTableCache
from app.repositories.catalog_repository import SourceTableCacheRepository

logger = structlog.get_logger()

_IN_CHUNK = 900
# Crawl-side budget per query; the on-demand paths set their own wall time.
CRAWL_CALL_TIMEOUT_MS = 300_000


def _first_column_indexes_sql(n: int) -> str:
    names = ", ".join(f":t{i}" for i in range(n))
    return (
        "SELECT ic.table_owner, ic.table_name, ic.column_name, i.owner, i.index_name, "
        "i.partitioned, NVL(p.subpartitioning_type, 'NONE') "
        "FROM all_ind_columns ic "
        "JOIN all_indexes i ON i.owner = ic.index_owner AND i.index_name = ic.index_name "
        "LEFT JOIN all_part_indexes p ON p.owner = i.owner AND p.index_name = i.index_name "
        f"WHERE ic.table_owner = :s AND ic.table_name IN ({names}) "
        "AND ic.column_position = 1 AND i.status IN ('VALID', 'N/A') "
        "AND i.visibility = 'VISIBLE' AND i.index_type = 'NORMAL'"
    )


def probe_usable_indexes(
    db, pairs: Iterable[tuple[str, str]],
) -> dict[tuple[str, str], list[str]]:
    """SYNC: {(schema, table): first columns of its usable indexes}.

    Every pair asked is in the result; an empty list means "verified: no
    usable index". A composite-partitioned index keeps its status on the
    subpartitions (partition level reads N/A), a simple one on the partitions.
    """
    wanted: dict[str, set[str]] = {}
    for schema, table in pairs:
        if schema and table:
            wanted.setdefault(schema, set()).add(table)
    result: dict[tuple[str, str], list[str]] = {
        (s, t): [] for s, tables in wanted.items() for t in tables
    }
    found: list[tuple] = []
    cur = db.cursor()
    try:
        for schema, tables in wanted.items():
            names = sorted(tables)
            for start in range(0, len(names), _IN_CHUNK):
                chunk = names[start:start + _IN_CHUNK]
                binds: dict[str, Any] = {"s": schema}
                binds.update({f"t{i}": n for i, n in enumerate(chunk)})
                cur.execute(_first_column_indexes_sql(len(chunk)), binds)
                found.extend(cur.fetchall())
        unusable: set[tuple[str, str]] = set()
        checked: set[tuple[str, str]] = set()
        for _o, _t, _c, idx_owner, idx_name, partitioned, sub in found:
            key = (idx_owner, idx_name)
            if partitioned != "YES" or key in checked:
                continue
            checked.add(key)
            view = "all_ind_subpartitions" if sub != "NONE" else "all_ind_partitions"
            # ROWNUM = 1 stops at the first broken (sub)partition.
            cur.execute(
                f"SELECT 1 FROM {view} WHERE index_owner = :o AND index_name = :n "
                "AND status = 'UNUSABLE' AND ROWNUM = 1",
                {"o": idx_owner, "n": idx_name},
            )
            if cur.fetchone() is not None:
                unusable.add(key)
    finally:
        cur.close()
    for owner, table, column, idx_owner, idx_name, _p, _s in found:
        cols = result.setdefault((owner, table), [])
        if (idx_owner, idx_name) not in unusable and column not in cols:
            cols.append(column)
    return result


def index_rows_for_schema(db, schema: str, tables: Iterable[str]) -> list[tuple[str, str, str]]:
    """Crawler shape: [(table_owner, table_name, column)] of usable indexes."""
    probed = probe_usable_indexes(db, [(schema, t) for t in tables])
    return [(s, t, c) for (s, t), cols in probed.items() for c in cols]


def _verified(columns: list[dict] | None) -> bool:
    return bool(columns) and all(c.get("index_health") == "verified" for c in columns)


async def ensure_index_health(
    session,
    conn,
    pairs: Iterable[tuple[str | None, str]],
    cols_map: dict[tuple[str, str], list[dict]] | None = None,
    *,
    never_verified_only: bool = False,
    budget_sec: int = 20,
) -> int:
    """Verify index health now for tables that lack it; returns tables done.

    With `cols_map` (save/run codegen, after `_checked_columns`), a table is
    stale when its columns are not verified within 24 h, and the fresh flags
    are written into `cols_map` as well as the cache. With
    `never_verified_only` (wizard), only tables the crawl has never verified
    are probed — stale-but-verified flags are good enough to explain a plan.
    Views are skipped: they have no index. Any failure leaves things as they
    were, which the read planner treats as "no index split".
    """
    if conn.db_type != "oracle":
        return 0
    keys = {(s or "", t) for s, t in pairs if t}
    if not keys:
        return 0
    rows = (await session.execute(
        select(SourceTableCache.schema_name, SourceTableCache.table_name,
               SourceTableCache.object_type, SourceTableCache.columns)
        .where(SourceTableCache.connection_id == conn.id,
               tuple_(SourceTableCache.schema_name, SourceTableCache.table_name).in_(keys))
    )).all()
    cached = {(s, t): (ot, cols) for s, t, ot, cols in rows}
    targets = []
    for key in sorted(keys):
        if not key[0]:
            continue
        object_type, cols = cached.get(key, ("TABLE", None))
        if object_type == "VIEW":
            continue
        if cols_map is not None:
            if key in cols_map and not _verified(cols_map[key]):
                targets.append(key)
        elif never_verified_only:
            if cols and not any(c.get("index_health") == "verified" for c in cols):
                targets.append(key)
    if not targets:
        return 0

    def _probe():
        from app.services.catalog_crawler import _oracle_open_db

        db = _oracle_open_db(conn)
        try:
            db.call_timeout = budget_sec * 1000
            return probe_usable_indexes(db, targets)
        finally:
            db.close()

    try:
        probed = await asyncio.wait_for(asyncio.to_thread(_probe), timeout=budget_sec + 5)
    except Exception as exc:  # noqa: BLE001 — unknown health is the safe fallback
        logger.warning("index_health_on_demand_failed", connection_id=str(conn.id),
                       tables=len(targets), error=str(exc)[:300])
        return 0
    checked = datetime.now(timezone.utc).isoformat()
    refresh = {
        key: {"index_columns": cols, "index_health": "verified", "index_checked_at": checked}
        for key, cols in probed.items()
    }
    await SourceTableCacheRepository(session).apply_index_health(conn.id, refresh)
    if cols_map is not None:
        for key, info in refresh.items():
            indexed = set(info["index_columns"])
            for col in cols_map.get(key, []):
                col.update(is_indexed=col.get("name") in indexed,
                           index_health="verified", index_checked_at=checked)
    logger.info("index_health_on_demand", connection_id=str(conn.id), tables=len(refresh))
    return len(refresh)
