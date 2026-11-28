"""Oracle VIEW discovery for the source catalog (13/10/2026).

The Oracle crawler used to list TABLE objects only, so a view an operator can
SELECT (BSS ``QLSC.V_BC_SUCO_CSHT``) never reached the table picker. A
connection opts in with ``crawl_filter.include_views``; the crawl then lists
each schema's views next to its tables, incrementally like tables:

- a VALID view whose LAST_DDL_TIME matches the cache is only touched;
- a new or changed VALID view has its columns read from ALL_TAB_COLUMNS — no
  PK / partition / statistics queries, which a view has none of;
- an INVALID view keeps its cached row (Oracle invalidates dependent views on
  any dependency DDL and recompiles them on first use) but is never added
  while invalid: db60 alone carries 14,466 broken views.

Measured on BSS (9,083 views in the crawled schemas): listing one schema's
views 0.2 s, columns of all 2,537 CSS views 5.5 s, about three view DDL
changes a day. A view query that fails leaves the schema uncompleted, so the
crawl never deletes cache rows it could not confirm.
"""
from __future__ import annotations

from datetime import datetime
from typing import Any, Iterable

from app.models.connection import Connection

VIEW = "VIEW"
# One view query is a few seconds; the cap only stops a pathological
# dictionary plan from holding the schema's crawl for the table-sized 30 min.
VIEW_CALL_TIMEOUT_MS = 300_000
_IN_CHUNK = 900  # Oracle IN-list limit is 1000


def include_views(conn: Connection) -> bool:
    return conn.db_type == "oracle" and bool(
        (conn.crawl_filter or {}).get("include_views")
    )


def plan_views(
    schema: str,
    rows: Iterable[tuple[str, datetime | None, Any, str | None]],
    ddl_cache_for_schema: dict[str, datetime | None],
) -> tuple[list[dict], list[dict]]:
    """Split one schema's views into (to_fetch, to_touch).

    ``rows``: (view_name, last_ddl_at as UTC-aware datetime, object_id,
    status). ``ddl_cache_for_schema`` maps every cached name of the schema
    to its baseline DDL time (None = no baseline).
    """
    to_fetch: list[dict] = []
    to_touch: list[dict] = []
    for name, ddl_at, object_id, status in rows:
        status = str(status or "").upper()
        rec = view_record(schema, name, ddl_at, object_id, status)
        if status != "VALID":
            if name in ddl_cache_for_schema:
                # Columns stay as cached; a NULL baseline makes the first
                # crawl after recompilation read them again.
                rec["last_ddl_at"] = None
                to_touch.append(rec)
            continue
        cached = ddl_cache_for_schema.get(name)
        if cached is not None and ddl_at is not None and cached == ddl_at:
            to_touch.append(rec)
        else:
            to_fetch.append(rec)
    return to_fetch, to_touch


def view_record(
    schema: str, name: str, ddl_at: datetime | None, object_id: Any, status: str,
) -> dict:
    return {
        "schema_name": schema,
        "table_name": name,
        "object_type": VIEW,
        # A view has no optimizer row count; NULL reads "unknown", 0 would
        # read "empty" to the planner and the picker.
        "row_count_est": None,
        "size_bytes_est": None,
        "last_ddl_at": ddl_at,
        "source_object_id": int(object_id) if object_id is not None else None,
        "source_object_status": status or None,
    }


def assemble_view_records(to_fetch: list[dict], col_rows: Iterable[tuple]) -> list[dict]:
    """Attach ALL_TAB_COLUMNS rows (owner, view, column, type, length,
    precision, scale, nullable, column_id) to their views.

    A view that returned no column (privilege anomaly) is left out rather than
    cached empty; the next crawl tries again.
    """
    from app.services.catalog_crawler import _ora_type

    cols: dict[str, list[dict]] = {}
    for _owner, view, name, dtype, length, prec, scale, nullable, _pos in col_rows:
        cols.setdefault(view, []).append({
            "name": name,
            "data_type": _ora_type(dtype, length, prec, scale),
            "nullable": nullable == "Y",
            "is_primary_key": False,
            "is_indexed": False,
            "is_partition_key": False,
            "index_health": "unknown",
        })
    out = []
    for rec in to_fetch:
        columns = cols.get(rec["table_name"])
        if columns:
            out.append({
                **rec,
                "columns": columns,
                # Probed: a view is never partitioned. Recording that keeps
                # the cache's DDL baseline usable (see get_ddl_map).
                "oracle_partition_metadata_loaded": True,
                "partition_strategy": "",
                "partition_count": 0,
            })
    return out


def views_list_sql(owner_filter: str, sys_in: str, grant_clause: str) -> str:
    return (
        "SELECT o.owner, o.object_name, o.last_ddl_time, o.object_id, o.status "
        "FROM all_objects o "
        f"WHERE o.object_type = 'VIEW' AND {owner_filter} "
        f"AND o.owner NOT IN ({sys_in}){grant_clause}"
    )


def view_columns_sql(schema_literal: str, in_clause: str) -> str:
    return (
        "SELECT owner, table_name, column_name, data_type, data_length, "
        "data_precision, data_scale, nullable, column_id "
        "FROM all_tab_columns "
        f"WHERE owner = {schema_literal} AND table_name IN {in_clause} "
        "ORDER BY table_name, column_id"
    )


def fetch_oracle_schema_views(
    db,
    schema: str,
    grant_enabled: bool,
    sys_in: str,
    ddl_cache_for_schema: dict[str, datetime | None],
) -> tuple[list[dict], list[dict]]:
    """SYNC: (full_records, touch_records) for one schema's views."""
    from app.services.catalog_crawler import _ora_dt_to_utc, _oracle_grant_clause

    previous_timeout = db.call_timeout
    db.call_timeout = VIEW_CALL_TIMEOUT_MS
    cur = db.cursor()
    try:
        cur.execute(
            views_list_sql(
                "o.owner = :s", sys_in,
                _oracle_grant_clause(grant_enabled, "o.owner", "o.object_name"),
            ),
            {"s": schema},
        )
        rows = [
            (name, _ora_dt_to_utc(ddl), oid, status)
            for _owner, name, ddl, oid, status in cur.fetchall()
        ]
        to_fetch, to_touch = plan_views(schema, rows, ddl_cache_for_schema)
        names = [r["table_name"] for r in to_fetch]
        col_rows: list[tuple] = []
        for start in range(0, len(names), _IN_CHUNK):
            chunk = names[start:start + _IN_CHUNK]
            binds: dict[str, Any] = {"s": schema}
            binds.update({f"v{i}": n for i, n in enumerate(chunk)})
            in_clause = "(" + ", ".join(f":v{i}" for i in range(len(chunk))) + ")"
            cur.execute(view_columns_sql(":s", in_clause), binds)
            col_rows.extend(cur.fetchall())
        return assemble_view_records(to_fetch, col_rows), to_touch
    finally:
        try:
            cur.close()
        finally:
            db.call_timeout = previous_timeout
