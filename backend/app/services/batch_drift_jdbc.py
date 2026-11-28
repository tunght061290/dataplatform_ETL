"""JDBC-thin fallback for the batch schema guard's Oracle dictionary reads.

Some Oracle servers refuse the Instant Client 19 handshake the guard opens:
billing (11.2.0.4) answers ORA-28547, servers older than 12.1 answer DPY-3010.
The batch read itself goes through SeaTunnel's JDBC driver and works, and the
connection test and the catalog crawler already fall back to JDBC thin, but
the guard did not, so every run from such a source stopped before it started
(BILLING_FULLLOAD_DS66, 16/10/2026).

These functions ask the guard's dictionary questions through
``jdbc_oracle_op("query_multi")`` and hand back the shapes the python-oracledb
path builds. One call is one short-lived JVM, so each guard step stays a
single round trip.
"""
from __future__ import annotations

from dataclasses import replace
from datetime import datetime
from typing import Any, Iterator

from app.core.oracle_jdbc import is_version_incompatible, jdbc_oracle_op

# Oracle caps an IN list at 1000 literals; the oracledb path chunks at 900.
_IN_LIST_MAX = 900
# Spawning the JVM and logging in, on top of the queries themselves.
_JVM_OVERHEAD_SEC = 30


def needs_jdbc(exc: BaseException) -> bool:
    """True when python-oracledb cannot open this server at all."""
    return is_version_incompatible(str(exc))


def _lit(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _owner_chunks(
    pairs: list[tuple[str, str]],
) -> Iterator[tuple[str, list[str]]]:
    for owner in sorted({owner for owner, _ in pairs}):
        names = sorted({name for own, name in pairs if own == owner})
        for start in range(0, len(names), _IN_LIST_MAX):
            yield owner, names[start : start + _IN_LIST_MAX]


def _in_list(owner: str, names: list[str], name_column: str) -> str:
    return (
        f"owner={_lit(owner)} AND {name_column} IN "
        f"({', '.join(_lit(name) for name in names)})"
    )


def _int(value: Any) -> int | None:
    # jaydebeapi hands Oracle NUMBER back as a float.
    return None if value is None else int(float(value))


async def _query_multi(
    conn: Any, queries: list[dict[str, str]], timeout_ms: int
) -> dict[str, dict[str, Any]]:
    from app.core.security import decrypt_password

    per_query_sec = max(1, int(timeout_ms) // 1000)
    res = await jdbc_oracle_op(
        "query_multi",
        {
            "host": conn.host,
            "port": conn.port,
            "service": conn.database_name,
            "user": conn.username,
            "password": decrypt_password(conn.encrypted_password, conn.password_iv),
            "queries": queries,
            "timeout": per_query_sec,
        },
        timeout=per_query_sec * max(1, len(queries)) + _JVM_OVERHEAD_SEC,
    )
    return res.get("results", {})


def _rows(results: dict[str, dict[str, Any]], key: str) -> list[list[Any]]:
    entry = results.get(key) or {}
    if "error" in entry:
        raise RuntimeError(entry["error"])
    return entry.get("rows") or []


async def fetch_object_tokens(
    conn: Any, pairs: list[tuple[str, str]], timeout_ms: int, probe_timeout_ms: int
) -> dict[tuple[str, str], Any]:
    """ALL_OBJECTS identity of the selected tables/views, keyed (OWNER, NAME)."""
    from app.services.batch_drift_service import (
        _ORACLE_IDENTIFIER_RE,
        OracleObjectToken,
    )

    chunks = list(_owner_chunks(pairs))
    queries = [
        {
            "key": f"objects_{idx}",
            # TO_CHAR keeps Oracle's wall clock exactly as python-oracledb
            # returns it; the JDBC bridge would otherwise stringify the DATE.
            "sql": (
                "SELECT object_name, object_id, "
                "TO_CHAR(last_ddl_time, 'YYYY-MM-DD HH24:MI:SS'), status, "
                "object_type FROM all_objects "
                f"WHERE {_in_list(owner, names, 'object_name')} "
                "AND object_type IN ('TABLE', 'VIEW')"
            ),
        }
        for idx, (owner, names) in enumerate(chunks)
    ]
    results = await _query_multi(conn, queries, timeout_ms)
    tokens: dict[tuple[str, str], Any] = {}
    for idx, (owner, _names) in enumerate(chunks):
        for name, object_id, ddl_at, status, obj_type in _rows(results, f"objects_{idx}"):
            tokens[(owner, str(name))] = OracleObjectToken(
                object_id=int(float(object_id)),
                last_ddl_at=datetime.strptime(str(ddl_at), "%Y-%m-%d %H:%M:%S"),
                status=str(status or "").upper(),
                object_type=str(obj_type or "TABLE").upper(),
            )

    # A non-VALID view may only be stale; a parse revalidates it, the same
    # check `_probe_oracle_object` does with `cursor.parse` on the oracledb path.
    invalid = [pair for pair, token in tokens.items() if token.status != "VALID"]
    if not invalid:
        return tokens
    probes: list[dict[str, str]] = []
    for idx, (owner, name) in enumerate(invalid):
        if _ORACLE_IDENTIFIER_RE.fullmatch(owner) and _ORACLE_IDENTIFIER_RE.fullmatch(name):
            probes.append(
                {"key": f"probe_{idx}", "sql": f'SELECT * FROM "{owner}"."{name}" WHERE 1=0'}
            )
    probe_results = await _query_multi(conn, probes, probe_timeout_ms) if probes else {}
    for idx, (owner, name) in enumerate(invalid):
        entry = probe_results.get(f"probe_{idx}")
        if entry is None:
            error: str | None = f"Tên đối tượng không hợp lệ để kiểm tra: {owner}.{name}"
        else:
            error = (
                " | ".join(str(entry["error"]).strip().splitlines())[:300]
                if "error" in entry
                else None
            )
        tokens[(owner, name)] = replace(tokens[(owner, name)], probe_error=error)
    return tokens


async def fetch_columns(
    conn: Any,
    pairs: list[tuple[str, str]],
    *,
    include_partition_keys: bool,
    timeout_ms: int,
) -> dict[tuple[str, str], list[dict[str, Any]]]:
    """ALL_TAB_COLUMNS (and partition keys) in the guard's column shape."""
    from app.services.catalog_crawler import _ora_type

    chunks = list(_owner_chunks(pairs))
    queries = [
        {
            "key": f"columns_{idx}",
            "sql": (
                "SELECT table_name, column_name, data_type, data_length, "
                "data_precision, data_scale, nullable FROM all_tab_columns "
                f"WHERE {_in_list(owner, names, 'table_name')} "
                "ORDER BY table_name, column_id"
            ),
        }
        for idx, (owner, names) in enumerate(chunks)
    ]
    if include_partition_keys:
        queries += [
            {
                "key": f"partkeys_{idx}",
                "sql": (
                    "SELECT name, column_name FROM all_part_key_columns "
                    f"WHERE {_in_list(owner, names, 'name')} AND object_type='TABLE'"
                ),
            }
            for idx, (owner, names) in enumerate(chunks)
        ]
    results = await _query_multi(conn, queries, timeout_ms)

    keys: set[tuple[str, str, str]] = set()
    if include_partition_keys:
        for idx, (owner, _names) in enumerate(chunks):
            keys.update(
                (owner, str(table_name), str(column_name))
                for table_name, column_name in _rows(results, f"partkeys_{idx}")
            )
    by_table: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for idx, (owner, _names) in enumerate(chunks):
        for table_name, name, data_type, length, precision, scale, nullable in _rows(
            results, f"columns_{idx}"
        ):
            by_table.setdefault((owner, str(table_name)), []).append(
                {
                    "name": str(name),
                    "data_type": str(data_type),
                    "catalog_data_type": _ora_type(
                        data_type, _int(length), _int(precision), _int(scale)
                    ),
                    "is_nullable": nullable == "Y",
                    "is_partition_key": (owner, str(table_name), str(name)) in keys,
                }
            )
    return by_table
