"""Durable retype swaps on the lake: an intent before the renames, a settle after.

`_numeric_heal.retype_lake_table` puts a retyped copy in place of a serving
table with two catalog renames: ``T → T__old_x`` then ``T__std_x → T``. A
rename can commit while its reply is lost, and a process can die between the
two. Either way the serving name may be missing while the original data sits
in the old table and the verified copy in the side table (13/10 audit F09).

So, as on SingleStore, the swap is recorded before it starts and settled from
the catalog's own state, never from the exception that interrupted it:

* identities, not names: each table's ``table_uuid`` is recorded, so a table
  someone else created under one of the names is never mistaken for ours;
* the original, the copy and the old table are never dropped while the
  outcome is unknown;
* a per-table advisory lock keeps two swaps — or a swap and its settle, or
  the in-run heal and the migration script — off the same table.

Intents live in ``batch_publish_intents`` with ``retype_*`` phases. Those are
outside the WAP publish's phases, its healer and its one-open-intent index,
so a retype never looks like a staging branch (and a run's own WAP intent on
the table does not block its retype).
"""
from __future__ import annotations

import asyncio
import json
from typing import Any, Optional

import asyncpg
import structlog

from orchestration.assets._pipeline_run_db import asyncpg_dsn

logger = structlog.get_logger(__name__)

OPEN = ("retype_pending", "retype_moved")
STUCK = "retype_stuck"
DONE = "retype_done"
UNDONE = "retype_undone"


class RetypeLockBusy(RuntimeError):
    """Another process is retyping (or settling) this table right now."""


def _lock_key(namespace: str, table: str) -> str:
    return f"lake-retype:{namespace.casefold()}.{table.casefold()}"


async def lock(namespace: str, table: str) -> asyncpg.Connection:
    """Hold the table's retype lock until the returned connection is closed.

    A session lock: a process that dies drops its connection and the lock
    with it, so the healer can settle what it left.
    """
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        got = await conn.fetchval(
            "SELECT pg_try_advisory_lock(hashtextextended($1, 0))", _lock_key(namespace, table),
        )
    except BaseException:
        await conn.close()
        raise
    if not got:
        await conn.close()
        raise RetypeLockBusy(f"{namespace}.{table} đang được đổi kiểu bởi tiến trình khác")
    return conn


async def open_intent(
    *, namespace: str, table: str, side: str, old: str, detail: dict[str, Any],
    run_id: Optional[str] = None,
) -> str:
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        return str(await conn.fetchval(
            """
            INSERT INTO batch_publish_intents (
                run_id, database_name, base_table, candidate_table, backup_table,
                candidate_version, phase, detail
            ) VALUES ($1::uuid, $2, $3, $4, $5, 1, 'retype_pending', $6::jsonb)
            RETURNING id
            """,
            run_id, namespace, table, side, old,
            json.dumps({"kind": "retype", **detail}, default=str),
        ))
    finally:
        await conn.close()


async def set_phase(intent_id: str, phase: str, **detail: Any) -> None:
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        await conn.execute(
            """
            UPDATE batch_publish_intents
            SET phase = $2::varchar, detail = detail || $3::jsonb, updated_at = now(),
                resolved_at = CASE WHEN $2::varchar IN ('retype_done', 'retype_undone')
                                   THEN now() ELSE resolved_at END
            WHERE id = $1::uuid
            """,
            intent_id, phase, json.dumps(detail, default=str),
        )
    finally:
        await conn.close()


def _identity(cat: Any, namespace: str, name: str) -> tuple[Optional[str], Optional[int]]:
    """(table_uuid, current snapshot id) of a table, or (None, None) if absent."""
    from pyiceberg.exceptions import NoSuchTableError

    try:
        tbl = cat.load_table((namespace, name))
    except NoSuchTableError:
        return None, None
    snapshot = tbl.current_snapshot()
    return str(tbl.metadata.table_uuid), (snapshot.snapshot_id if snapshot is not None else None)


def _drop_if(cat: Any, namespace: str, name: str, uuid: Optional[str]) -> bool:
    """Drop ``name`` only if it is still the table recorded as ``uuid``."""
    if uuid is None or _identity(cat, namespace, name)[0] != uuid:
        return False
    cat.drop_table((namespace, name))
    return True


def settle_in_catalog(intent: dict[str, Any]) -> tuple[str, dict[str, Any]]:
    """Finish or undo a swap from what the catalog holds now. Never raises
    for a state it does not recognise: that is `retype_stuck`, left as is."""
    from app.integrations.iceberg_client import get_iceberg_catalog

    cat = get_iceberg_catalog()
    detail = intent["detail"]
    namespace, table = intent["database_name"], intent["base_table"]
    side, old = intent["candidate_table"], intent["backup_table"]
    original, copy = detail["original_uuid"], detail["side_uuid"]
    copied_from = detail.get("source_snapshot_id")
    keep_old = bool(detail.get("keep_old"))

    serving, _ = _identity(cat, namespace, table)
    held, held_snapshot = _identity(cat, namespace, old)
    staged, _ = _identity(cat, namespace, side)
    state = {"serving": serving, "old": held, "side": staged}
    # Rows that reached the original after it was copied are in no other table.
    old_changed = held == original and held_snapshot != copied_from

    if serving == original:
        # Nothing moved, or the first rename was undone.
        _drop_if(cat, namespace, side, copy)
        return UNDONE, {"state": state}
    if serving is None and held == original and staged == copy:
        # Between the two renames.
        if old_changed:
            cat.rename_table((namespace, old), (namespace, table))
            _drop_if(cat, namespace, side, copy)
            return UNDONE, {"state": state, "reason": "original changed after the copy"}
        cat.rename_table((namespace, side), (namespace, table))
        serving = copy
    if serving == copy:
        dropped = False
        if not keep_old and held == original and not old_changed:
            dropped = _drop_if(cat, namespace, old, original)
        return DONE, {"state": state, "old_dropped": dropped, "old_changed": old_changed}
    if serving is None and held == original and staged is None:
        # The copy is gone (dropped by hand?): put the original back.
        cat.rename_table((namespace, old), (namespace, table))
        return UNDONE, {"state": state, "reason": "side table missing"}
    return STUCK, {"state": state}


async def settle(intent: dict[str, Any]) -> str:
    """Settle one intent under the table's lock; its new phase."""
    phase, detail = await asyncio.to_thread(settle_in_catalog, intent)
    await set_phase(str(intent["id"]), phase, settled=detail)
    log = logger.error if phase == STUCK else logger.warning
    log("lake_retype_settled", table=f"{intent['database_name']}.{intent['base_table']}",
        phase=phase, **detail)
    return phase


def _intent_row(row: Any) -> dict[str, Any]:
    intent = dict(row)
    if isinstance(intent["detail"], str):
        intent["detail"] = json.loads(intent["detail"])
    return intent


async def settle_table(namespace: str, table: str) -> list[str]:
    """Settle this table's open retypes; the caller holds its lock."""
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        rows = await conn.fetch(
            """
            SELECT * FROM batch_publish_intents
            WHERE phase = ANY($1::text[])
              AND lower(database_name) = lower($2) AND lower(base_table) = lower($3)
            ORDER BY created_at
            """,
            list(OPEN), namespace, table,
        )
    finally:
        await conn.close()
    return [await settle(_intent_row(row)) for row in rows]


async def settle_open(min_age_seconds: int = 60) -> dict[str, list[str]]:
    """Settle every retype whose process is gone (its lock is free)."""
    out: dict[str, list[str]] = {DONE: [], UNDONE: [], STUCK: [], "busy": [], "errors": []}
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        rows = await conn.fetch(
            """
            SELECT * FROM batch_publish_intents
            WHERE phase = ANY($1::text[]) AND updated_at < now() - make_interval(secs => $2)
            ORDER BY created_at
            """,
            list(OPEN), float(min_age_seconds),
        )
    finally:
        await conn.close()
    for row in rows:
        intent = _intent_row(row)
        label = f"{intent['database_name']}.{intent['base_table']}"
        try:
            held = await lock(intent["database_name"], intent["base_table"])
        except RetypeLockBusy:
            out["busy"].append(label)
            continue
        try:
            out[await settle(intent)].append(label)
        except Exception as exc:  # noqa: BLE001 — retried next tick
            out["errors"].append(f"{label}: {str(exc)[:200]}")
        finally:
            await held.close()
    return out


async def unsettled_for_run(run_id: str) -> list[str]:
    """Tables this run writes whose retype is still open or stuck: loading
    into one would write over a serving name that may not be the table."""
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        rows = await conn.fetch(
            """
            SELECT DISTINCT i.database_name || '.' || i.base_table AS label
            FROM batch_publish_intents i
            JOIN pipeline_runs r ON r.id = $1::uuid
            JOIN pipelines p ON p.id = r.pipeline_id
            JOIN pipeline_table_runs tr ON tr.run_id = r.id
            WHERE i.phase = ANY($2::text[])
              AND lower(i.database_name) = lower(COALESCE(p.sink_database, p.sink_schema))
              AND lower(i.base_table) = lower(tr.sink_table)
            """,
            run_id, [*OPEN, STUCK],
        )
    finally:
        await conn.close()
    return [r["label"] for r in rows]
