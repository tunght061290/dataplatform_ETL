"""Time Travel SQL pre-processor + UNDROP service — T1.6 (2026-05-16).

Snowflake-style syntax we accept:
    SELECT * FROM t AT(TIMESTAMP => '2026-05-15 10:00:00')
    SELECT * FROM t AT(OFFSET => -3600)            -- seconds back from now
    SELECT * FROM t BEFORE(TIMESTAMP => '...')      -- alias of AT for now

Rewritten to StarRocks Iceberg syntax:
    SELECT * FROM iceberg_catalog.ns.t FOR TIMESTAMP AS OF '2026-05-15 10:00:00'

The STATEMENT-mode (`AT(STATEMENT => 'qid')`) is rejected explicitly because
query history does not persist an Iceberg snapshot ID. Timestamp/offset modes
remain fully supported; silently guessing a snapshot would return wrong data.

Why regex and not sqlglot? sqlglot's Snowflake dialect doesn't expose AT() as a
first-class node; the simplest surface today is a focused regex pre-processor.
This is acceptable because: (1) the syntax is unambiguous, (2) we only rewrite
table-source positions, (3) the regex is intentionally conservative and lets
non-matching SQL pass through untouched.
"""
from __future__ import annotations

import re
import uuid
from datetime import datetime, timedelta, timezone
from typing import Optional

import structlog
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import AppException
from app.models.iceberg_dropped import IcebergDroppedTable

logger = structlog.get_logger(__name__)


# ─── Exceptions ────────────────────────────────────────────────────────────


class TimeTravelException(AppException):
    """Generic time-travel related error (parse / unsupported mode / rate)."""

    status_code = 400
    error_code = "time_travel_error"


class UndropException(AppException):
    status_code = 400
    error_code = "undrop_error"


# ─── SQL pre-processor ─────────────────────────────────────────────────────

# Captures: table_ref + AT|BEFORE + mode + value (quoted string or signed int).
# Conservative: requires table_ref to be a dotted identifier or bare identifier.
_AT_PATTERN = re.compile(
    r"""
    (?P<table>[a-zA-Z_][\w.]*)        # table reference
    \s+
    (?P<keyword>AT|BEFORE)             # AT or BEFORE
    \s*\(\s*
    (?P<mode>TIMESTAMP|OFFSET|STATEMENT)
    \s*=>\s*
    (?P<value>'[^']+'|-?\d+|[a-zA-Z_][\w-]*)
    \s*\)
    """,
    re.IGNORECASE | re.VERBOSE,
)


def rewrite_time_travel(sql: str) -> str:
    """Translate Snowflake AT()/BEFORE() to StarRocks FOR TIMESTAMP|VERSION AS OF.

    Multiple occurrences in one statement are all rewritten. STATEMENT mode
    raises TimeTravelException (defer until query history available).
    """
    if not _AT_PATTERN.search(sql):
        return sql

    def repl(m: re.Match) -> str:
        table = m.group("table")
        mode = m.group("mode").upper()
        raw_value = m.group("value")

        if mode == "TIMESTAMP":
            # Pass through quoted timestamp literal unchanged.
            ts = raw_value.strip().strip("'")
            return f"{table} FOR TIMESTAMP AS OF '{ts}'"

        if mode == "OFFSET":
            try:
                offset_sec = int(raw_value)
            except ValueError as exc:
                raise TimeTravelException(
                    f"AT(OFFSET => ...) value must be an integer second count, got {raw_value!r}"
                ) from exc
            # Negative seconds = past; spec says OFFSET semantics is past-positive too.
            seconds_back = abs(offset_sec)
            ts = datetime.now(timezone.utc) - timedelta(seconds=seconds_back)
            return (
                f"{table} FOR TIMESTAMP AS OF '"
                f"{ts.strftime('%Y-%m-%d %H:%M:%S')}'"
            )

        if mode == "STATEMENT":
            # Resolution needs a query_history → Iceberg snapshot_id mapping.
            # That mapping is not persisted, so surface an actionable error.
            raise TimeTravelException(
                "AT(STATEMENT => ...) requires a recorded Iceberg snapshot ID. "
                "Use TIMESTAMP or OFFSET instead.",
                detail={"sql": sql[:160]},
            )

        # Should not reach (regex group ensures mode ∈ enum) — defensive.
        return m.group(0)

    rewritten = _AT_PATTERN.sub(repl, sql)
    if rewritten != sql:
        logger.info("time_travel_rewrite_applied", original_len=len(sql))
    return rewritten


# ─── UNDROP service ────────────────────────────────────────────────────────


async def list_dropped_tables(
    session: AsyncSession,
    *,
    include_restored: bool = False,
    limit: int = 100,
) -> list[IcebergDroppedTable]:
    """List trashed Iceberg tables, newest first. Defaults to active (un-restored)."""
    stmt = select(IcebergDroppedTable).order_by(IcebergDroppedTable.dropped_at.desc())
    if not include_restored:
        stmt = stmt.where(IcebergDroppedTable.restored_at.is_(None))
    stmt = stmt.limit(limit)
    result = await session.execute(stmt)
    return list(result.scalars().all())


async def record_table_drop(
    session: AsyncSession,
    *,
    namespace: str,
    table_name: str,
    snapshot_id: Optional[int],
    metadata_location: Optional[str],
    schema_snapshot: Optional[dict],
    dropped_by: Optional[uuid.UUID],
) -> IcebergDroppedTable:
    """Record a DROP TABLE event. Called by the DROP path before the table is gone.

    Caller is responsible for actually dropping the table from the Iceberg catalog
    AFTER this returns successfully — so a failure here aborts the drop.
    """
    row = IcebergDroppedTable(
        namespace=namespace,
        table_name=table_name,
        fqn=f"{namespace}.{table_name}",
        snapshot_id=snapshot_id,
        metadata_location=metadata_location,
        schema_snapshot=schema_snapshot,
        dropped_by=dropped_by,
    )
    session.add(row)
    await session.flush()
    logger.info("table_drop_recorded", fqn=row.fqn, snapshot_id=snapshot_id)
    return row


async def undrop_table(
    session: AsyncSession,
    *,
    drop_id: uuid.UUID,
    restored_by: uuid.UUID,
) -> IcebergDroppedTable:
    """Restore a dropped table from the trash.

    Two steps:
    1) Re-register the table into the Lakekeeper REST catalog via
       `catalog.register_table(identifier, metadata_location)`. Requires the
       metadata.json (and downstream snapshots) still live on MinIO — i.e. the
       Iceberg expire/retention sweep hasn't purged them yet.
    2) Mark the trash row as restored.

    If the metadata file is missing or the catalog already has the identifier
    (race with manual re-create), step 1 raises and we surface UndropException
    without mutating the row.
    """
    row = await session.get(IcebergDroppedTable, drop_id)
    if row is None:
        raise UndropException("Drop record not found", detail={"id": str(drop_id)})
    if row.restored_at is not None:
        raise UndropException(
            "Table already restored",
            detail={"fqn": row.fqn, "restored_at": row.restored_at.isoformat()},
        )
    if not row.metadata_location:
        raise UndropException(
            "Drop record missing metadata_location — cannot re-register Iceberg table",
            detail={"fqn": row.fqn},
        )

    # Step 1: re-register into Iceberg catalog. Per StarRocks 4.0 compat memory
    # the catalog name in PyIceberg MUST match the SR external catalog name.
    try:
        from app.integrations.iceberg_client import get_iceberg_catalog
        catalog = get_iceberg_catalog()
        catalog.register_table(
            identifier=(row.namespace, row.table_name),
            metadata_location=row.metadata_location,
        )
    except Exception as exc:  # NoSuchTableError / FileNotFoundError / ...
        logger.warning(
            "undrop_register_failed",
            fqn=row.fqn,
            metadata_location=row.metadata_location,
            error=str(exc),
        )
        raise UndropException(
            f"Không thể re-register Iceberg table: {exc}",
            detail={"fqn": row.fqn},
        ) from exc

    # Step 2: mark restored only after register succeeded.
    row.restored_at = datetime.now(timezone.utc)
    row.restored_by = restored_by
    await session.flush()
    logger.info("table_undropped", fqn=row.fqn, by=str(restored_by))
    return row
