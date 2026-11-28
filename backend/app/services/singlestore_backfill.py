"""Conditional pre-delete helpers for SingleStore batch backfills.

Backfill sinks use append semantics, so the destination slice must be removed
before SeaTunnel writes it again.  This module deliberately talks to
SingleStore through its MySQL wire protocol; the SingleStore fork no longer
has an Iceberg catalog client.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Optional

import aiomysql
import structlog

from app.core.config import settings
from app.core.starrocks_dsn import parse_starrocks_dsn

logger = structlog.get_logger(__name__)

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,254}$")


@dataclass(frozen=True)
class WatermarkDeleteTarget:
    table_name: str
    watermark_column: str


@dataclass(frozen=True)
class WatermarkDeleteSlice:
    """One destination slice that must be removed before an APPEND reload.

    ``lower_inclusive=False`` is the normal incremental retry contract:
    SeaTunnel reads ``watermark > committed_watermark`` and the sink removes
    exactly that still-uncommitted tail.  Backfills use inclusive bounds.
    """

    table_name: str
    watermark_column: str
    lo: str
    hi: Optional[str] = None
    lower_inclusive: bool = True
    upper_inclusive: bool = True


def physical_sink_name(table: object) -> str:
    """Return the physical table name after schema-drift versioning."""
    base = str(getattr(table, "sink_table", "") or "")
    version = int(getattr(table, "sink_version", 1) or 1)
    return base if version <= 1 else f"{base}_v{version}"


def _validated_ident(value: str, *, label: str) -> str:
    if not _IDENT_RE.fullmatch(value or ""):
        raise ValueError(f"{label} SingleStore không hợp lệ: {value!r}")
    return value


async def delete_watermark_range(
    targets: list[WatermarkDeleteTarget],
    lo: str,
    hi: Optional[str],
) -> list[str]:
    """Delete one inclusive watermark slice from existing sink tables.

    Missing tables are skipped because the first SeaTunnel run creates them.
    Values are always bound parameters; only validated identifiers are
    interpolated.  All deletes share one transaction so a multi-table
    pre-delete cannot commit only a prefix of the requested tables.
    """
    return await delete_watermark_slices([
        WatermarkDeleteSlice(
            table_name=t.table_name,
            watermark_column=t.watermark_column,
            lo=lo,
            hi=hi,
        )
        for t in targets
    ])


async def delete_watermark_slices(
    slices: list[WatermarkDeleteSlice],
) -> list[str]:
    """Atomically delete heterogeneous watermark slices.

    This is used by the Dagster worker *after* source/schema preflight and
    immediately before SeaTunnel submission.  Keeping all deletes in one
    transaction prevents a mixed-table run from cleaning only a prefix when
    a later table fails validation/DELETE.
    """
    if not slices:
        return []

    checked = [
        WatermarkDeleteSlice(
            table_name=_validated_ident(s.table_name, label="Tên bảng"),
            watermark_column=_validated_ident(
                s.watermark_column, label="Cột watermark"
            ),
            lo=str(s.lo),
            hi=str(s.hi) if s.hi is not None else None,
            lower_inclusive=bool(s.lower_inclusive),
            upper_inclusive=bool(s.upper_inclusive),
        )
        for s in slices
    ]
    cfg = parse_starrocks_dsn(settings.STARROCKS_URL)
    from app.core.lakehouse_dsn import managed_lakehouse_database

    database = managed_lakehouse_database()
    _validated_ident(database, label="Database")

    connect_kwargs = cfg.aiomysql_kwargs(
        connect_timeout=30, include_db=False
    )
    connect_kwargs["db"] = database
    conn = await aiomysql.connect(**connect_kwargs, autocommit=False)
    cur = await conn.cursor()
    try:
        placeholders = ", ".join(["%s"] * len(checked))
        await cur.execute(
            "SELECT TABLE_NAME FROM information_schema.tables "
            f"WHERE TABLE_SCHEMA=%s AND TABLE_NAME IN ({placeholders})",
            (database, *(t.table_name for t in checked)),
        )
        existing = {str(row[0]) for row in await cur.fetchall()}

        deleted: list[str] = []
        for target in checked:
            if target.table_name not in existing:
                continue
            lower_op = ">=" if target.lower_inclusive else ">"
            upper_op = "<=" if target.upper_inclusive else "<"
            if target.hi is None:
                predicate = f"`{target.watermark_column}` {lower_op} %s"
                params = (target.lo,)
            elif (
                target.hi == target.lo
                and target.lower_inclusive
                and target.upper_inclusive
            ):
                predicate = f"`{target.watermark_column}` = %s"
                params = (target.lo,)
            else:
                predicate = (
                    f"`{target.watermark_column}` {lower_op} %s AND "
                    f"`{target.watermark_column}` {upper_op} %s"
                )
                params = (target.lo, target.hi)
            await cur.execute(
                f"DELETE FROM `{target.table_name}` WHERE {predicate}",
                params,
            )
            deleted.append(target.table_name)
            logger.info(
                "singlestore_backfill_predelete",
                table=target.table_name,
                watermark_column=target.watermark_column,
                watermark_from=target.lo,
                watermark_to=target.hi,
                lower_inclusive=target.lower_inclusive,
                upper_inclusive=target.upper_inclusive,
                rows_deleted=max(int(cur.rowcount or 0), 0),
            )
        await conn.commit()
        return deleted
    except BaseException:
        # asyncio.CancelledError inherits BaseException on supported Python
        # versions.  Explicit rollback keeps API cancel safe even if it lands
        # while a multi-table cleanup transaction is in flight.
        await conn.rollback()
        raise
    finally:
        await cur.close()
        conn.close()
