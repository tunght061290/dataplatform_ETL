"""Fail-closed ownership checks for managed SingleStore sink tables.

Changing ``LAKEHOUSE_DATABASE`` changes the physical namespace for every
managed writer.  Before a job is generated/submitted we inspect that namespace
and refuse to reuse an existing table unless the pipeline's persisted target
metadata proves that it already owned the same physical database.  This keeps
an env-only cutover from silently truncating or merging into an unrelated
table with the same name.
"""
from __future__ import annotations

import re
from typing import Iterable
from uuid import UUID

import aiomysql
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.lakehouse_dsn import (
    managed_lakehouse_database,
    parse_lakehouse_dsn,
)

_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_$#]{0,255}$")
_MYSQL_JDBC_DATABASE = re.compile(
    r"jdbc:mysql://[^/\s\"']+/([A-Za-z_][A-Za-z0-9_$#]*)",
    re.IGNORECASE,
)


class SingleStoreTargetGuardError(RuntimeError):
    """The target cannot be proven safe before a managed write."""


def _pipeline_target_databases(pipeline: object) -> set[str]:
    """Return non-secret physical target evidence persisted on a pipeline."""
    databases: set[str] = set()
    configured = str(getattr(pipeline, "sink_database", "") or "").strip()
    if configured:
        databases.add(configured.casefold())

    cdc_config = getattr(pipeline, "cdc_config", None)
    if isinstance(cdc_config, dict):
        stamped = str(cdc_config.get("_lakehouse_database") or "").strip()
        if stamped:
            databases.add(stamped.casefold())

    for field in ("seatunnel_job_config", "seatunnel_job_config_b"):
        artifact = str(getattr(pipeline, field, "") or "")
        databases.update(
            match.casefold() for match in _MYSQL_JDBC_DATABASE.findall(artifact)
        )
    return databases


def pipeline_owns_current_database(pipeline: object) -> bool:
    """Whether persisted pipeline evidence points at the current target."""
    current = managed_lakehouse_database().casefold()
    # Historical logical layer labels were persisted in sink_database even
    # when the HOCON already pointed at the one physical database.  Ignore
    # those labels, but reject mixed physical evidence (old + new artifacts).
    evidence = _pipeline_target_databases(pipeline) - {
        "raw", "mart", "gold", "silver", "bronze"
    }
    return evidence == {current}


def _validated_table_names(table_names: Iterable[str]) -> list[str]:
    unique = list(dict.fromkeys(str(name) for name in table_names if name))
    invalid = [name for name in unique if not _IDENT.fullmatch(name)]
    if invalid:
        raise SingleStoreTargetGuardError(
            "Tên bảng SingleStore không hợp lệ: " + ", ".join(invalid[:10])
        )
    return unique


async def existing_managed_tables(table_names: Iterable[str]) -> list[str]:
    """Read exact existing table names from the resolved managed database."""
    names = _validated_table_names(table_names)
    if not names:
        return []
    database = managed_lakehouse_database()
    dsn = parse_lakehouse_dsn(settings.LAKEHOUSE_URL)
    try:
        conn = await aiomysql.connect(
            **dsn.aiomysql_kwargs(include_db=False, connect_timeout=10),
            autocommit=True,
        )
        try:
            async with conn.cursor() as cursor:
                placeholders = ",".join(["%s"] * len(names))
                await cursor.execute(
                    "SELECT TABLE_NAME FROM information_schema.tables "
                    f"WHERE TABLE_SCHEMA=%s AND TABLE_NAME IN ({placeholders})",
                    (database, *names),
                )
                existing = {str(row[0]).casefold() for row in await cursor.fetchall()}
        finally:
            conn.close()
    except (aiomysql.MySQLError, OSError, TimeoutError) as exc:
        raise SingleStoreTargetGuardError(
            f"Không kiểm tra được quyền sở hữu bảng trong {database}; "
            "job chưa được submit. Lỗi kết nối SingleStore: "
            f"{exc}"
        ) from exc
    return [name for name in names if name.casefold() in existing]


async def assert_pipeline_targets_safe(
    pipeline: object, table_names: Iterable[str]
) -> None:
    """Block unowned physical collisions before any target mutation.

    Existing tables are accepted only when the same pipeline carries persisted
    evidence for the currently configured physical database.  Source metadata
    and generated artifacts from an old database are deliberately insufficient
    after an env cutover.
    """
    # This guard queries the managed MySQL-compatible physical namespace and
    # only applies to the SingleStore deployment. Lake writes are fenced by
    # their Iceberg namespace/table claims instead.
    if settings.DATALAKE_DIALECT.lower() != "singlestore":
        return
    await assert_writer_targets_safe(
        table_names,
        owns_current=pipeline_owns_current_database(pipeline),
        writer_label="pipeline",
    )


async def assert_writer_targets_safe(
    table_names: Iterable[str],
    *,
    owns_current: bool,
    writer_label: str,
) -> None:
    """Generic exact-table guard for transform and snapshot writers."""
    existing = await existing_managed_tables(table_names)
    if not existing or owns_current:
        return
    database = managed_lakehouse_database()
    detail = ", ".join(f"{database}.{name}" for name in existing[:20])
    more = f" và {len(existing) - 20} bảng khác" if len(existing) > 20 else ""
    raise SingleStoreTargetGuardError(
        "Phát hiện bảng đích đã tồn tại nhưng "
        f"{writer_label} không có bằng chứng sở hữu trong DB hiện tại: "
        f"{detail}{more}. Không thực hiện ghi dữ liệu để tránh ghi đè."
    )


async def transform_model_owns_current_database(
    session: AsyncSession, model_id: UUID | str
) -> bool:
    """Ownership requires a successful run snapshot at the current target."""
    database = managed_lakehouse_database()
    result = await session.execute(
        text(
            """
            SELECT 1
            FROM transform_runs
            WHERE model_id=CAST(:model_id AS uuid)
              AND status='success'
              AND LOWER(COALESCE(config_snapshot->>'target_database', ''))
                  = LOWER(:database)
            LIMIT 1
            """
        ),
        {"model_id": str(model_id), "database": database},
    )
    return result.scalar_one_or_none() is not None


async def snapshot_pipeline_owns_current_database(
    session: AsyncSession, pipeline_id: UUID | str
) -> bool:
    """Ownership requires a successful snapshot run at the current target."""
    database = managed_lakehouse_database()
    result = await session.execute(
        text(
            """
            SELECT 1
            FROM pipeline_runs r
            JOIN pipelines p ON p.id=r.pipeline_id
            WHERE r.pipeline_id=CAST(:pipeline_id AS uuid)
              AND r.status IN ('success', 'partial_success')
              AND LOWER(COALESCE(p.sink_database, ''))=LOWER(:database)
              AND LOWER(COALESCE(r.metadata->>'target_database', ''))
                  = LOWER(:database)
            LIMIT 1
            """
        ),
        {"pipeline_id": str(pipeline_id), "database": database},
    )
    return result.scalar_one_or_none() is not None


async def assert_new_targets_available(table_names: Iterable[str]) -> None:
    """Require every target of a not-yet-persisted writer to be absent."""
    existing = await existing_managed_tables(table_names)
    if not existing:
        return
    database = managed_lakehouse_database()
    detail = ", ".join(f"{database}.{name}" for name in existing[:20])
    more = f" và {len(existing) - 20} bảng khác" if len(existing) > 20 else ""
    raise SingleStoreTargetGuardError(
        "Không tạo pipeline vì bảng vật lý đã tồn tại và chưa có ownership "
        f"cho pipeline mới: {detail}{more}."
    )
