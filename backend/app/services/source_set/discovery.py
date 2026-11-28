"""What the source dictionary says the members of a set are.

Three dictionary queries per set (objects, columns, row statistics), on the
connection itself or through its database link (``ALL_OBJECTS@BI_BILLING``),
plus an optional ``COUNT(*)`` per member. Oracle 11.2 (CCBS, BILLING): no
``FETCH FIRST``, no ``LISTAGG DISTINCT``. Owner patterns escape ``_`` so that
``CCS_`` does not also match ``CCSX``.
"""
from __future__ import annotations

import concurrent.futures
import time
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Optional

import structlog

from app.services.source_set.config import SourceSetConfig

logger = structlog.get_logger(__name__)

DICTIONARY_TIMEOUT_MS = 120_000
COUNT_TIMEOUT_MS = 900_000
COUNT_SESSIONS = 4


@dataclass
class MemberObject:
    owner: str
    table: str
    period: Optional[str]
    code: str
    object_type: str
    status: str
    created: Optional[datetime]
    last_ddl: Optional[datetime]
    num_rows: Optional[int] = None
    columns: list[dict[str, Any]] = field(default_factory=list)
    count: Optional[int] = None


@dataclass
class Discovery:
    source_now: Optional[datetime]
    found: list[MemberObject]
    elapsed_ms: int


def _owner_predicate(cfg: SourceSetConfig, binds: dict[str, Any]) -> str:
    if cfg.schema_prefix:
        binds["owner_like"] = cfg.schema_prefix.replace("\\", "\\\\").replace("_", "\\_").replace("%", "\\%") + "%"
        return "owner LIKE :owner_like ESCAPE '\\'"
    names = []
    for i, owner in enumerate(cfg.schemas):
        binds[f"o{i}"] = owner
        names.append(f":o{i}")
    return f"owner IN ({', '.join(names)})"


def _ora_type(dtype: str, length, precision, scale) -> str:
    from app.services.catalog_crawler import _ora_type as crawler_type

    return crawler_type(dtype, length, precision, scale)


def discover_sync(
    params: dict[str, Any], cfg: SourceSetConfig, periods: list[Optional[str]],
) -> Discovery:
    """Objects, columns and statistics of every candidate member."""
    from app.services.codegen.numeric_profile import _connect_oracle_sync

    started = time.monotonic()
    link = f"@{cfg.db_link}" if cfg.db_link else ""
    names = {cfg.table_for(p): p for p in periods}
    db = _connect_oracle_sync(params)
    db.call_timeout = DICTIONARY_TIMEOUT_MS
    try:
        try:
            db.module = "dataplatform-source-set"
            db.action = "discover"
        except Exception:  # noqa: BLE001
            pass
        cur = db.cursor()
        cur.execute("SELECT SYSDATE FROM dual")
        source_now = cur.fetchone()[0]
        binds: dict[str, Any] = {}
        owner_sql = _owner_predicate(cfg, binds)
        table_binds = []
        for i, name in enumerate(sorted(names)):
            binds[f"t{i}"] = name
            table_binds.append(f":t{i}")
        tables_sql = ", ".join(table_binds)
        cur.execute(
            "SELECT owner, object_name, object_type, status, created, last_ddl_time "
            f"FROM all_objects{link} WHERE object_type IN ('TABLE', 'VIEW') "
            f"AND object_name IN ({tables_sql}) AND {owner_sql}",
            binds,
        )
        found: dict[tuple[str, str], MemberObject] = {}
        for owner, name, otype, status, created, ddl in cur.fetchall():
            owner, name = str(owner), str(name)
            if not cfg.owner_matches(owner):
                continue
            found[(owner, name)] = MemberObject(
                owner=owner, table=name, period=names.get(name),
                code=cfg.member_code(owner), object_type=str(otype), status=str(status),
                created=created, last_ddl=ddl,
            )
        if found:
            cur.execute(
                "SELECT owner, table_name, column_name, data_type, data_length, data_precision, "
                "data_scale, nullable, column_id, char_length, char_used "
                f"FROM all_tab_columns{link} WHERE table_name IN ({tables_sql}) AND {owner_sql} "
                "ORDER BY owner, table_name, column_id",
                binds,
            )
            for (owner, name, col, dtype, length, precision, scale, nullable, column_id,
                 char_length, char_used) in cur.fetchall():
                member = found.get((str(owner), str(name)))
                if member is None:
                    continue
                member.columns.append({
                    "name": str(col),
                    "data_type": _ora_type(str(dtype), length, precision, scale),
                    "base_type": str(dtype),
                    "data_length": int(length) if length is not None else None,
                    "precision": int(precision) if precision is not None else None,
                    "scale": int(scale) if scale is not None else None,
                    "char_length": int(char_length) if char_length else None,
                    "char_used": str(char_used or ""),
                    "nullable": str(nullable or "Y") == "Y",
                    "column_id": int(column_id or 0),
                })
            cur.execute(
                f"SELECT owner, table_name, num_rows FROM all_tables{link} "
                f"WHERE table_name IN ({tables_sql}) AND {owner_sql}",
                binds,
            )
            for owner, name, num_rows in cur.fetchall():
                member = found.get((str(owner), str(name)))
                if member is not None and num_rows is not None:
                    member.num_rows = int(num_rows)
        cur.close()
    finally:
        db.close()
    return Discovery(
        source_now=source_now,
        found=sorted(found.values(), key=lambda m: (m.period or "", m.owner)),
        elapsed_ms=int((time.monotonic() - started) * 1000),
    )


def count_members_sync(
    params: dict[str, Any], cfg: SourceSetConfig, members: list[MemberObject],
) -> dict[tuple[str, str], int]:
    """``COUNT(*)`` of each member, a few sessions at a time."""
    from app.services.codegen.numeric_profile import _connect_oracle_sync

    link = f"@{cfg.db_link}" if cfg.db_link else ""

    def count_batch(batch: list[MemberObject]) -> dict[tuple[str, str], int]:
        out: dict[tuple[str, str], int] = {}
        db = _connect_oracle_sync(params)
        db.call_timeout = COUNT_TIMEOUT_MS
        try:
            try:
                db.module = "dataplatform-source-set"
                db.action = "count"
            except Exception:  # noqa: BLE001
                pass
            cur = db.cursor()
            for member in batch:
                cur.execute(f'SELECT COUNT(*) FROM "{member.owner}"."{member.table}"{link}')
                out[(member.owner, member.table)] = int(cur.fetchone()[0])
            cur.close()
        finally:
            db.close()
        return out

    if not members:
        return {}
    # Largest first, dealt round the sessions, so one big member does not
    # leave the others waiting behind it.
    ordered = sorted(members, key=lambda m: -(m.num_rows or 0))
    sessions = max(1, min(COUNT_SESSIONS, len(ordered)))
    batches = [ordered[i::sessions] for i in range(sessions)]
    out: dict[tuple[str, str], int] = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=sessions) as pool:
        for part in pool.map(count_batch, batches):
            out.update(part)
    return out
