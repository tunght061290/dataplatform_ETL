"""The source-set part of the Iceberg write-audit-publish (OpenSpec 011).

A source set (`app/services/source_set`) replaces its months — or, for a
snapshot, the whole table — on a staging branch like any range reload
(`_iceberg_publish`). Before ``main`` moves, the branch must also hold every
member the plan expected, with the rows the source counted when it did count
them, and nothing else. A month loaded before is compared with what ``main``
serves: identical twice in a row makes it final (`source_set.periods`).

The very first load of a target that does not exist yet goes straight into
the new table, as every new lake table does — nothing serves from it. It is
held to the same member check right after the load, and a table that fails
it is dropped again, so a reader never finds a short first load.
"""
from __future__ import annotations

import asyncio
import json
from datetime import date, datetime, timezone
from typing import Any, Optional

import structlog

from app.core.config import settings

logger = structlog.get_logger(__name__)

_IGNORED_COLUMNS = {"_ingest_run_id", "_ingested_at", "_dp_run_id", "_dp_ingested_at"}


class SourceSetRefused(RuntimeError):
    """The staged rows are not the set the plan expected; main is untouched."""


def slice_source_set(detail: dict[str, Any]) -> dict[str, Any]:
    return dict(((detail.get("range") or {}).get("source_set")) or {})


def _q(name: str) -> str:
    if not name or "`" in name:
        raise SourceSetRefused(f"tên cột không hợp lệ: {name!r}")
    return f"`{name}`"


def _version(ref: str | int) -> str:
    return str(int(ref)) if isinstance(ref, int) else f"'{ref}'"


async def _rows(sql: str) -> list[tuple]:
    """All rows of a StarRocks query on the Iceberg catalog, retried like
    `_iceberg_publish_verify._starrocks_scalar`."""
    import aiomysql

    from app.core.starrocks_dsn import parse_starrocks_dsn
    from orchestration.assets._iceberg_publish_verify import PublishRefused

    cfg = parse_starrocks_dsn(settings.STARROCKS_URL)
    last: Optional[Exception] = None
    for attempt in range(3):
        try:
            conn = await aiomysql.connect(**cfg.aiomysql_kwargs(connect_timeout=10), autocommit=True)
            try:
                async with conn.cursor() as cur:
                    await cur.execute(f"SET CATALOG `{settings.STARROCKS_ICEBERG_CATALOG}`")
                    await cur.execute(sql)
                    return list(await cur.fetchall())
            finally:
                conn.close()
        except Exception as exc:  # noqa: BLE001 — retried, then surfaced
            last = exc
            if attempt < 2:
                await asyncio.sleep(5)
    raise PublishRefused(f"StarRocks không trả lời: {last}")


def member_problems(
    got: dict[tuple[str, str], int], ss: dict[str, Any], *, by_member: bool,
) -> tuple[dict[str, int], list[str]]:
    """Rows per period value, and what is wrong with the staged members.

    ``got`` is ``{(period value or "*", member code or "*"): rows}`` as the
    staged data holds them.
    """
    got = dict(got)
    expected: dict[str, dict[str, int]] = ss.get("expected") or {}
    # Plans made before 2026-12-03 listed the members allowed to be empty;
    # since then such a member is counted and held to its count (`exact`).
    allowed_empty = set(ss.get("expected_empty") or [])
    exact = set(ss.get("exact") or [])
    problems: list[str] = []
    per_period: dict[str, int] = {}
    for period, members in expected.items():
        for code, counted in members.items():
            n = got.pop((period, code if by_member else "*"), 0)
            per_period[period] = per_period.get(period, 0) + n
            label = f"{code}" + (f" kỳ {period}" if period != "*" else "")
            if counted is not None and int(counted) >= 0 and (ss.get("counted") or code in exact):
                if n != int(counted):
                    problems.append(f"{label}: nguồn đếm {int(counted):,} dòng, đọc được {n:,}")
            elif n == 0 and code not in allowed_empty:
                problems.append(f"{label}: không có dòng nào")
    for (period, code), n in got.items():
        problems.append(f"dòng lạ {code}" + (f" kỳ {period}" if period != "*" else "") + f": {n:,}")
    return per_period, problems


def counted_source_rows(ss: dict[str, Any]) -> Optional[int]:
    """What the source holds of the slice, when the check held every member to a count.

    None when a member was not counted (`member_problems` then only asks it
    for rows), so nothing below stands in for a count no one made.
    """
    expected: dict[str, dict[str, int]] = ss.get("expected") or {}
    exact = set(ss.get("exact") or [])
    total = 0
    for members in expected.values():
        for code, counted in members.items():
            if counted is None or int(counted) < 0 or not (ss.get("counted") or code in exact):
                return None
            total += int(counted)
    return total if expected else None


async def _member_counts(
    namespace: str, table: str, ref: str | int, ss: dict[str, Any], predicate: str, snapshot: bool,
) -> tuple[dict[tuple[str, str], int], bool]:
    member_col = ss.get("member_column")
    period_col = None if snapshot else ss.get("period_column")
    keys = [c for c in (period_col, member_col) if c]
    source = f"`{namespace}`.`{table}` FOR VERSION AS OF {_version(ref)} WHERE {predicate}"
    if keys:
        group = ", ".join(_q(c) for c in keys)
        rows = await _rows(f"SELECT {group}, COUNT(*) FROM {source} GROUP BY {group}")
    else:
        rows = await _rows(f"SELECT COUNT(*) FROM {source}")
    got: dict[tuple[str, str], int] = {}
    for r in rows:
        period = str(r[0]) if period_col else "*"
        code = str(r[1] if period_col else r[0]) if member_col else "*"
        got[(period, code)] = got.get((period, code), 0) + int(r[-1])
    return got, bool(member_col)


def _schema(namespace: str, table: str):
    from app.integrations.iceberg_client import get_iceberg_catalog

    return get_iceberg_catalog().load_table((namespace, table)).schema()


def fingerprint_sql(namespace: str, table: str, ref: str | int, columns: list[tuple[str, str]], where: str) -> str:
    """Count + two order-independent row hashes of one version of the table."""
    exprs = []
    for name, field_type in columns:
        col = _q(name)
        if field_type in ("binary", "uuid") or field_type.startswith("fixed"):
            exprs.append(f"COALESCE(hex({col}), '~')")
        else:
            exprs.append(f"COALESCE(CAST({col} AS VARCHAR), '~')")
    forward = "CONCAT_WS('|', " + ", ".join(exprs) + ")"
    backward = "CONCAT_WS('#', " + ", ".join(reversed(exprs)) + ")"
    return (
        "SELECT COUNT(*), "
        f"COALESCE(SUM(CAST(xx_hash3_64({forward}) AS LARGEINT)), 0), "
        f"COALESCE(SUM(CAST(murmur_hash3_32({backward}) AS BIGINT)), 0) "
        f"FROM `{namespace}`.`{table}` FOR VERSION AS OF {_version(ref)} WHERE {where}"
    )


async def check(
    intent: dict[str, Any], ref: str | int, *, added: int, base_ref: Optional[int],
) -> dict[str, Any]:
    """Member check + finality comparison of one staged version.

    ``base_ref`` is the snapshot ``main`` served at the fork (None on a first
    load: nothing to compare with). Raises `SourceSetRefused`.
    """
    from orchestration.assets._iceberg_range import starrocks_literal

    detail = intent["detail"]
    namespace, table = intent["database_name"], intent["base_table"]
    rng = detail.get("range") or {}
    ss = slice_source_set(detail)
    snapshot = bool(rng.get("scope_all"))
    predicate = detail.get("range_predicate") or "1=1"
    got, by_member = await _member_counts(namespace, table, ref, ss, predicate, snapshot)
    per_period, problems = member_problems(got, ss, by_member=by_member)
    if problems:
        raise SourceSetRefused(
            "Nhánh tạm không đủ/khớp thành viên — " + "; ".join(problems[:12])
            + (f" và {len(problems) - 12} chỗ khác" if len(problems) > 12 else "")
        )
    if snapshot and added == 0:
        raise SourceSetRefused("lần chụp không có dòng nào — không thay bảng đang phục vụ bằng bảng rỗng")
    unchanged: list[str] = []
    changed: list[str] = []
    compare = [str(v) for v in (ss.get("compare") or [])]
    if compare and base_ref is not None and not snapshot:
        schema = await asyncio.to_thread(_schema, namespace, table)
        columns = [(f.name, str(f.field_type)) for f in schema.fields if f.name.lower() not in _IGNORED_COLUMNS]
        field = schema.find_field(str(ss.get("period_column")), case_sensitive=False)
        for value in compare:
            where = f"{_q(field.name)} = {starrocks_literal(value, field.field_type)}"
            new = await _rows(fingerprint_sql(namespace, table, ref, columns, where))
            old = await _rows(fingerprint_sql(namespace, table, int(base_ref), columns, where))
            same = bool(new and old) and tuple(new[0]) == tuple(old[0])
            (unchanged if same else changed).append(value)
    return {
        "source_set": True,
        "periods": per_period,
        "unchanged": unchanged,
        "changed": changed,
        "staged": added,
    }


async def record_state(intent: dict[str, Any], checked: dict[str, Any]) -> None:
    """What the publish taught: each period's load count and finality."""
    import asyncpg

    from app.services.source_set.periods import record_publish
    from orchestration.assets._pipeline_run_db import asyncpg_dsn

    detail = intent["detail"]
    rng = detail.get("range") or {}
    ss = slice_source_set(detail)
    table_id = ss.get("pipeline_table_id")
    if not table_id:
        return
    today = date.fromisoformat(str(ss["today"])) if ss.get("today") else datetime.now(timezone.utc).date()
    run_id = str(intent["run_id"])
    cycle = str(ss.get("cycle") or "month")
    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        async with conn.transaction():
            current = await conn.fetchval(
                "SELECT source_set_state FROM pipeline_tables WHERE id=$1::uuid FOR UPDATE", table_id,
            )
            if isinstance(current, str):
                current = json.loads(current or "{}")
            if rng.get("scope_all"):
                state = record_publish(current, {}, today=today, run_id=run_id,
                                       snapshot_rows=int(checked.get("staged") or 0), cycle=cycle)
            else:
                periods = ss.get("periods") or {}
                per_period = checked.get("periods") or {}
                unchanged = set(checked.get("unchanged") or [])
                outcomes = {
                    periods.get(value, value): {"changed": value not in unchanged, "rows": per_period.get(value, 0)}
                    for value in rng.get("scope_values") or []
                }
                state = record_publish(current, outcomes, today=today, run_id=run_id, cycle=cycle)
            await conn.execute(
                "UPDATE pipeline_tables SET source_set_state=$1::jsonb WHERE id=$2::uuid",
                json.dumps(state), table_id,
            )
    finally:
        await conn.close()


async def correct_table_run_rows(
    run_id: str, table: str, rows: int, *, source_rows: Optional[int] = None,
) -> None:
    """Record the verified row counts on the table run (and the run's totals).

    A first load commits once per reader straight to ``main``; post-mortem
    reads the newest commit only and so counted one reader of four, and the
    source counter of such a run saw one reader too (HOADON, 22/10/2026).
    ``source_rows`` is the source's own count the member check held the load
    to (`counted_source_rows`); without one the read count is left as is.
    """
    import asyncpg

    from orchestration.assets._pipeline_run_db import asyncpg_dsn

    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        async with conn.transaction():
            await conn.execute(
                "UPDATE pipeline_table_runs SET rows_written=$3, rows_read=COALESCE($4, rows_read) "
                "WHERE run_id=$1::uuid AND lower(sink_table)=lower($2) AND status='success'",
                str(run_id), table, int(rows), None if source_rows is None else int(source_rows),
            )
            await conn.execute(
                "UPDATE pipeline_runs SET "
                "rows_written=(SELECT COALESCE(SUM(rows_written), 0) FROM pipeline_table_runs WHERE run_id=$1::uuid), "
                "rows_read=CASE WHEN $2 THEN (SELECT COALESCE(SUM(rows_read), 0) FROM pipeline_table_runs "
                "WHERE run_id=$1::uuid) ELSE rows_read END WHERE id=$1::uuid",
                str(run_id), source_rows is not None,
            )
    finally:
        await conn.close()


# ── First load into a table that did not exist ──────────────────────────────

def first_load_evidence(namespace: str, table: str, staged_at_ms: int) -> dict[str, Any]:
    """Everything on ``main`` of a table this run created: appends only."""
    from app.integrations.iceberg_client import get_iceberg_catalog
    from orchestration.assets._iceberg_branch_ops import _operation, _summary_int

    tbl = get_iceberg_catalog().load_table((namespace, table))
    head = tbl.current_snapshot()
    if head is None:
        raise SourceSetRefused("bảng mới chưa nhận dòng nào")
    added, commits, foreign = 0, 0, []
    snapshot = head
    while snapshot is not None:
        if snapshot.timestamp_ms < staged_at_ms - 60_000:
            raise SourceSetRefused("bảng có dữ liệu từ trước lần nạp này — không phải lần nạp đầu")
        if _operation(snapshot) != "append":
            foreign.append(_operation(snapshot) or "?")
        added += _summary_int(snapshot, "added-records") or 0
        commits += 1
        parent = snapshot.parent_snapshot_id
        snapshot = tbl.snapshot_by_id(parent) if parent is not None else None
    if foreign:
        raise SourceSetRefused("bảng mới có thao tác lạ: " + ", ".join(foreign))
    return {
        "verified_head": head.snapshot_id, "added": added, "commits": commits,
        "head_total": _summary_int(head, "total-records"),
    }


def drop_first_load(namespace: str, table: str, staged_at_ms: int) -> str:
    """Drop a table this run created and could not certify.

    Refuses if any snapshot predates the run's staging: then the table held
    data before, and is not this run's to drop.
    """
    from pyiceberg.exceptions import NoSuchTableError

    from app.integrations.iceberg_client import get_iceberg_catalog

    catalog = get_iceberg_catalog()
    try:
        tbl = catalog.load_table((namespace, table))
    except NoSuchTableError:
        return "absent"
    if any(s.timestamp_ms < staged_at_ms - 60_000 for s in tbl.snapshots()):
        logger.error("source_set_first_load_not_dropped", table=table, reason="older snapshots")
        return "kept"
    try:
        catalog.purge_table((namespace, table))
    except Exception:  # noqa: BLE001 — a catalog without purge drops metadata only
        catalog.drop_table((namespace, table))
    return "dropped"
