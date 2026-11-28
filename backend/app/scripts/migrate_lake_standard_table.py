"""Move a lake table to a side table whose columns hold the source, outside job hours.

A value the next load must keep does not fit a column of a lake table — more
fraction digits than its decimal has, which Iceberg cannot add in place — and
the table is too big to copy inside a run (`_numeric_heal`). This copies it
into `<table>__std_<attempt>` with the widened columns (same partition spec, sort order,
properties and field ids) through StarRocks, one watermark range at a time with
each range compared column by column, swaps the names in the catalog when no
run of the pipeline is going, refreshes StarRocks and keeps the old table as
`<table>__old_<yyyymmdd>`.

Rows already rounded in the old table stay rounded: a copy cannot recover
them; reload those periods from the source afterwards if they must be exact.

Without --apply nothing is written: the plan (and the measurement, if asked)
is printed.

    docker exec dp_api python -m app.scripts.migrate_lake_standard_table \\
        --pipeline BSS_MONTHLY_INCREMENTAL --table BSS_TINHCUOC_DBTB \\
        --measure-window 20260901 [--apply]

A boolean column SeaTunnel created from NUMBER(1) moves to the number its
source column is read as with --booleans (a run moves those of tables up to
5M rows itself, `source_columns._retype_boolean_targets`).
"""
from __future__ import annotations

import argparse
import asyncio
import json
import re
import sys
from datetime import datetime, timedelta, timezone

import asyncpg

from app.core.config import settings

ACTIVE_RUN_STATES = ("pending", "queued", "running", "waiting_source", "canceling", "publishing")


def _dsn() -> str:
    return settings.DATABASE_URL.replace("postgresql+asyncpg://", "postgresql://", 1)


async def _table_row(pipeline: str, table: str):
    meta = await asyncpg.connect(_dsn())
    try:
        return await meta.fetchrow(
            """
            SELECT p.id AS pipeline_id, p.source_connection_id, p.sink_database,
                   pt.id AS table_id, pt.source_schema, pt.source_table,
                   pt.watermark_column, pt.partition_column, pt.numeric_profile
            FROM pipelines p JOIN pipeline_tables pt ON pt.pipeline_id = p.id
            WHERE (p.name = $1 OR p.id::text = $1) AND pt.sink_table = $2
            """,
            pipeline, table,
        )
    finally:
        await meta.close()


async def _runs_in_flight(pipeline_id) -> int:
    meta = await asyncpg.connect(_dsn())
    try:
        return int(await meta.fetchval(
            "SELECT COUNT(*) FROM pipeline_runs WHERE pipeline_id=$1 AND status = ANY($2::text[])",
            pipeline_id, list(ACTIVE_RUN_STATES),
        ))
    finally:
        await meta.close()


async def _measure(row, window: str, sessions: int) -> dict[str, tuple[int, int, bool]]:
    """``{column: (integer digits, fraction digits, rounding accepted)}`` of the profiled columns
    that do not fit, measured exactly over one period at the source, split the
    way the pipeline's own job reads the table."""
    from app.core.database import AsyncSessionLocal
    from app.models.connection import Connection
    from app.services.codegen import numeric_profile as np_svc
    from app.services.codegen import source_segments as sseg

    profile = row["numeric_profile"]
    profile = (json.loads(profile) if isinstance(profile, str) else profile) or {}
    columns = profile.get("columns") or {}
    if not columns:
        return {}
    async with AsyncSessionLocal() as session:
        conn = await session.get(Connection, row["source_connection_id"])
        params = np_svc.conn_params_from_connection(conn)
        plan = await sseg.fetch_segments(conn, row["source_schema"], row["source_table"], readers=sessions)
    types = {
        c: (*np_svc.oracle_bounds(v["p"], v["s"]), bool(v.get("rounding_accepted")))
        for c, v in columns.items()
    }
    literal = window if re.fullmatch(r"-?\d+", window) else "'" + window.replace("'", "''") + "'"
    window_sql = f'"{row["watermark_column"]}" = {literal}'
    pieces = (
        [f"{window_sql} AND {sseg.predicate_for(group)}" for group in sseg.pack(plan.segments, sessions)]
        if plan.segments else [window_sql]
    )
    print(f"Đo {len(types)} cột của {row['source_schema']}.{row['source_table']} kỳ {window}: "
          f"{len(pieces)} phần song song …", flush=True)
    gate = asyncio.Semaphore(max(1, sessions))

    async def _piece(where: str) -> tuple:
        async with gate:
            sql = np_svc.build_guard_sql(row["source_schema"], row["source_table"], types, where)
            return await asyncio.to_thread(np_svc.run_guard_sync, params, sql, 3600)

    rows = await asyncio.gather(*(_piece(where) for where in pieces))
    found = np_svc.parse_guard_row(np_svc.merge_guard_rows(list(rows), len(types)), types)
    out: dict[str, tuple[int, int, bool]] = {}
    for v in found:
        fix, accepted = np_svc.best_fit_for_violation(v)
        if fix is None:
            sys.exit(f"{v['column']}: phần nguyên {v['max_int_digits']} chữ số, vượt mọi DECIMAL")
        frac = int(fix[1])
        integer = int(v["max_int_digits"] or 0) + (2 if v["overflow_rows"] else 0)
        out[v["column"]] = (max(1, min(integer, 38 - frac)), frac, bool(accepted))
        print(f"  {v['column']} NUMBER({v['p']},{v['s']}): {v['rounding_rows']} dòng dư số lẻ, "
              f"{v['overflow_rows']} dòng tràn" + (" (chấp nhận làm tròn)" if accepted else ""), flush=True)
    return out


async def _standard(row, namespace: str, table: str, fields: dict) -> dict:
    """decimal(38,18) for every bare NUMBER column of ``table`` short of 18 decimals.

    Fewer decimals only where the integer digits the table already holds
    (StarRocks MAX, not the source) need more than 20. The columns the loads
    are windowed or split by stay whole numbers; a column that is not a
    decimal stays as it is.
    """
    from pyiceberg.types import DecimalType

    from app.services.codegen import numeric_profile as np_svc
    from orchestration.assets import _numeric_heal as heal

    profile = row["numeric_profile"]
    profile = (json.loads(profile) if isinstance(profile, str) else profile) or {}
    entries = profile.get("columns") or {}
    whole = {str(c).upper() for c in (row["watermark_column"], row["partition_column"]) if c}
    columns = [
        c for c in entries
        if c.upper() not in whole
        and isinstance(fields.get(c.upper()), DecimalType)
        and fields[c.upper()].scale < np_svc.STANDARD_SCALE
    ]
    held = await heal.held_integer_digits(namespace, table, columns)
    wanted = {}
    for c in columns:
        seen = int((entries.get(c) or {}).get("int_digits") or 0)
        scale = heal.standard_scale_for(max(held.get(c, 0), seen) + np_svc._STATS_MARGIN)
        if scale > fields[c.upper()].scale:
            wanted[c] = DecimalType(38, scale)
    print(f"Kiểu chuẩn: {len(wanted)} cột NUMBER trần lên tối đa {np_svc.STANDARD_SCALE} số lẻ "
          f"(giữ số nguyên: {', '.join(sorted(whole)) or 'không'})", flush=True)
    return wanted


async def _booleans(row, fields: dict) -> dict:
    """The number each boolean column takes for what its Oracle column is read as.

    SeaTunnel created these from NUMBER(1), which keeps only 0/1. Rows already
    loaded keep the 0/1 they were written with; reload those periods if they
    must be exact.
    """
    from pyiceberg.types import BooleanType

    from app.services.codegen.source_columns import lake_number_type

    meta = await asyncpg.connect(_dsn())
    try:
        cached = await meta.fetchval(
            "SELECT columns FROM source_table_cache "
            "WHERE connection_id=$1 AND schema_name=$2 AND table_name=$3",
            row["source_connection_id"], row["source_schema"], row["source_table"],
        )
    finally:
        await meta.close()
    cached = (json.loads(cached) if isinstance(cached, str) else cached) or []
    profile = row["numeric_profile"]
    profile = ((json.loads(profile) if isinstance(profile, str) else profile) or {}).get("columns") or {}
    wanted = {}
    for col in cached:
        name = str(col.get("name") or "")
        if not isinstance(fields.get(name.upper()), BooleanType):
            continue
        new_type = lake_number_type(name, str(col.get("data_type") or "").strip().upper(), profile)
        if new_type is None:
            print(f"  {name}: nguồn {col.get('data_type')} không đổi được sang số, giữ boolean", flush=True)
            continue
        wanted[name] = new_type
    print(f"Cột boolean từ NUMBER: {len(wanted)} cột sang số", flush=True)
    return wanted


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--pipeline", required=True)
    parser.add_argument("--table", required=True)
    parser.add_argument("--wanted", nargs="*", default=[], help="COL=decimal(p,s)")
    parser.add_argument("--standard", action="store_true",
                        help="mọi cột NUMBER trần lên kiểu chuẩn decimal(38,18) (không đọc nguồn)")
    parser.add_argument("--booleans", action="store_true",
                        help="cột boolean SeaTunnel tạo từ NUMBER(1) sang kiểu số của cột nguồn")
    parser.add_argument("--measure-window", help="đo kỳ này ở nguồn để chọn kiểu")
    parser.add_argument("--sessions", type=int, default=8, help="session nguồn khi đo")
    parser.add_argument("--chunk", help="cột chia phần (mặc định: cột watermark)")
    parser.add_argument("--tag", help="yyyymmdd cho tên bảng cũ giữ lại")
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()

    from pyiceberg.types import DecimalType

    from app.core.lake_namespaces import ingest_namespace
    from app.services.codegen.numeric_profile import oracle_bounds
    from orchestration.assets import _numeric_heal as heal
    from orchestration.assets import _pipeline_run_db as db

    row = await _table_row(args.pipeline, args.table)
    if row is None:
        sys.exit(f"Không tìm thấy bảng {args.table} trong pipeline {args.pipeline}")
    namespace = row["sink_database"] or ingest_namespace()
    fields = await asyncio.to_thread(heal.iceberg_field_types, namespace, args.table)
    if fields is None:
        sys.exit(f"Không có bảng {namespace}.{args.table} trong catalog")
    changes: dict = {}
    from_booleans: set[str] = set()
    accepted: set[str] = set()
    for item in args.wanted:
        column, _, spec = item.partition("=")
        match = re.fullmatch(r"decimal\((\d+),\s*(\d+)\)", spec.strip(), re.I)
        if not match:
            sys.exit(f"Kiểu không hiểu: {item}")
        changes[column] = DecimalType(int(match.group(1)), int(match.group(2)))
    if args.standard:
        changes.update(await _standard(row, namespace, args.table, fields))
    if args.booleans:
        booleans = await _booleans(row, fields)
        changes.update(booleans)
        from_booleans = set(booleans)
    if args.measure_window:
        measured = await _measure(row, args.measure_window, args.sessions)
        held = await heal.held_integer_digits(namespace, args.table, list(measured))
        for column, (integer, frac, rounding_ok) in measured.items():
            if rounding_ok:
                # More fraction digits than any decimal holds: the next loads round
                # past this scale on purpose, and their checks must know it.
                accepted.add(column)
            wide = heal.side_table_type(fields.get(column.upper()), integer, frac, held.get(column))
            if wide is None:
                sys.exit(f"{column}: kiểu hiện có {fields.get(column.upper())} không nới được tới "
                         f"{integer} chữ số nguyên + {frac} lẻ")
            current = fields.get(column.upper())
            if isinstance(current, DecimalType) and (current.precision, current.scale) == (wide.precision, wide.scale):
                continue
            changes[column] = wide
    if not changes:
        print("Không cột nào cần đổi.")
        return
    tag = args.tag or (datetime.now(timezone.utc) + timedelta(hours=7)).strftime("%Y%m%d")
    chunk = args.chunk or row["watermark_column"]
    print(f"{namespace}.{args.table} → bảng phụ {args.table}__std_<lần> (bảng cũ giữ ở "
          f"{args.table}__old_{tag}_<lần>), chia phần theo {chunk}")
    for column, wide in changes.items():
        print(f"    {column}: {fields.get(column.upper())} → {wide}")
    if not args.apply:
        print("Chưa ghi gì (thêm --apply để chuyển bảng).")
        return
    if await _runs_in_flight(row["pipeline_id"]):
        sys.exit("Pipeline đang có run chạy; chuyển bảng sau khi run xong")

    async def _alive() -> None:
        return None

    async def _never():
        return None

    stamp = lambda: (datetime.now(timezone.utc) + timedelta(hours=7)).strftime("%H:%M:%S")  # noqa: E731
    result = await heal.retype_lake_table(
        namespace=namespace, table=args.table, tag=tag, changes=changes,
        chunk_column=chunk, max_rows=None, heartbeat=_alive, stopped=_never,
        log=lambda line: print(f"[{stamp()}] {line}", flush=True), keep_old=True,
    )
    corrections = {}
    for column, wide in changes.items():
        # The profile describes bare NUMBER columns only, and the next run locks
        # a former boolean's profile to its new decimal itself.
        if not isinstance(wide, DecimalType) or column in from_booleans:
            continue
        p, s = oracle_bounds(int(wide.precision), int(wide.scale))
        corrections[column] = {"p": p, "s": s, "origin": "sink", "rounding_accepted": column in accepted}
    await db.update_numeric_profile_columns(str(row["table_id"]), corrections)
    print(json.dumps(result, ensure_ascii=False, default=str, indent=1))


if __name__ == "__main__":
    asyncio.run(main())
