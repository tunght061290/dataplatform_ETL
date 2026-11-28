"""Cached column metadata for every JDBC source.

Oracle physical index flags are only usable while their health check is fresh.
Unknown flags do not prevent column/type discovery or single-reader loads.
"""
from __future__ import annotations

import asyncio
from collections.abc import Iterable
from datetime import datetime, timezone, timedelta
from typing import TYPE_CHECKING
from uuid import UUID

import structlog
from sqlalchemy import select

from app.models.catalog import SourceTableCache
from app.models.pipeline_table import PipelineTable

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncSession

    from app.models.connection import Connection

logger = structlog.get_logger()

_DICTIONARY_TIMEOUT_SEC = 30


def _checked_columns(columns, db_type):
    if db_type != "oracle":
        return columns
    result = []
    now = datetime.now(timezone.utc)
    for column in columns:
        col = dict(column)
        try:
            checked = datetime.fromisoformat(col.get("index_checked_at", ""))
            fresh = timedelta(0) <= now - checked <= timedelta(hours=24)
        except (ValueError, TypeError):
            fresh = False
        if not fresh or col.get("index_health") != "verified":
            col.update(is_indexed=False, index_health="unknown")
        result.append(col)
    return result


async def fetch_columns_by_table(
    session: AsyncSession,
    connection_id: UUID,
    tables: Iterable[PipelineTable],
    db_type: str,
) -> dict[tuple[str, str], list[dict]]:
    """Trả {(source_schema, source_table): columns} từ source_table_cache.

    Bảng chưa crawl đơn giản là vắng mặt trong dict → codegen fallback `src.*`.

    [2026-09-08] Trước đây chỉ fetch cho Oracle, từ thời codegen dùng metadata
    cột duy nhất để sinh CAST/CASE của Oracle. Nhưng `pick_split_strategy` giờ
    cũng đọc `is_primary_key`/`is_indexed`/`nullable` từ đây, nên trả `{}` cho
    MySQL/PostgreSQL/SQL Server khiến mọi bảng ở các nguồn đó rơi thẳng xuống
    Rule 4 — một reader, bất kể bảng lớn cỡ nào và có khoá hay không. Crawler
    của cả ba nguồn đều đã lưu đủ các trường này.

    Phép sinh CAST/CASE vẫn chỉ chạy cho Oracle (`_build_table_source_query`
    kiểm `db_type == "oracle"`), nên metadata thêm ở đây không đổi SQL sinh ra
    cho nguồn khác — chỉ cho phép chọn chiến lược chia dựa trên dữ kiện thật.
    """
    pairs = {(t.source_schema or "", t.source_table) for t in tables}
    if not pairs:
        return {}
    rows = (
        await session.execute(
            select(
                SourceTableCache.schema_name,
                SourceTableCache.table_name,
                SourceTableCache.columns,
            ).where(
                SourceTableCache.connection_id == connection_id,
                SourceTableCache.table_name.in_({tb for _, tb in pairs}),
            )
        )
    ).all()
    return {
        (sch or "", tb): _checked_columns(cols, db_type)
        for sch, tb, cols in rows
        if (sch or "", tb) in pairs and cols
    }


async def fetch_row_count_by_table(
    session: AsyncSession,
    connection_id: UUID,
    tables: Iterable[PipelineTable],
) -> dict[tuple[str, str], int]:
    """Trả {(source_schema, source_table): row_count_est} từ source_table_cache.

    [SS fork 2026-08-07] Codegen dùng để quyết định parallelism + có nên split
    partition không (bảng nhỏ single-thread, bảng lớn PK-split). Row count là
    ước lượng từ Oracle stats (`user_tables.num_rows`) hoặc PG `pg_class.reltuples`
    — đủ chính xác cho scaling decision (không cần COUNT(*) runtime).

    Bảng chưa crawl → vắng mặt → codegen fallback conservative (1 thread).
    """
    pairs = {(t.source_schema or "", t.source_table) for t in tables}
    if not pairs:
        return {}
    rows = (
        await session.execute(
            select(
                SourceTableCache.schema_name,
                SourceTableCache.table_name,
                SourceTableCache.row_count_est,
            ).where(
                SourceTableCache.connection_id == connection_id,
                SourceTableCache.table_name.in_({tb for _, tb in pairs}),
            )
        )
    ).all()
    return {
        (sch or "", tb): int(rc or 0)
        for sch, tb, rc in rows
        if (sch or "", tb) in pairs
    }


async def fill_uncached_oracle_columns(
    source_conn: "Connection",
    tables: Iterable[PipelineTable],
    columns_by_table: dict[tuple[str, str], list[dict]],
) -> None:
    """Read columns from the Oracle dictionary for tables the cache lacks.

    The crawler lists TABLE objects only, so a view (e.g. BSS
    BCSS.VI_KHOANMUC_TT_TRATRUOC) or a table crawled after the last refresh
    has no cache row, and codegen falls back to `src.*` — SeaTunnel's own type
    mapping, which reads NUMBER(1,0) as BOOLEAN and ignores operator numeric
    overrides. One ALL_TAB_COLUMNS query (metadata, no business rows) gives
    those tables the same explicit projection as crawled ones. Any failure
    keeps the old fallback.
    """
    if source_conn.db_type != "oracle":
        return
    missing = sorted({
        (t.source_schema or "", t.source_table)
        for t in tables
        if t.source_schema and (t.source_schema or "", t.source_table) not in columns_by_table
    })
    if not missing:
        return

    def _read() -> dict[tuple[str, str], list[dict]]:
        from app.services.catalog_crawler import _ora_type, _oracle_open_db

        found: dict[tuple[str, str], list[dict]] = {}
        db = _oracle_open_db(source_conn)
        try:
            db.call_timeout = _DICTIONARY_TIMEOUT_SEC * 1000
            cur = db.cursor()
            for schema, table in missing:
                cur.execute(
                    "SELECT column_name, data_type, data_length, data_precision, "
                    "data_scale, nullable FROM all_tab_columns "
                    "WHERE owner = :o AND table_name = :t ORDER BY column_id",
                    {"o": schema.upper(), "t": table.upper()},
                )
                cols = [
                    {
                        "name": name,
                        "data_type": _ora_type(dtype, length, precision, scale),
                        "nullable": nullable == "Y",
                        "is_primary_key": False,
                        "is_indexed": False,
                        "index_health": "unknown",
                        "is_partition_key": False,
                    }
                    for name, dtype, length, precision, scale, nullable in cur.fetchall()
                ]
                if cols:
                    found[(schema, table)] = cols
            return found
        finally:
            db.close()

    try:
        found = await asyncio.wait_for(
            asyncio.to_thread(_read), timeout=_DICTIONARY_TIMEOUT_SEC + 5
        )
    except Exception as exc:  # noqa: BLE001 — metadata only; keep the fallback
        logger.warning(
            "uncached_oracle_columns_unavailable",
            connection_id=str(source_conn.id),
            tables=[f"{s}.{t}" for s, t in missing],
            error=str(exc)[:300],
        )
        return
    columns_by_table.update(found)
    if found:
        logger.info(
            "uncached_oracle_columns_read",
            connection_id=str(source_conn.id),
            tables=[f"{s}.{t}" for s, t in found],
        )


_TARGET_READ_TIMEOUT_SEC = 20
# Rows a run's preparation copies to change a lake column's type (no heartbeat
# there; the queued-run sweeper reaps after 30 minutes). A bigger table is
# moved outside job hours: app.scripts.migrate_lake_standard_table.
_RETYPE_MAX_ROWS = 5_000_000


def _one_digit_read(name: str, data_type: str, profile: dict) -> bool:
    """Whether SeaTunnel reads the column as BOOLEAN (OracleTypeConverter: scale <= 0, one integer digit)."""
    import re

    from app.services.codegen.numeric_profile import is_bare_number

    if re.match(r"^NUMBER\(1(?:,0)?\)$", data_type):
        return True
    entry = profile.get(name) if is_bare_number(data_type) else None
    if not entry:
        return False
    try:
        p, s = int(entry["p"]), int(entry["s"])
    except (KeyError, TypeError, ValueError):
        return False
    return s <= 0 and p - s == 1


def lake_number_type(name: str, data_type: str, profile: dict):
    """The Iceberg type that holds what the Oracle number column ``data_type``
    is read as; None when that is not a number the read types exactly.

    The read's type follows SeaTunnel's narrowing of NUMBER(p,0): up to 9
    digits an int, up to 18 a long, beyond that and with a scale a decimal.
    A one-digit column becomes an int: `apply_lake_target_hints` then reads
    it as NUMBER(2,0) instead of BOOLEAN. A bare NUMBER takes its profiled
    type, or the standard decimal(38,18) the profile then locks to.
    """
    import re

    from pyiceberg.types import DecimalType, IntegerType, LongType

    from app.services.codegen.numeric_profile import (
        STANDARD_SCALE, is_bare_number, negative_scale_target, oracle_bounds,
    )

    if _one_digit_read(name, data_type, profile):
        return IntegerType()
    if is_bare_number(data_type):
        entry = profile.get(name)
        if entry:
            try:
                p, s = oracle_bounds(int(entry["p"]), int(entry["s"]))
            except (KeyError, TypeError, ValueError):
                return None
        elif data_type == "NUMBER":
            p, s = 38, STANDARD_SCALE
        else:
            return None
    elif negative_scale_target(data_type):
        p, s = negative_scale_target(data_type)
    else:
        m = re.match(r"^NUMBER\((\d+)(?:,(\d+))?\)$", data_type)
        if not m:
            return None
        p, s = int(m.group(1)), int(m.group(2) or 0)
    if s == 0 and p <= 9:
        return IntegerType()
    if s == 0 and p <= 18:
        return LongType()
    return DecimalType(min(p, 38), s)


def _type_family(data_type: str) -> str | None:
    """number, string or date for the Oracle types whose lake type is known; None otherwise."""
    import re

    data_type = (data_type or "").strip().upper()
    if re.match(r"^(NUMBER|FLOAT|BINARY_FLOAT|BINARY_DOUBLE|INTEGER)\b", data_type):
        return "number"
    if re.match(r"^(N?CHAR|N?VARCHAR2|N?CLOB|LONG)\b", data_type) and not data_type.startswith("LONG RAW"):
        return "string"
    if data_type == "DATE":
        return "date"
    return None


def lake_read_type(name: str, data_type: str, profile: dict):
    """The Iceberg type a pipeline gives a column it reads from ``data_type`` (as
    the tables it created hold them: DATE is timestamptz); None when unknown."""
    from pyiceberg.types import StringType, TimestamptzType

    family = _type_family(data_type)
    if family == "number":
        return lake_number_type(name, (data_type or "").strip().upper(), profile)
    if family == "string":
        return StringType()
    if family == "date":
        return TimestamptzType()
    return None


async def _align_lake_targets(
    wanted: list[PipelineTable],
    columns_by_table: dict[tuple[str, str], list[dict]],
    targets: dict[tuple[str, str], dict[str, object] | None],
    profiles: dict[tuple[str, str], dict],
    namespace: str,
    *,
    add_columns: bool,
) -> dict[tuple[str, str], dict[str, object] | None]:
    """Make existing lake targets hold what this run reads, as the SingleStore
    preflight does for its targets. Returns the targets as they are now.

    * A source column the target lacks is added (``add_columns``: the
      pipeline's "auto update schema"): SeaTunnel writes only the columns a
      table has, so a new source column never lands otherwise
      (BSS QT_CONGNO_CHITIET_NO TAMTHU_*, 29/10).
    * A boolean column SeaTunnel created from NUMBER(1) keeps only 0/1 and
      fails once the source holds more ("Cannot convert to boolean:
      java.math.BigDecimal", CSDH TBL_HT003_DETAIL, 02/11). It becomes the
      number the read gives — on a full load always, elsewhere when the read
      would fail (its history keeps the 0/1 it was loaded with).
    * On a full load, a column whose source changed between number and text
      since the schema snapshot takes the read's type (TBL_HT003_DETAIL.ID_TTS
      NUMBER → NVARCHAR2 'HT/2026/…': "For input string"). A column that was
      always text in a number column (an adopted copy) is left alone.

    A changed type is copied into a side table and swapped in by name
    (`retype_lake_table`), so readers keep every value until the load
    publishes. A failure, or a table over the limit, leaves it as it was.
    """
    from pyiceberg.types import BooleanType, StringType

    plans = []
    for t in wanted:
        key = (t.source_schema or "", t.source_table)
        fields = targets.get(key)
        if not fields:
            continue
        profile = profiles.get(key, {})
        full_load = getattr(t, "sync_mode", None) == "full_load"
        mapped = {
            str(m.get("source") or "").upper() for m in (getattr(t, "field_mappings", None) or [])
        }
        before = {
            str(c.get("name") or "").upper(): _type_family(str(c.get("data_type") or ""))
            for c in (getattr(t, "source_schema_snapshot", None) or [])
        }
        added, retyped = {}, {}
        for col in columns_by_table[key]:
            name = str(col.get("name") or "")
            upper = name.upper()
            if mapped and upper not in mapped:
                continue
            data_type = str(col.get("data_type") or "").strip().upper()
            target = fields.get(upper)
            if target is None:
                new_type = lake_read_type(name, data_type, profile)
                if add_columns and not mapped and new_type is not None:
                    added[upper] = new_type
                continue
            if isinstance(target, BooleanType):
                new_type = lake_read_type(name, data_type, profile)
                if new_type is not None and (
                    full_load or not _one_digit_read(name, data_type, profile)
                ):
                    retyped[upper] = new_type
                continue
            family = _type_family(data_type)
            if not full_load or before.get(upper) in (None, family):
                continue
            if family == "string" and not isinstance(target, StringType):
                retyped[upper] = StringType()
            elif family == "number" and isinstance(target, StringType):
                new_type = lake_number_type(name, data_type, profile)
                if new_type is not None:
                    retyped[upper] = new_type
        if added or retyped:
            plans.append((t, key, added, retyped))
    if not plans:
        return targets
    try:
        from orchestration.assets import _numeric_heal as heal
    except Exception as exc:  # noqa: BLE001 — the run goes on with the old read
        logger.warning("lake_target_align_unavailable", error=str(exc)[:300])
        return targets

    async def _alive() -> None:
        return None

    async def _not_stopped() -> None:
        return None

    for t, key, added, retyped in plans:
        label = f"{namespace}.{t.sink_table}"
        if added:
            shown = {c: str(v) for c, v in added.items()}
            try:
                await asyncio.to_thread(heal.add_columns, namespace, t.sink_table, added)
                await heal.refresh_starrocks(namespace, t.sink_table)
            except Exception as exc:  # noqa: BLE001 — the run goes on without them
                logger.warning("lake_columns_add_failed", table=label, columns=shown,
                               error=str(exc)[:300])
            else:
                logger.warning("lake_source_columns_added", table=label, columns=shown)
                targets[key] = {**targets[key], **added}
        if not retyped:
            continue
        shown = {c: f"{targets[key].get(c)}→{v}" for c, v in retyped.items()}
        try:
            rows = await asyncio.to_thread(heal.table_rows, namespace, t.sink_table)
            if rows > _RETYPE_MAX_ROWS:
                booleans = all(isinstance(targets[key].get(c), BooleanType) for c in retyped)
                logger.warning(
                    "lake_retype_too_large", table=label, rows=rows, columns=shown,
                    hint=(
                        "Chuyển cột ngoài giờ job: python -m app.scripts.migrate_lake_standard_table "
                        f"--pipeline {getattr(t, 'pipeline_id', '?')} --table {t.sink_table} "
                        "--booleans --apply"
                        if booleans else
                        "Bảng quá lớn để đổi kiểu trong lượt chạy; đổi cột ngoài giờ job rồi chạy lại."
                    ),
                )
                continue
            evidence = await heal.retype_lake_table(
                namespace=namespace, table=t.sink_table, tag="align", changes=retyped,
                chunk_column=None, max_rows=_RETYPE_MAX_ROWS,
                heartbeat=_alive, stopped=_not_stopped,
                log=lambda line, label=label: logger.info(
                    "lake_retype_progress", table=label, line=line,
                ),
            )
        except Exception as exc:  # noqa: BLE001 — the run goes on with the old read
            logger.warning("lake_retype_failed", table=label, columns=shown, error=str(exc)[:300])
            continue
        logger.warning(
            "lake_columns_retyped", table=label, columns=shown,
            rows=evidence.get("rows"), seconds=evidence.get("seconds"),
        )
        targets[key] = {**targets[key], **retyped}
    return targets


async def apply_lake_target_hints(
    tables: Iterable[PipelineTable],
    columns_by_table: dict[tuple[str, str], list[dict]],
    namespace: str,
    *,
    add_columns: bool = False,
) -> None:
    """Align Oracle projections with lake targets the pipeline did not create.

    A pipeline creates its Iceberg target from its own projection, so the two
    agree. A target adopted from elsewhere — the one-off Spark copies in
    `raw_daily` — keeps its own types, and SeaTunnel cannot write three
    combinations found there (BSS, 2026-09-27):

      * Oracle DATE into a string column (Jackson rejects LocalDateTime);
      * NUMBER(1,0), which SeaTunnel reads as BOOLEAN, into a decimal column;
      * NUMBER(p<=9,0), read as INT, into a long column;
      * FLOAT or bare NUMBER into a double column: the default CAST to
        NUMBER(p,s) fails on IEEE NaN bytes some apps store in NUMBER
        (CSS.DIACHI_HDTB, ORA-01438 on 29/09); BINARY_DOUBLE keeps them NaN.

    Those columns are marked so `_oracle_explicit_select` projects the target's
    type (TO_CHAR in the copy's format, or a CAST). A catalog error leaves the
    projection unchanged.

    A one-digit integer (NUMBER(1), or a bare NUMBER profiled to one digit) is
    also read as BOOLEAN, which keeps 0/1 but turns -1 and 2..9 into true
    (BSS DBTB_NHANVIEN_CS.LOAI, TTS XL_XULY.TRANGTHAIXULY, 04/10). Wherever
    the target can hold the real value — no table yet, or an int/long/decimal
    column — it is projected as a number. A column the lake already stores as
    boolean is first moved to a number where `_align_lake_targets` can; one
    it cannot keeps the old read and is logged.
    """
    import re

    wanted = [
        t for t in tables
        if (t.source_schema or "", t.source_table) in columns_by_table and t.sink_table
    ]
    if not wanted:
        return

    def _read() -> dict[tuple[str, str], dict[str, object] | None]:
        from concurrent.futures import ThreadPoolExecutor

        from pyiceberg.exceptions import NoSuchTableError

        from app.integrations.iceberg_client import get_iceberg_catalog

        catalog = get_iceberg_catalog()

        def _one(t):
            key = (t.source_schema or "", t.source_table)
            try:
                schema = catalog.load_table((namespace, t.sink_table)).schema()
            except NoSuchTableError:
                # The pipeline creates this table from its own projection.
                return key, None
            return key, {f.name.upper(): f.field_type for f in schema.fields}

        with ThreadPoolExecutor(max_workers=8) as pool:
            return dict(pool.map(_one, wanted))

    try:
        targets = await asyncio.wait_for(
            asyncio.to_thread(_read), timeout=_TARGET_READ_TIMEOUT_SEC
        )
    except Exception as exc:  # noqa: BLE001 — hints are optional
        logger.warning("lake_target_hints_unavailable", error=str(exc)[:300])
        return

    from pyiceberg.types import (
        BooleanType, DecimalType, DoubleType, IntegerType, LongType, StringType,
    )

    from app.services.codegen.numeric_profile import is_bare_number

    fixed_int = re.compile(r"^NUMBER\((\d+),0\)$")
    profiles = {
        (t.source_schema or "", t.source_table): (
            (getattr(t, "numeric_profile", None) or {}).get("columns", {})
        )
        for t in wanted
    }
    targets = await _align_lake_targets(
        wanted, columns_by_table, targets, profiles, namespace, add_columns=add_columns,
    )

    for key, fields in targets.items():
        marked = []
        lossy = []
        for col in columns_by_table[key]:
            name = str(col.get("name") or "")
            data_type = str(col.get("data_type") or "").strip().upper()
            one_digit = _one_digit_read(name, data_type, profiles.get(key, {}))
            if fields is None:
                # No target yet: create it with the column as a number.
                if one_digit:
                    col["target_cast"] = "NUMBER(2,0)"
                    marked.append(name)
                continue
            target = fields.get(name.upper())
            if target is None:
                continue
            if one_digit:
                if isinstance(target, IntegerType):
                    col["target_cast"] = "NUMBER(2,0)"
                elif isinstance(target, LongType):
                    col["target_cast"] = "NUMBER(18,0)"
                elif isinstance(target, DecimalType):
                    col["target_cast"] = f"NUMBER({target.precision},{target.scale})"
                else:
                    if isinstance(target, BooleanType):
                        lossy.append(name)
                    continue
                marked.append(name)
                continue
            m = fixed_int.match(data_type)
            if data_type == "DATE" and isinstance(target, StringType):
                col["target_projection"] = "text_date"
            elif m and int(m.group(1)) <= 9 and isinstance(target, LongType):
                col["target_cast"] = "NUMBER(18,0)"
            elif is_bare_number(data_type) and isinstance(target, DoubleType):
                col["target_cast"] = "BINARY_DOUBLE"
            else:
                continue
            marked.append(name)
        if marked:
            logger.info(
                "lake_target_hints_applied",
                table=f"{key[0]}.{key[1]}",
                columns=marked,
            )
        if lossy:
            logger.warning(
                "lake_target_boolean_number",
                table=f"{key[0]}.{key[1]}",
                columns=lossy,
                hint=(
                    "Cột NUMBER(1) đang lưu boolean trong lake: giá trị ngoài 0/1 "
                    "bị ghi thành true. Chuyển cột ngoài giờ job (python -m "
                    "app.scripts.migrate_lake_standard_table --booleans --apply) rồi nạp lại."
                ),
            )
