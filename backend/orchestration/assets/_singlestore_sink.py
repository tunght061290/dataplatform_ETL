"""SingleStore JDBC sink schema preflight for batch ingestion.

SeaTunnel's JDBC sink option ``generate_sink_sql=true`` creates a table only
when it does not exist.  It does not add columns to an existing table.  The
SingleStore fork deliberately ingests into an existing, flat database, so a
target may pre-date the pipeline and have an older additive schema.

This helper runs before ``TRUNCATE`` and before the SeaTunnel submission:

* missing nullable columns are added automatically while a pipeline is still
  bootstrapping (no successful run yet), or when ``auto_update_schema`` is on;
* after the first successful run, an additive change is blocked before any
  destructive full-load step when schema auto-update is off;
* extra target columns are preserved (the CUSTOMER ``COLGOV_*`` columns are a real
  example), and no table is dropped or recreated.

Do not use ``from __future__ import annotations`` in orchestration modules:
Dagster 1.8 inspects runtime annotations while loading the code location.
"""
import asyncio
import json
import re
from typing import Any, Optional

import aiomysql
import asyncpg
import structlog

from app.core.config import settings
from app.core.starrocks_dsn import parse_starrocks_dsn
from app.services.batch_schema_policy import read_schema_policy

logger = structlog.get_logger(__name__)

_SAFE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$#]*$")
_NUMBER_RE = re.compile(
    r"^(?:NUMBER|NUMERIC|DECIMAL)\s*\(\s*(\d+)\s*(?:,\s*(-?\d+)\s*)?\)$",
    re.IGNORECASE,
)
_TYPE_LENGTH_RE = re.compile(r"^[A-Z0-9_ ]+\(\s*(\d+|MAX)\s*\)$", re.I)
_STRING_SQL_TYPE_RE = re.compile(
    r"^(?:CHAR|VARCHAR|TINYTEXT|TEXT|MEDIUMTEXT|LONGTEXT)(?:\(|$)", re.I
)
_SS_TEXT_CHARSET = "utf8mb4"
_SS_TEXT_COLLATION = "utf8mb4_bin"


class SingleStoreSchemaPreflightError(RuntimeError):
    """Preflight failure with an exact message for every affected table."""

    def __init__(self, message: str, table_errors: dict[str, str]) -> None:
        super().__init__(message)
        self.table_errors = table_errors


def _disk_headroom_failures(
    rows: list[tuple[Any, Any, Any]],
    *,
    min_free_percent: float,
    min_free_gb: int,
) -> list[str]:
    """Return leaf-level capacity violations from MV_NODES values."""
    failures: list[str] = []
    absolute_mb = max(0, int(min_free_gb)) * 1024
    pct = max(0.0, min(100.0, float(min_free_percent)))
    for node_id, total_raw, available_raw in rows:
        total_mb = int(total_raw or 0)
        available_mb = int(available_raw or 0)
        required_mb = max(absolute_mb, int(total_mb * pct / 100.0))
        if total_mb <= 0 or available_mb < required_mb:
            available_pct = (
                available_mb * 100.0 / total_mb if total_mb > 0 else 0.0
            )
            failures.append(
                f"leaf {node_id}: free={available_mb / 1024:.1f}GB "
                f"({available_pct:.1f}%), required>={required_mb / 1024:.1f}GB"
            )
    return failures


def _atomic_capacity_failure(
    *,
    min_available_mb: float,
    min_total_mb: float,
    serving_size_mb: float,
    leaf_count: int,
    min_free_percent: float,
    min_free_gb: int,
    size_factor: float,
) -> Optional[str]:
    """Return a reason when a parallel candidate would consume the reserve."""
    if leaf_count <= 0:
        return "Không xác định được số leaf để ước tính dung lượng candidate"
    reserve_mb = max(
        max(0, int(min_free_gb)) * 1024,
        float(min_total_mb) * max(0.0, float(min_free_percent)) / 100.0,
    )
    estimated_per_leaf = (
        max(0.0, float(serving_size_mb))
        * max(1.0, float(size_factor))
        / leaf_count
    )
    remaining_mb = float(min_available_mb) - estimated_per_leaf
    if remaining_mb < reserve_mb:
        return (
            "Không đủ dung lượng để giữ bảng live trong lúc nạp candidate: "
            f"ước tính candidate/leaf={estimated_per_leaf / 1024:.1f}GB, "
            f"free thấp nhất sau nạp={remaining_mb / 1024:.1f}GB, "
            f"reserve yêu cầu={reserve_mb / 1024:.1f}GB"
        )
    return None


async def check_singlestore_disk_headroom() -> dict[str, float | int]:
    """Fail before TRUNCATE when any online leaf lacks safe local disk.

    ``MV_NODES`` reports physical capacity per node.  Checking the minimum,
    rather than a cluster average, matters because one full leaf can fail a
    distributed insert even when other leaves still have ample free space.
    """
    if settings.USE_ICEBERG_SINK:
        return {"leaf_count": 0, "min_available_mb": 0, "min_free_percent": 0.0}

    cfg = parse_starrocks_dsn(settings.STARROCKS_URL)
    conn = await aiomysql.connect(
        **cfg.aiomysql_kwargs(connect_timeout=15, include_db=True)
    )
    try:
        cur = await conn.cursor()
        try:
            await cur.execute(
                "SELECT ID, TOTAL_DATA_DISK_MB, AVAILABLE_DATA_DISK_MB "
                "FROM information_schema.mv_nodes "
                "WHERE UPPER(TYPE)='LEAF' AND LOWER(STATE)='online'"
            )
            rows = list(await cur.fetchall())
        finally:
            await cur.close()
    finally:
        conn.close()

    if not rows:
        raise RuntimeError(
            "Không đọc được online leaf nào từ information_schema.mv_nodes"
        )
    failures = _disk_headroom_failures(
        rows,
        min_free_percent=settings.BATCH_SINGLESTORE_MIN_FREE_DISK_PERCENT,
        min_free_gb=settings.BATCH_SINGLESTORE_MIN_FREE_DISK_GB,
    )
    if failures:
        raise RuntimeError(
            "Không đủ disk headroom an toàn trên SingleStore: "
            + "; ".join(failures)
        )
    min_available_mb = min(int(row[2] or 0) for row in rows)
    min_total_mb = min(int(row[1] or 0) for row in rows)
    min_free_percent = min(
        (int(row[2] or 0) * 100.0 / int(row[1]))
        for row in rows
        if int(row[1] or 0) > 0
    )
    return {
        "leaf_count": len(rows),
        "min_available_mb": min_available_mb,
        "min_total_mb": min_total_mb,
        "min_free_percent": min_free_percent,
    }


async def check_singlestore_atomic_publish_capacity(
    serving_tables: list[str], capacity: dict[str, Any]
) -> dict[str, Any]:
    """Ensure a candidate copy can be built without consuming disk reserve."""
    if settings.USE_ICEBERG_SINK or not serving_tables:
        return capacity
    tables = list(dict.fromkeys(_quote_ident(name).strip("`") for name in serving_tables))
    cfg = parse_starrocks_dsn(settings.STARROCKS_URL)
    from app.core.lakehouse_dsn import managed_lakehouse_database

    database = managed_lakehouse_database()
    conn = await aiomysql.connect(
        **cfg.aiomysql_kwargs(connect_timeout=15, include_db=True)
    )
    try:
        cur = await conn.cursor()
        try:
            placeholders = ", ".join(["%s"] * len(tables))
            await cur.execute(
                "SELECT COALESCE(SUM(DATA_LENGTH + INDEX_LENGTH), 0) "
                "FROM information_schema.tables "
                f"WHERE TABLE_SCHEMA=%s AND TABLE_NAME IN ({placeholders})",
                (database, *tables),
            )
            row = await cur.fetchone()
            serving_size_mb = float((row or [0])[0] or 0) / (1024 * 1024)
        finally:
            await cur.close()
    finally:
        conn.close()

    failure = _atomic_capacity_failure(
        min_available_mb=float(capacity.get("min_available_mb") or 0),
        min_total_mb=float(capacity.get("min_total_mb") or 0),
        serving_size_mb=serving_size_mb,
        leaf_count=int(capacity.get("leaf_count") or 0),
        min_free_percent=settings.BATCH_SINGLESTORE_MIN_FREE_DISK_PERCENT,
        min_free_gb=settings.BATCH_SINGLESTORE_MIN_FREE_DISK_GB,
        size_factor=settings.BATCH_SINGLESTORE_ATOMIC_SIZE_FACTOR,
    )
    if failure:
        raise RuntimeError(failure)
    capacity["atomic_serving_size_mb"] = round(serving_size_mb, 2)
    capacity["atomic_candidate_estimate_mb"] = round(
        serving_size_mb * max(1.0, settings.BATCH_SINGLESTORE_ATOMIC_SIZE_FACTOR),
        2,
    )
    return capacity


def _database_health_failure(row: tuple[Any, ...]) -> Optional[str]:
    """Return why a distributed database is unsafe for destructive DDL.

    ``MV_DISTRIBUTED_DATABASES_STATUS`` exposes partition counts, not booleans:
    a healthy database has ``online == num_partitions`` and no partition in a
    recovering/pending/transition/unrecoverable/offline state. ``replicating``
    is intentionally not rejected because healthy synchronous replicas are
    reported there as well.
    """
    (
        num_partitions,
        summary,
        online,
        recovering,
        pending,
        transition,
        unrecoverable,
        offline,
        sync_mismatch,
    ) = row
    num = int(num_partitions or 0)
    unsafe = {
        "recovering": int(recovering or 0),
        "pending": int(pending or 0),
        "transition": int(transition or 0),
        "unrecoverable": int(unrecoverable or 0),
        "offline": int(offline or 0),
    }
    reasons = [f"summary={str(summary or '').lower() or 'unknown'}"]
    if num <= 0:
        reasons.append(f"num_partitions={num}")
    if int(online or 0) != num:
        reasons.append(f"online={int(online or 0)}/{num}")
    reasons.extend(f"{name}={count}" for name, count in unsafe.items() if count)
    if bool(sync_mismatch):
        reasons.append("sync_mismatch=1")
    if (
        str(summary or "").lower() == "healthy"
        and num > 0
        and int(online or 0) == num
        and not any(unsafe.values())
        and not bool(sync_mismatch)
    ):
        return None
    return ", ".join(reasons)


async def check_singlestore_pretruncate_health() -> dict[str, Any]:
    """Check cheap capacity/partition signals before target maintenance.

    Do not run a synthetic TRUNCATE here. SingleStore online TRUNCATE waits on
    DML for the *specific target*, so an empty probe table cannot predict the
    relevant lock and only adds another distributed DDL round-trip. The real
    target TRUNCATE is serialized, bounded and exact-empty verified by
    ``truncate_full_load_targets`` before SeaTunnel can be submitted.
    """
    result: dict[str, Any] = dict(await check_singlestore_disk_headroom())
    cfg = parse_starrocks_dsn(settings.STARROCKS_URL)
    from app.core.lakehouse_dsn import managed_lakehouse_database

    lakehouse_db = managed_lakehouse_database()
    if not lakehouse_db:
        raise RuntimeError(
            "LAKEHOUSE_DATABASE chưa cấu hình — không thể kiểm tra DDL health"
        )
    timeout = max(
        1.0, float(settings.BATCH_SINGLESTORE_DDL_HEALTH_TIMEOUT_SEC)
    )
    conn = await aiomysql.connect(
        **cfg.aiomysql_kwargs(connect_timeout=15, include_db=True)
    )
    try:
        cur = await conn.cursor()
        try:
            try:
                await asyncio.wait_for(
                    cur.execute(
                        "SELECT NUM_PARTITIONS, SUMMARY, ONLINE, RECOVERING, "
                        "PENDING, TRANSITION, UNRECOVERABLE, OFFLINE, "
                        "SYNC_MISMATCH "
                        "FROM information_schema.MV_DISTRIBUTED_DATABASES_STATUS "
                        "WHERE DATABASE_NAME=%s",
                        (lakehouse_db,),
                    ),
                    timeout=timeout,
                )
                row = await cur.fetchone()
                if row is None:
                    raise RuntimeError(
                        f"Không tìm thấy database {lakehouse_db!r} trong "
                        "MV_DISTRIBUTED_DATABASES_STATUS"
                    )
                failure = _database_health_failure(tuple(row))
                if failure:
                    raise RuntimeError(
                        f"SingleStore database {lakehouse_db!r} chưa healthy: "
                        f"{failure}"
                    )
                result["database_health"] = "healthy"
            except aiomysql.OperationalError as exc:
                # Error 1227 means the application user lacks SHOW_METADATA.
                # The real target DDL below remains authoritative; do not add
                # a synthetic DDL that cannot predict target-specific locks.
                if not exc.args or int(exc.args[0]) != 1227:
                    raise
                result["database_health"] = "metadata_permission_denied"
                logger.warning(
                    "singlestore_health_view_permission_denied",
                    database=lakehouse_db,
                )
            except asyncio.TimeoutError:
                # The optional metadata view must not create the same slow
                # startup/query-storm problem avoided on Oracle. Disk capacity
                # plus the exact target DDL boundary still fail closed.
                result["database_health"] = "metadata_timeout"
                logger.warning(
                    "singlestore_health_view_timeout",
                    database=lakehouse_db,
                    timeout_seconds=timeout,
                )

        finally:
            await cur.close()
    finally:
        conn.close()
    result["ddl_probe"] = "target_truncate_authoritative"
    return result


def _json_value(value: Any, default: Any) -> Any:
    """Raw asyncpg returns JSONB as text unless a codec was registered."""
    if value is None:
        return default
    if isinstance(value, str):
        try:
            return json.loads(value)
        except (TypeError, ValueError):
            return default
    return value


def _quote_ident(value: str) -> str:
    """Validate identifiers before interpolating SingleStore DDL."""
    if not value or len(value) > 64 or not _SAFE_IDENT_RE.fullmatch(value):
        raise RuntimeError(
            f"Tên bảng/cột không hợp lệ với SingleStore: {value!r}"
        )
    return f"`{value}`"


def singlestore_column_type(
    column: dict[str, Any],
    numeric_profile: Optional[dict[str, Any]] = None,
    source_db_type: Optional[str] = None,
) -> str:
    """Map a crawled source column to a safe SingleStore additive type.

    The mapping intentionally favours types that accept every value emitted by
    the current SeaTunnel source query.  Oracle bare NUMBER columns use the
    already-computed numeric profile, which is also used by codegen CASTs.
    """
    name = str(column.get("name") or "")
    raw_type = re.sub(
        r"\s+", " ", str(column.get("data_type") or "").strip().upper()
    )
    base = raw_type.split("(", 1)[0].strip()
    source_db = (source_db_type or "").lower()

    profile = (numeric_profile or {}).get("columns", {}).get(name) or {}
    if profile:
        try:
            precision = int(profile["p"])
            scale = int(profile["s"])
        except (KeyError, TypeError, ValueError):
            precision = scale = -1
        if 1 <= precision <= 38 and 0 <= scale <= precision:
            return f"DECIMAL({precision},{scale})"

    number_match = _NUMBER_RE.match(raw_type)
    if number_match:
        precision = min(38, max(1, int(number_match.group(1))))
        scale = int(number_match.group(2) or 0)
        if scale < 0:
            precision = min(38, precision + abs(scale))
            scale = 0
        scale = min(max(0, scale), precision)
        return f"DECIMAL({precision},{scale})"

    if base in {"NUMBER", "NUMERIC", "DECIMAL"}:
        return "DECIMAL(38,4)"
    integer_types = {
        "TINYINT": "TINYINT",
        "SMALLINT": "SMALLINT",
        "MEDIUMINT": "MEDIUMINT",
        "INTEGER": "INT",
        "INT": "INT",
        "SERIAL": "INT",
        "BIGINT": "BIGINT",
        "BIGSERIAL": "BIGINT",
    }
    if base in integer_types:
        return integer_types[base]
    if base in {"BIGINT"}:
        return "BIGINT"
    if base in {
        "FLOAT", "BINARY_FLOAT", "BINARY_DOUBLE", "DOUBLE", "REAL",
    }:
        return "DOUBLE"
    if base in {"BOOLEAN", "BOOL"}:
        return "BOOL"
    length_match = _TYPE_LENGTH_RE.match(raw_type)
    length_arg = length_match.group(1) if length_match else None

    if base in {"RAW", "BINARY", "VARBINARY"} and length_arg not in (None, "MAX"):
        return f"VARBINARY({int(length_arg)})"
    if base in {"BLOB", "LONGBLOB", "LONG RAW", "BYTEA", "IMAGE"}:
        return "LONGBLOB"

    if base == "DATE":
        # Oracle DATE contains a time component; other engines' DATE does not.
        return "DATETIME" if source_db == "oracle" else "DATE"
    if base.startswith("TIMESTAMP") or base in {
        "DATETIME", "DATETIME2", "SMALLDATETIME",
    }:
        return "DATETIME(6)"
    if base.startswith("TIME"):
        return "TIME(6)"

    char_types = {
        "CHAR", "NCHAR", "CHARACTER", "VARCHAR", "NVARCHAR", "VARCHAR2",
        "NVARCHAR2", "CHARACTER VARYING",
    }
    if base in char_types:
        if length_arg in (None, "MAX"):
            return "LONGTEXT"
        # Oracle declares VARCHAR2 length in bytes on this source. SeaTunnel's
        # generated SingleStore schema reserves 4x for utf8mb4 (e.g. 30→120).
        length = int(length_arg) * (4 if source_db == "oracle" else 1)
        return f"VARCHAR({length})" if length <= 4096 else "TEXT"

    text_types = {
        "TINYTEXT": "TINYTEXT",
        "TEXT": "TEXT",
        "MEDIUMTEXT": "MEDIUMTEXT",
        "LONGTEXT": "LONGTEXT",
        "CLOB": "LONGTEXT",
        "NCLOB": "LONGTEXT",
    }
    if base in text_types:
        return text_types[base]

    # XML/JSON/geometry and unknown vendor-specific values are serialized.
    return "LONGTEXT"


def singlestore_column_definition(name: str, sql_type: str) -> str:
    """Render the canonical nullable SingleStore column DDL.

    Text collation is explicit instead of inheriting mutable cluster/database
    defaults.  Binary collation also keeps identifiers/codes case-sensitive
    and follows SingleStore's recommended fast collation path.
    """
    charset = (
        f" CHARACTER SET {_SS_TEXT_CHARSET} COLLATE {_SS_TEXT_COLLATION}"
        if _STRING_SQL_TYPE_RE.match(sql_type.strip())
        else ""
    )
    return f"{_quote_ident(name)} {sql_type}{charset} DEFAULT NULL"


def _row_value(row: Any, key: str, default: Any = None) -> Any:
    try:
        return row[key]
    except (KeyError, TypeError):
        return default


def _desired_columns(row: asyncpg.Record) -> list[tuple[str, str]]:
    # Use the same rich catalog metadata as codegen (NUMBER(p,s), VARCHAR2(n)).
    # The drift snapshot intentionally stores canonical NUMBER/VARCHAR2 only
    # and is too lossy for sink capacity checks.
    cached = _json_value(_row_value(row, "cached_source_columns"), [])
    snapshot = cached or _json_value(row["source_schema_snapshot"], [])
    profile = _json_value(row["numeric_profile"], {})
    mappings = _json_value(row["field_mappings"], [])
    source_db_type = str(_row_value(row, "source_db_type", "") or "")

    selected: Optional[set[str]] = None
    if mappings:
        selected = {
            str(mapping.get("source"))
            for mapping in mappings
            if isinstance(mapping, dict) and mapping.get("source")
        }

    desired: list[tuple[str, str]] = []
    seen: set[str] = set()
    for column in snapshot if isinstance(snapshot, list) else []:
        if not isinstance(column, dict) or not column.get("name"):
            continue
        name = str(column["name"])
        if selected is not None and name not in selected:
            continue
        folded = name.casefold()
        if folded in seen:
            continue
        seen.add(folded)
        desired.append(
            (name, singlestore_column_type(column, profile, source_db_type))
        )
    return desired


def target_type_accepts(existing: tuple, desired: str) -> bool:
    """Return whether an existing SingleStore column safely contains source values.

    This is intentionally one-way compatibility, not string equality. For
    example DECIMAL(20,4) accepts DECIMAL(18,2), and LONGTEXT accepts a
    VARCHAR(64) timestamp serialization. Narrowing is never automatic.
    """
    data_type = str(existing[1] or "").lower()
    char_len = int(existing[2]) if existing[2] is not None else None
    precision = int(existing[3]) if existing[3] is not None else None
    scale = int(existing[4]) if existing[4] is not None else None
    want = desired.upper()

    decimal_match = re.fullmatch(r"DECIMAL\((\d+),(\d+)\)", want)
    if decimal_match:
        want_p, want_s = map(int, decimal_match.groups())
        if (
            data_type in {"decimal", "numeric"}
            and precision is not None
            and scale is not None
            and scale >= want_s
            and precision - scale >= want_p - want_s
        ):
            return True
        # Exact integer targets created by SeaTunnel are safe for bounded
        # NUMBER(p,0). Conservative guaranteed decimal digits for signed ints.
        integer_digits = {
            "tinyint": 2,
            "smallint": 4,
            "mediumint": 6,
            "int": 9,
            "integer": 9,
            "bigint": 18,
        }
        return want_s == 0 and want_p <= integer_digits.get(data_type, -1)
    varchar_match = re.fullmatch(r"VARCHAR\((\d+)\)", want)
    if varchar_match:
        want_len = int(varchar_match.group(1))
        return data_type in {"tinytext", "text", "mediumtext", "longtext"} or (
            data_type in {"varchar", "char"}
            and char_len is not None
            and char_len >= want_len
        )
    text_rank = {"tinytext": 1, "text": 2, "mediumtext": 3, "longtext": 4}
    want_text = want.lower()
    if want_text in text_rank:
        return text_rank.get(data_type, 0) >= text_rank[want_text]
    binary_match = re.fullmatch(r"VARBINARY\((\d+)\)", want)
    if binary_match:
        want_len = int(binary_match.group(1))
        return data_type in {"blob", "mediumblob", "longblob"} or (
            data_type in {"binary", "varbinary"}
            and char_len is not None
            and char_len >= want_len
        )
    if want == "LONGTEXT":
        return data_type == "longtext"
    if want == "LONGBLOB":
        return data_type == "longblob"
    integer_rank = {
        "tinyint": 1, "smallint": 2, "mediumint": 3,
        "int": 4, "integer": 4, "bigint": 5,
    }
    if want.lower() in integer_rank:
        return integer_rank.get(data_type, 0) >= integer_rank[want.lower()]
    if want == "DOUBLE":
        return data_type in {"double", "float", "real"}
    if want == "BOOL":
        return data_type in {"bool", "boolean", "tinyint"}
    if want == "DATE":
        return data_type in {"date", "datetime", "timestamp"}
    datetime_match = re.fullmatch(r"DATETIME(?:\((\d+)\))?", want)
    if datetime_match:
        if data_type not in {"datetime", "timestamp"}:
            return False
        want_fsp = int(datetime_match.group(1) or 0)
        column_type = str(existing[5] or "").lower()
        fsp_match = re.search(r"\((\d+)\)", column_type)
        have_fsp = int(fsp_match.group(1)) if fsp_match else 0
        return have_fsp >= want_fsp
    time_match = re.fullmatch(r"TIME(?:\((\d+)\))?", want)
    if time_match:
        return data_type == "time"
    return str(existing[5] or "").upper() == want


def _database_url() -> str:
    return settings.DATABASE_URL.replace(
        "postgresql+asyncpg://", "postgresql://", 1
    )


async def prepare_singlestore_targets(
    pipeline_id: str, run_id: Optional[str] = None,
) -> list[str]:
    """Add safe missing target columns before a batch job can truncate/write.

    Returns human-readable ``TABLE.COLUMN TYPE`` entries that were added.
    The platform creates missing targets itself so string charset/collation
    never depends on SeaTunnel JDBC auto-DDL defaults.
    """
    if settings.USE_ICEBERG_SINK:
        return []

    meta = await asyncpg.connect(_database_url())
    try:
        rows = await meta.fetch(
            """
            SELECT p.mapping_rules,
                   EXISTS (
                     SELECT 1 FROM pipeline_runs pr
                     WHERE pr.pipeline_id=p.id
                       AND pr.status IN ('success', 'partial_success')
                   ) AS has_success,
                   pt.sink_table, pt.sink_version,
                   pt.source_schema_snapshot, pt.numeric_profile,
                   pt.field_mappings,
                   COALESCE((
                     SELECT jsonb_agg(DISTINCT bsd.column_name)
                     FROM batch_schema_drifts bsd
                     WHERE bsd.pipeline_id=p.id
                       AND COALESCE(bsd.source_schema, '')=COALESCE(pt.source_schema, '')
                       AND bsd.source_table=pt.source_table
                       AND bsd.sink_table=pt.sink_table
                       AND bsd.change_type='add_column'
                       AND bsd.resolution='accepted'
                       AND bsd.status='resolved'
                   ), '[]'::jsonb) AS accepted_columns,
                   c.db_type AS source_db_type,
                   stc.columns AS cached_source_columns
            FROM pipelines p
            JOIN pipeline_tables pt ON pt.pipeline_id=p.id
            JOIN connections c ON c.id=p.source_connection_id
            LEFT JOIN source_table_cache stc
              ON stc.connection_id=p.source_connection_id
             AND stc.schema_name=COALESCE(pt.source_schema, '')
             AND stc.table_name=pt.source_table
            WHERE p.id=$1::uuid
              AND ($2::uuid IS NULL OR EXISTS (
                    SELECT 1 FROM pipeline_table_runs ptr
                    WHERE ptr.run_id=$2::uuid
                      AND ptr.pipeline_table_id=pt.id
              ))
            ORDER BY pt.ordinal
            """,
            pipeline_id,
            run_id,
        )
    finally:
        await meta.close()

    if not rows:
        return []

    auto_update = read_schema_policy(_json_value(rows[0]["mapping_rules"], {}))[0]
    bootstrap = not bool(rows[0]["has_success"])

    lakehouse_db = settings.LAKEHOUSE_DATABASE
    if not lakehouse_db:
        raise RuntimeError(
            "LAKEHOUSE_DATABASE chưa cấu hình — không thể kiểm tra schema sink"
        )

    cfg = parse_starrocks_dsn(settings.STARROCKS_URL)
    conn = await aiomysql.connect(
        **cfg.aiomysql_kwargs(connect_timeout=30, include_db=True)
    )
    added: list[str] = []
    blocked: dict[str, list[str]] = {}
    incompatible: dict[str, list[str]] = {}
    try:
        cur = await conn.cursor()
        try:
            table_rows: list[tuple[Any, str, str]] = []
            for row in rows:
                version = int(row["sink_version"] or 1)
                base_table = str(row["sink_table"])
                table = base_table if version <= 1 else f"{base_table}_v{version}"
                _quote_ident(table)
                table_rows.append((row, base_table, table))

            # One metadata round-trip for the whole run instead of N serial
            # queries. This matters for pipelines with hundreds of tables.
            placeholders = ", ".join(["%s"] * len(table_rows))
            await cur.execute(
                "SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE, "
                "CHARACTER_MAXIMUM_LENGTH, NUMERIC_PRECISION, NUMERIC_SCALE, "
                "COLUMN_TYPE FROM information_schema.columns "
                f"WHERE TABLE_SCHEMA=%s AND TABLE_NAME IN ({placeholders})",
                (lakehouse_db, *(table for _row, _base, table in table_rows)),
            )
            existing_by_table: dict[str, dict[str, tuple]] = {}
            for column in await cur.fetchall():
                # Keep the historical target_type_accepts tuple shape:
                # (COLUMN_NAME, DATA_TYPE, CHAR_LEN, PRECISION, SCALE, COLUMN_TYPE)
                existing_by_table.setdefault(str(column[0]), {})[
                    str(column[1]).casefold()
                ] = column[1:]

            for row, base_table, table in table_rows:
                desired = _desired_columns(row)
                existing = existing_by_table.get(table, {})
                # Own CREATE TABLE instead of delegating it to SeaTunnel so
                # every text column has a deterministic Unicode/binary
                # contract.  SeaTunnel 2.3.13 does not expose a per-column DDL
                # template for JDBC generated SQL.
                if not existing:
                    if not desired:
                        blocked.setdefault(base_table, []).append(
                            f"{table}: không có metadata cột để tạo bảng đích"
                        )
                        continue
                    definitions = ", ".join(
                        singlestore_column_definition(name, sql_type)
                        for name, sql_type in desired
                    )
                    await cur.execute(
                        f"CREATE TABLE IF NOT EXISTS {_quote_ident(table)} "
                        f"({definitions}) DEFAULT CHARACTER SET {_SS_TEXT_CHARSET} "
                        f"COLLATE {_SS_TEXT_COLLATION}"
                    )
                    added.append(f"{table} (created {len(desired)} columns)")
                    continue

                missing = [
                    (name, sql_type)
                    for name, sql_type in desired
                    if name.casefold() not in existing
                ]
                accepted_columns = {
                    str(name).casefold()
                    for name in _json_value(
                        _row_value(row, "accepted_columns"), []
                    )
                    if name
                }
                rich_source_columns = _json_value(
                    _row_value(row, "cached_source_columns"), []
                )
                # A canonical drift snapshot (NUMBER/VARCHAR2 without p/s/n)
                # is enough to find missing names but not to prove capacity.
                # Skip only the type-capacity check when rich catalog metadata
                # is unavailable; otherwise it would recreate the false block
                # fixed here. The load still remains protected by source drift
                # and numeric guard.
                incompatible_rows = (
                    [
                        f"{table}.{name}: "
                        f"{existing[name.casefold()][5]} -> {sql_type}"
                        for name, sql_type in desired
                        if name.casefold() in existing
                        and not target_type_accepts(
                            existing[name.casefold()], sql_type
                        )
                    ]
                    if rich_source_columns
                    else []
                )
                if incompatible_rows:
                    incompatible.setdefault(base_table, []).extend(incompatible_rows)
                if not missing:
                    continue
                for name, sql_type in missing:
                    if not (
                        bootstrap
                        or auto_update
                        or name.casefold() in accepted_columns
                    ):
                        blocked.setdefault(base_table, []).append(
                            f"{table}.{name}"
                        )
                        continue
                    await cur.execute(
                        f"ALTER TABLE {_quote_ident(table)} "
                        f"ADD COLUMN {singlestore_column_definition(name, sql_type)}"
                    )
                    added.append(f"{table}.{name} {sql_type}")
            await conn.commit()
        finally:
            await cur.close()
    finally:
        conn.close()

    if blocked or incompatible:
        table_errors: dict[str, str] = {}
        for base_table in dict.fromkeys([*blocked, *incompatible]):
            parts: list[str] = []
            missing = blocked.get(base_table, [])
            bad_types = incompatible.get(base_table, [])
            if missing:
                sample = ", ".join(missing[:10])
                suffix = (
                    f" và {len(missing) - 10} cột khác" if len(missing) > 10 else ""
                )
                parts.append(
                    f"thiếu cột nguồn: {sample}{suffix}; bật 'Tự cập nhật schema sink'"
                )
            if bad_types:
                sample = ", ".join(bad_types[:10])
                suffix = (
                    f" và {len(bad_types) - 10} cột khác"
                    if len(bad_types) > 10 else ""
                )
                parts.append(f"kiểu cột không đủ chứa dữ liệu nguồn: {sample}{suffix}")
            table_errors[base_table] = (
                "Schema đích SingleStore " + "; ".join(parts)
                + ". Đã dừng trước TRUNCATE; dữ liệu đích chưa bị xoá."
            )

        all_details = [
            detail
            for details in [*blocked.values(), *incompatible.values()]
            for detail in details
        ]
        sample = ", ".join(all_details[:10])
        suffix = (
            f" và {len(all_details) - 10} cột khác"
            if len(all_details) > 10 else ""
        )
        raise SingleStoreSchemaPreflightError(
            "Schema đích SingleStore không tương thích dữ liệu nguồn: "
            f"{sample}{suffix}. Hệ thống đã dừng trước TRUNCATE; dữ liệu đích "
            "chưa bị xoá.",
            table_errors,
        )

    if added:
        logger.info(
            "singlestore_sink_schema_prepared",
            pipeline_id=pipeline_id,
            bootstrap=bootstrap,
            auto_update=auto_update,
            columns=added,
        )
    return added
