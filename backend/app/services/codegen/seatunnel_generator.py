"""SeaTunnel HOCON generator (M2-C + D-028 multi-table + Sprint B Iceberg sink).

Sinh config HOCON cho SeaTunnel job từ Pipeline + source Connection + tables.
- Single-table (legacy, KHÔNG còn caller production): `generate_seatunnel_hocon(pipe, source_conn)`.
- Multi-table (D-028, LIVE path): `generate_seatunnel_hocon_for_tables(pipe, source_conn,
  tables)` — render multi-source/sink array với `result_table_name=src_N`
  bind sang `source_table_name` ở sink tương ứng.

Sink switch (Sprint B / 2026-05-14, REST cutover 2026-05-26, 2-layer 2026-05-27,
[SingleStore POC 2026-07] sink JDBC SingleStore thay legacy PG):
- `use_iceberg=True`  → Iceberg (KHÔNG còn dùng trong fork này — đã xoá Bước 3,
  giữ nhánh code để dễ diff/rollback nhưng KHÔNG có test/verify nào chạy nó)
- `use_iceberg=False` → JDBC sink thẳng vào SingleStore (namespace flat, bare
  table name — trước đây là "legacy PG datalake rollback", giờ TRỞ THÀNH
  đường ingest chính của fork SS vì không còn Iceberg)
- `use_iceberg=None`  → đọc settings.USE_ICEBERG_SINK (set `false` trong
  `.env.company.ss` để mặc định route vào SingleStore)

Password KHÔNG được embed plaintext — dùng placeholder `${SOURCE_PASSWORD}` /
`${SINK_PASSWORD}` để Dagster runtime substitute (M2-D, xem
pipeline_run_service._substitute_placeholders — sink_password giờ lấy từ
LAKEHOUSE_URL/STARROCKS_URL thay vì DATALAKE_PASSWORD). Iceberg sink (nhánh
chết) lấy Lakekeeper REST coords + S3 credentials từ settings, không qua
placeholder.
"""
from collections.abc import Iterable
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from pathlib import Path

import structlog

from jinja2 import Environment, FileSystemLoader, StrictUndefined

from app.core.config import settings
from app.core.exceptions import ValidationException
from app.core.starrocks_dsn import parse_starrocks_dsn
from app.models.connection import Connection
from app.models.pipeline import Pipeline
from app.models.pipeline_table import PipelineTable
from app.services.batch_schema_policy import read_schema_policy
from app.services.source_filter import validate_source_filter

from . import oracle_rowid as orowid
from . import partition_values as pv
from . import read_plan as rp
from . import source_segments as sseg
from . import split_bounds as sb
from . import wave_planner
from .ingest_metadata import build_transform as _build_ingest_transform
from .ingest_metadata import stage_names as _ingest_stage_names
from .source_sessions import cached_session_limit as source_session_limit
from ._jdbc import jdbc_driver, jdbc_source_properties, jdbc_url

logger = structlog.get_logger()

_TEMPLATE_DIR = Path(__file__).parent / "templates"
_env = Environment(
    loader=FileSystemLoader(str(_TEMPLATE_DIR)),
    undefined=StrictUndefined,
    keep_trailing_newline=True,
)
_TEMPLATE_NAME = "seatunnel_job.hocon.j2"
_TEMPLATE_ICEBERG = "seatunnel_iceberg_sink.hocon.j2"
# [081 / 2026-06-10] Non-JDBC sources → Iceberg sink. Template chia theo
# plugin_name vì option shape khác nhau (LocalFile/S3File path/format, Http
# url/method/schema). Sink Iceberg dùng chung config từ _iceberg_rest_config.
_TEMPLATE_HTTP_ICEBERG = "seatunnel_http_iceberg.hocon.j2"
_TEMPLATE_FILE_ICEBERG = "seatunnel_file_iceberg.hocon.j2"


def _iceberg_rest_config() -> dict[str, str]:
    """Build Iceberg REST catalog config block for SeaTunnel sink templates.

    Returns a dict the JSON template consumes via `iceberg.*` placeholders.
    Keys: rest_uri, rest_warehouse, rest_token, s3_endpoint, s3_access_key,
    s3_secret_key.
    """
    # Credentials are placeholders: the Dagster op resolves them in memory
    # when it submits the job (app.services.pipeline_secrets), so neither the
    # stored job config nor Dagster's run storage ever holds them.
    return {
        "rest_uri": settings.ICEBERG_REST_URI,
        "rest_warehouse": settings.ICEBERG_REST_WAREHOUSE,
        "rest_token": "${ICEBERG_REST_TOKEN}" if settings.ICEBERG_REST_TOKEN else "",
        "s3_endpoint": settings.S3_ENDPOINT,
        "s3_access_key": "${S3_ACCESS_KEY}",
        "s3_secret_key": "${S3_SECRET_KEY}",
    }


def _escape_double_quote(s: str) -> str:
    """Escape `"` và `\\` cho HOCON string (không hỗ trợ multi-line)."""
    return s.replace("\\", "\\\\").replace('"', '\\"').replace("\n", " ").replace("\r", " ")


# [2026-06-23] Đã bỏ `_metadata_columns_sql` (3 cột _source_connection /
# _source_schema / _ingested_at). Sink Iceberg raw giữ schema 1:1 với source;
# audit info lấy từ pipeline_runs / pipeline_table_runs (sink_table +
# started_at). Bảng đã tạo có 3 cột này vẫn ingest được (extra cols được skip
# bởi SeaTunnel sink mapper); không cần migrate Iceberg schema thủ công.


# [2026-06-11 OCDM decimal overflow → numeric fidelity] Oracle NUMBER KHÔNG
# khai báo precision: SeaTunnel JDBC source (và Iceberg sink auto-create) mặc
# định DECIMAL(38,18) → chỉ 20 chữ số nguyên; data BI thật 31-33 chữ số →
# crash. Hằng (38,6) cũng sai nốt (key 33 digit tràn — run b4c38dcd). Kiểu
# đúng phải đo per-column từ data thật → `pipeline_tables.numeric_profile`
# (xem codegen/numeric_profile.py). Fallback (38,6) CHỈ khi chưa profile
# (legacy/cosmetic hocon) — run thật luôn profile trước ở trigger.
_ORA_BARE_NUMBER_CAST = "NUMBER(38,18)"  # numeric_profile.STANDARD_SCALE


def _source_read_timeout_ms(source_conn: Connection) -> int:
    """Resolve a guarded per-connection batch read timeout.

    Complex Oracle views can legitimately spend more than the platform-wide
    ten-minute default before returning their first JDBC batch.  Raising the
    reader count does not help that plan and adds source load, so allow an
    explicit connection policy in ``extra.batch_read_timeout_ms``.  Keep a
    strict range so malformed metadata cannot silently create an unbounded
    socket wait.
    """
    extra = getattr(source_conn, "extra", None) or {}
    raw = extra.get("batch_read_timeout_ms")
    if raw in (None, ""):
        return int(settings.JDBC_SOURCE_READ_TIMEOUT_MS)
    try:
        value = int(raw)
    except (TypeError, ValueError) as exc:
        raise ValidationException(
            "connection.extra.batch_read_timeout_ms phải là số nguyên mili-giây"
        ) from exc
    if value < 30_000 or value > 14_400_000:
        raise ValidationException(
            "connection.extra.batch_read_timeout_ms phải trong khoảng "
            "30000..14400000 mili-giây"
        )
    return value


def _discrete_equality_union(source_conn: Connection) -> bool:
    """Opt in after measuring an Oracle view whose IN-list plan is expensive.

    Each reader retains its session budget but reads disjoint equality
    branches. Per-value measured costs then describe the work actually sent
    to Oracle, rather than assuming an IN-list has the same execution plan.
    """
    mode = (getattr(source_conn, "extra", None) or {}).get(
        "batch_discrete_query_mode", "in"
    )
    if mode not in {"in", "equality_union"}:
        raise ValidationException("batch_discrete_query_mode phải là in hoặc equality_union")
    if mode == "equality_union" and source_conn.db_type != "oracle":
        raise ValidationException("equality_union chỉ hỗ trợ nguồn Oracle")
    return mode == "equality_union"


def _oracle_text_serialization_expr(name: str, data_type: str) -> str | None:
    """Return an Oracle expression that exposes complex types as text.

    SeaTunnel's JDBC source initializes by reading `PreparedStatement` metadata.
    Oracle object/opaque columns (notably MDSYS.SDO_GEOMETRY) surface as
    STRUCT/OPAQUE and can fail source factory initialization before any rows are
    read. For the few complex types we can serialize losslessly enough for raw
    ingest, project a CLOB/VARCHAR value so SeaTunnel sees a string column.
    """
    q = f'src."{name}"'
    base = (data_type or "").strip().lower().split("(")[0].strip()
    if base.endswith("sdo_geometry"):
        return (
            f"CASE WHEN {q} IS NOT NULL "
            f"AND SDO_GEOM.VALIDATE_GEOMETRY_WITH_CONTEXT({q}, 0.005) = 'TRUE' "
            f"THEN SDO_UTIL.TO_WKTGEOMETRY({q}) ELSE NULL END AS \"{name}\""
        )
    if base.endswith("xmltype"):
        return f'XMLSERIALIZE(CONTENT {q} AS CLOB) AS "{name}"'
    if base == "json":
        return f'JSON_SERIALIZE({q} RETURNING CLOB) AS "{name}"'
    return None


def _oracle_singlestore_temporal_expr(name: str, data_type: str) -> str | None:
    """Project Oracle temporal values into SingleStore's representable domain.

    Oracle DATE/TIMESTAMP accepts years below 1000; SingleStore DATETIME does
    not.  Preserve every source row and every valid value, mapping only an
    unrepresentable temporal cell to NULL.  This is a projection rule, never a
    WHERE predicate, so filtered snapshots retain their exact source row count.
    """
    q = f'src."{name}"'
    normalized_type = (data_type or "").strip().upper()
    if normalized_type != "DATE" and not normalized_type.startswith("TIMESTAMP"):
        return None
    safe_value = (
        f"SYS_EXTRACT_UTC({q})"
        if normalized_type.startswith("TIMESTAMP") and "TIME ZONE" in normalized_type
        else q
    )
    return (
        f"CASE WHEN {q} IS NOT NULL "
        f"AND EXTRACT(YEAR FROM {q}) < 1000 THEN NULL "
        f"ELSE {safe_value} END AS \"{name}\""
    )


def _oracle_explicit_select(
    cached_columns: list[dict],
    numeric_profile: dict | None = None,
    *,
    singlestore_temporal_compat: bool = False,
    table_ordinal: int | None = None,
) -> str:
    """Build select-list tường minh từ cột crawl (source_table_cache) cho
    Oracle. Quote identifier (tên cột từ dba_tab_columns đã đúng case —
    thường UPPERCASE). Per-column:
      - bare NUMBER/FLOAT → CAST NUMBER(p,s) theo numeric_profile (đo từ
        data thật); chưa profile → (38,6) legacy. Every profiled type is
        checked value by value as it is read (`numeric_profile.oracle_number_cast`)
        when the table's ordinal is known to name it in the error. A column
        projected for its lake target (`target_projection`/`target_cast`)
        keeps that projection: it decides the type SeaTunnel reads.
      - NUMBER(p,-s) scale âm → CAST NUMBER(min(38,p+|s|),0) — không CAST thì
        driver clamp scale=0 mất |s| chữ số cuối.
      - TIMESTAMP WITH [LOCAL] TIME ZONE → SYS_EXTRACT_UTC() — instant UTC
        deterministic (driver tự convert theo session tz = không tái lập).
      - còn lại giữ nguyên.
    """
    from app.services.codegen.numeric_profile import (
        assert_code,
        asserted_columns,
        is_bare_number,
        negative_scale_target,
        oracle_number_cast,
        rounding_accepted,
    )

    prof_cols: dict = (numeric_profile or {}).get("columns", {})
    checked = (
        asserted_columns(numeric_profile) if table_ordinal is not None else []
    )
    parts: list[str] = []
    for c in cached_columns:
        name = (c.get("name") or "").replace('"', "")
        if not name:
            continue
        data_type = (c.get("data_type") or "").strip().upper()
        text_expr = _oracle_text_serialization_expr(name, data_type)
        if text_expr:
            parts.append(text_expr)
            continue
        if singlestore_temporal_compat:
            temporal_expr = _oracle_singlestore_temporal_expr(name, data_type)
            if temporal_expr:
                parts.append(temporal_expr)
                continue
        # [2026-09-27] Set by `apply_lake_target_hints` only when an existing
        # lake target (not created by this pipeline) stores the column in a
        # type the default projection cannot be written into.
        if c.get("target_projection") == "text_date":
            parts.append(
                f"TO_CHAR(src.\"{name}\", 'YYYY-MM-DD HH24:MI:SS') AS \"{name}\""
            )
            continue
        if c.get("target_cast"):
            parts.append(f'CAST(src."{name}" AS {c["target_cast"]}) AS "{name}"')
            continue
        neg = negative_scale_target(data_type)
        if is_bare_number(data_type):
            entry = prof_cols.get(name)
            if entry:
                code = (
                    assert_code(table_ordinal, checked.index(name))
                    if name in checked else None
                )
                expr = oracle_number_cast(
                    name, entry["p"], entry["s"], code,
                    check_scale=not rounding_accepted(entry),
                )
                parts.append(f'{expr} AS "{name}"')
                continue
            elif data_type == "NUMBER":
                cast_t = _ORA_BARE_NUMBER_CAST
            else:
                # FLOAT chưa profile: giữ legacy (không CAST) — tránh đổi
                # hành vi pipeline cũ đang chạy FLOAT→DOUBLE.
                parts.append(f'src."{name}"')
                continue
            parts.append(f'CAST(src."{name}" AS {cast_t}) AS "{name}"')
        elif neg:
            parts.append(
                f'CAST(src."{name}" AS NUMBER({neg[0]},{neg[1]})) AS "{name}"'
            )
        elif data_type.startswith("TIMESTAMP") and "TIME ZONE" in data_type:
            parts.append(f'SYS_EXTRACT_UTC(src."{name}") AS "{name}"')
        else:
            parts.append(f'src."{name}"')
    return ", ".join(parts)


def _build_source_query(pipe: Pipeline, source_slug: str = "") -> str:
    """Legacy: build SQL từ pipe.* fields (single-table)."""
    cols: list[str] = []
    for m in pipe.field_mappings or []:
        src = m.get("source")
        if src and src not in cols:
            cols.append(src)
    # [2026-06-09 fix ORA-00923] Oracle/SQL Server cấm `SELECT *, <col>`. Khi không
    # có field_mappings (SELECT *), qualify star bằng table alias `src` →
    # `SELECT src.*, <meta> FROM <tbl> src` (hợp lệ trên mọi DB). Cột explicit giữ
    # nguyên (Oracle chấp nhận `SELECT c1, c2, <meta> FROM tbl`).
    base_table = (
        f"{pipe.source_schema}.{pipe.source_table}"
        if pipe.source_schema else pipe.source_table
    )
    if cols:
        select_list = ", ".join(cols)
        table_ref = base_table
    else:
        select_list = "src.*"
        table_ref = f"{base_table} src"
    # [2026-06-23] BỎ provenance cols (_source_connection/_source_schema/
    # _ingested_at) — sink Iceberg raw giữ schema 1:1 với source, audit info
    # đã có trong pipeline_runs/pipeline_table_runs (sink_table + started_at).

    where_parts: list[str] = []
    if pipe.where_filter:
        where_parts.append(f"({pipe.where_filter})")
    if pipe.sync_mode == "incremental" and pipe.watermark_column:
        where_parts.append(
            f"{pipe.watermark_column} > '${{LAST_WATERMARK}}'"
        )
    sql = f"SELECT {select_list} FROM {table_ref}"
    if where_parts:
        sql += " WHERE " + " AND ".join(where_parts)
    return sql


_PG_TZ_TYPES = ("timestamp with time zone", "timestamptz")


def _pg_quote(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


def _pg_select_list(
    columns: list[dict], wanted: list[str] | None = None,
) -> str | None:
    """Explicit PostgreSQL projection that reads `timestamptz` as UTC `timestamp`.

    SeaTunnel 2.3.13 reads timestamptz as `OffsetDateTime`, creates the Iceberg
    column as STRING, and its row converter then fails on every row ("Java 8
    date/time type OffsetDateTime not supported", found 30/11/2026). Shifting to
    UTC in the query keeps a real timestamp in the Lake. The JDBC session runs
    in UTC (SeaTunnel's JVM zone), so the `col > '<watermark>'` cursor still
    compares like with like.

    None when there is nothing to rewrite (no tz column, or a mapped column
    missing from the cache) — the caller keeps its plain projection.
    """
    by_name = {str(c.get("name") or ""): c for c in columns}
    names = wanted if wanted else [str(c.get("name") or "") for c in columns]
    if not names or any(n not in by_name for n in names):
        return None
    def is_tz(col: dict) -> bool:
        return str(col.get("data_type") or "").strip().lower() in _PG_TZ_TYPES
    if not any(is_tz(by_name[n]) for n in names):
        return None
    parts = []
    for n in names:
        q = _pg_quote(n)
        parts.append(f"(src.{q} AT TIME ZONE 'UTC') AS {q}" if is_tz(by_name[n]) else f"src.{q}")
    return ", ".join(parts)


def _build_table_source_query(
    table: PipelineTable,
    pipeline_sync_mode: str,
    source_slug: str = "",
    db_type: str = "",
    cached_columns: list[dict] | None = None,
    singlestore_temporal_compat: bool = False,
    extra_where: str | None = None,
    physical_scope: orowid.PhysicalSlice | None = None,
) -> str:
    """D-028 + D-056: build SQL từ 1 PipelineTable row.

    `extra_where` là predicate phân vùng rời rạc (xem
    `codegen/partition_values.py`) — AND vào WHERE gốc. Nó nằm TRONG câu query
    nên source optimizer pushdown được; range split của SeaTunnel thì không vì
    query bị bọc trong `SELECT * FROM (...) WHERE col BETWEEN ?`.

    [D-056 / 2026-05-14] Per-table sync_mode: đọc `table.sync_mode` trước —
    fall back về pipeline-level chỉ khi row mới chưa có (legacy data
    pre-migration 010). Mỗi table có placeholder watermark riêng
    `${LAST_WATERMARK__sink_<table>}` để Dagster runtime substitute per-table
    giá trị từ state — KHÔNG còn share 1 ${LAST_WATERMARK} chung.

    [D-056 Phase 2 / 2026-05-14] delete_handling:
    - 'none' (default): không thay đổi gì.
    - 'soft': KHÔNG đổi WHERE/SELECT vì field_mappings=[] đã SELECT * — cột
      signal (is_deleted/deleted_at) tự nhiên flow xuống sink. Nếu Phase 3
      thêm explicit field_mappings, cần auto-append signal column.
    - 'hard': validator service từ chối từ trước → không gặp ở đây.
    Comparator `>` là cursor monotonic. Sau failed/canceled, Dagster xóa tail
    `> committed watermark` trước khi submit lại vì JDBC sink là APPEND_DATA.
    """
    cols: list[str] = []
    for m in table.field_mappings or []:
        src = m.get("source")
        if src and src not in cols:
            cols.append(src)
    # [2026-06-09 fix ORA-00923] Oracle/SQL Server cấm `SELECT *, <col>` — qualify
    # star bằng alias `src` khi SELECT *. Xem _build_source_query.
    base_table = (
        f"{table.source_schema}.{table.source_table}"
        if table.source_schema else table.source_table
    )
    if physical_scope is not None:
        if db_type != "oracle":
            raise ValidationException("Dải ROWID vật lý chỉ hỗ trợ nguồn Oracle.")
        # Physical scopes come from the Oracle dictionary. Quote each native
        # identifier rather than treating a partition name as a WHERE value.
        def quoted_identifier(value: str) -> str:
            if not isinstance(value, str) or not value or "\x00" in value:
                raise ValidationException("Định danh nguồn Oracle không hợp lệ.")
            return '"' + value.replace('"', '""') + '"'

        base_table = ".".join(
            quoted_identifier(value)
            for value in (table.source_schema, table.source_table) if value
        ) + orowid.scope_suffix(physical_scope.scope_kind, physical_scope.scope_name)
    if cols:
        select_list = ", ".join(cols)
        table_ref = base_table
        if db_type == "oracle" and cached_columns:
            by_name = {str(c.get("name") or "").casefold(): c for c in cached_columns}
            selected = [by_name.get(c.strip('"').casefold()) for c in cols]
            if all(c is not None for c in selected):
                select_list = _oracle_explicit_select(
                    selected, numeric_profile=getattr(table, "numeric_profile", None),
                    singlestore_temporal_compat=singlestore_temporal_compat,
                    table_ordinal=getattr(table, "ordinal", None),
                )
                table_ref = f"{base_table} src"
        elif db_type == "postgresql" and cached_columns and not singlestore_temporal_compat:
            explicit = _pg_select_list(cached_columns, [c.strip('"') for c in cols])
            if explicit:
                select_list = explicit
                table_ref = f"{base_table} src"
    else:
        select_list = "src.*"
        table_ref = f"{base_table} src"
        # [2026-06-11] Oracle + có metadata crawl → select tường minh với
        # CAST bare-NUMBER theo numeric_profile đo từ data thật (xem
        # _oracle_explicit_select + codegen/numeric_profile.py). Cache
        # thiếu/rỗng → giữ src.* như cũ (fail-safe, hành vi không đổi).
        if db_type == "oracle" and cached_columns:
            explicit = _oracle_explicit_select(
                cached_columns,
                numeric_profile=getattr(table, "numeric_profile", None),
                singlestore_temporal_compat=singlestore_temporal_compat,
                table_ordinal=getattr(table, "ordinal", None),
            )
            if explicit:
                select_list = explicit
        elif db_type == "postgresql" and cached_columns and not singlestore_temporal_compat:
            explicit = _pg_select_list(cached_columns)
            if explicit:
                select_list = explicit
    if physical_scope is not None:
        # A mapping without cached metadata used to omit the alias. ROWID
        # predicates and projected expressions must share the same base alias.
        table_ref = f"{base_table} src"
    # [2026-06-23] BỎ provenance cols (_source_connection/_source_schema/
    # _ingested_at) — sink Iceberg raw giữ schema 1:1 với source.

    where_parts = [
        part for part in (
            build_table_where(table, pipeline_sync_mode),
            (extra_where or "").strip(),
        ) if part
    ]
    # Physical slices read blocks, never an index: same default hint as Sqoop's
    # Oracle connector (`NO_INDEX(t)`). Without it a narrow projection can turn
    # a ROWID range into a fast full scan of a whole index (SS 05/11/2026: 111 s
    # for a 30-block range).
    hint = "/*+ NO_INDEX(src) */ " if physical_scope is not None else ""
    sql = f"SELECT {hint}{select_list} FROM {table_ref}"
    if where_parts:
        sql += " WHERE " + " AND ".join(where_parts)
    return sql


def _column_is_nullable(
    cached_columns: list[dict] | None, column: str | None,
) -> bool:
    """Whether the crawler recorded this column as nullable.

    Unknown (table not crawled, or column absent) returns False: without
    metadata there is nothing to act on, and inventing a NULL reader for every
    uncrawled table would spend source sessions on a guess.
    """
    return _column_nullability(cached_columns, column) is True


def _column_nullability(
    cached_columns: list[dict] | None, column: str | None,
) -> bool | None:
    """True nullable, False explicitly NOT NULL, None absent/unknown."""
    name = (column or "").strip().strip('"').casefold()
    if not name:
        return False
    for col in cached_columns or []:
        if str(col.get("name") or "").casefold() == name:
            value = col.get("nullable")
            return value if isinstance(value, bool) else None
    return None


_INTEGER_DATA_TYPES = ("integer", "int", "bigint", "smallint", "tinyint")


def _column_will_be_integer(
    col: dict, table_numeric_profile: dict | None,
) -> bool:
    """Có dám ép cột này làm partition_column không?

    SeaTunnel `FixedChunkSplitter` chỉ chấp nhận INTEGER/LONG (decimal scale=0).
    Cột bị CAST sang `NUMBER(p, s>0)` ở `_oracle_explicit_select` → SeaTunnel
    sees DecimalType(p, s>0) → fail với `COMMON-06 DecimalType containing
    decimals: <s> Unable to support` (sự cố run 19 ngày 2026-06-25).

    OK khi:
      - data_type là INT/BIGINT/SMALLINT… nguyên gốc (không cast).
      - data_type là `NUMBER(p, 0)` — codegen không CAST (giữ nguyên).
      - data_type là bare NUMBER + profile có scale=0.

    KHÔNG OK khi:
      - bare NUMBER + chưa profile → cast NUMBER(38,6) = scale 6 ≠ 0.
      - bare NUMBER + profile scale>0 → cast NUMBER(p, s>0).
      - FLOAT/DECIMAL/NUMERIC scale>0.
    """
    data_type = (col.get("data_type") or "").strip().upper()
    base = data_type.split("(")[0].strip().lower().removesuffix(" unsigned")

    if any(base == p for p in _INTEGER_DATA_TYPES):
        return True

    name = col.get("name") or ""
    prof = (table_numeric_profile or {}).get("columns", {}).get(name)
    if base in {"number", "decimal", "numeric"} and prof and int(prof.get("s", 0)) == 0:
        return True

    # NUMBER(p, 0) — explicit scale 0, codegen không CAST (xem
    # `is_bare_number` trong numeric_profile.py).
    import re as _re
    m = _re.fullmatch(r"(?:NUMBER|DECIMAL|NUMERIC)\s*\(\s*(\d+)\s*,\s*0\s*\)(?: UNSIGNED)?", data_type)
    if m:
        return True

    return False


# [SS fork 2026-08-07] Threshold: bảng < 500K row → single-thread (overhead
# split + MIN/MAX > benefit song song). Chuẩn tham chiếu Airbyte/Fivetran/
# Spark JDBC (Spark khuyến nghị >1M mới cân nhắc partition; ta lấy 500K nới
# tay cho batch analytics VN).
_PARTITION_MIN_ROWS = 500_000
# Bound generated physical-reader SQL before it reaches Oracle's parser.
# This is independent from the planner's chunk cap: wide projections repeat
# once per UNION branch and can otherwise turn a small plan into a huge SQL.
_ORACLE_ROWID_SQL_MAX_BYTES = 512_000

# Size tiers are only an upper bound on useful splits.  The effective count is
# always min(tier, the operator-configured reader budget); size never grants
# permission to increase source concurrency by itself.
_PARALLELISM_TIERS: list[tuple[int, int]] = [
    (5_000_000, 2),      # 500K - 5M → 2 threads
    (50_000_000, 4),     # 5M - 50M → 4
    (10 ** 12, 8),       # 50M+ can use up to 8 only after an explicit setting
]


def pick_split_strategy(
    table: PipelineTable,
    cached_columns: list[dict] | None,
    pipeline_partition_column: str | None,
    *,
    row_count_est: int = 0,
    sync_mode: str | None = None,
    db_type: str = "",
    reader_limit: int | None = None,
    partition_strategy: str | None = None,
    partition_count: int = 0,
) -> tuple[str, str | None, int]:
    """[SS fork 2026-08-07] Chọn chiến thuật split cho 1 bảng.

    Trả `(strategy, split_key, n_shards)`:
      - `("none", None, 1)`: single-thread reader (Rule 1/2/4)
      - `("column", "COL", N)`: SeaTunnel FixedChunkSplitter với partition_column
        (Rule 3/3.5 — PK integer hoặc indexed integer)
    Tables without a safe numeric key stay single-reader. In particular, do
    not synthesize Oracle ROWID hashing: ROWID is not projected through the
    generated query wrapper and physical-row hashing is not a stable logical
    partition contract for a reload.
    """
    # An explicit partition column is an operator-approved range split.  Its
    # reader count must not be reduced by missing/stale catalog row estimates
    # (views commonly have no useful NUM_ROWS).  The connection session guard
    # below remains the hard upper bound for total load.
    if pipeline_partition_column:
        _assert_operator_split_column(table, cached_columns, pipeline_partition_column)
        n_shards = max(1, int(reader_limit or 1))
        if n_shards <= 1:
            return ("none", None, 1)
        return ("column", pipeline_partition_column, n_shards)

    n_shards = _shard_count_for(row_count_est)
    if reader_limit is not None:
        # `Pipeline.parallelism` is an operator/source-DB load budget, not an
        # "auto" sentinel.  In particular, never turn an explicit 1 into 8
        # merely because stale whole-table statistics say the table is large.
        # Incremental runs may only read a handful of recent partitions and
        # source I/O headroom cannot be inferred from row_count.
        n_shards = min(n_shards, max(1, int(reader_limit)))
    if n_shards <= 1:
        return ("none", None, 1)

    plan = plan_table_read(
        table,
        cached_columns,
        row_count_est=row_count_est,
        reader_budget=n_shards,
        sync_mode=sync_mode,
        partition_strategy=partition_strategy,
        partition_count=partition_count,
    )
    if plan.strategy == "single":
        return ("none", None, 1)
    # A discrete fan-out needs its value domain resolved against the source
    # before the job is rendered, which only happens for a table that declares
    # one. Until the operator accepts the suggestion the run keeps the range
    # split it would have had — the recommendation is surfaced by the wizard,
    # never applied behind the operator's back mid-run.
    return ("column", plan.key, plan.readers)


def plan_table_read(
    table: PipelineTable,
    cached_columns: list[dict] | None,
    *,
    row_count_est: int,
    reader_budget: int,
    sync_mode: str | None = None,
    partition_strategy: str | None = None,
    partition_count: int = 0,
) -> rp.ReadPlan:
    """Full read plan for one table, evidence included.

    Separate from `pick_split_strategy` because the wizard needs the reasoning
    and the domain suggestion, while the renderer only needs the three-tuple.
    """
    cols = cached_columns or []
    projected = {
        str(m.get("source") or "").strip().strip('"').casefold()
        for m in getattr(table, "field_mappings", None) or [] if m.get("source")
    }
    if projected:
        cols = [c for c in cols if str(c.get("name") or "").casefold() in projected]
    profile = getattr(table, "numeric_profile", None)
    effective_mode = sync_mode or getattr(table, "sync_mode", None) or "full_load"
    return rp.plan_read(
        columns=cols,
        row_count=row_count_est,
        reader_budget=reader_budget,
        sync_mode=effective_mode,
        watermark_column=getattr(table, "watermark_column", None),
        partition_strategy=partition_strategy,
        partition_count=partition_count,
        is_integer=lambda c: _column_will_be_integer(c, profile),
    )


def _assert_operator_split_column(table, cached_columns, column: str) -> None:
    """Fail an operator-chosen split column here rather than inside the engine.

    Rule 0 skips every automatic eligibility check, so a renamed or misspelt
    column reaches SeaTunnel and dies there with `Partitioned column(%s) don't
    exist in the table columns` — after the job is submitted, and for a full
    load after the target has already been dropped. The catalog knows the
    answer at trigger time; the same check on data type is what keeps the run
    from failing later with `DecimalType containing decimals ... Unable to
    support`, since FixedChunkSplitter only accepts a scale-0 numeric.
    """
    projected = {
        str(m.get("source") or "").strip().strip('"').casefold()
        for m in getattr(table, "field_mappings", None) or [] if m.get("source")
    }
    if projected and str(column).strip().strip('"').casefold() not in projected:
        raise ValidationException(
            f"Cột phân vùng {column!r} không có trong các cột được đọc sau mapping. "
            "Thêm cột vào mapping hoặc bỏ cột phân vùng để chọn khóa phù hợp."
        )
    cols = cached_columns or []
    if not cols:
        # No cached metadata to check against; the engine's own validation
        # stays the backstop rather than blocking on missing catalog data.
        return
    wanted = str(column).strip().strip('"').casefold()
    match = next(
        (c for c in cols if str(c.get("name") or "").casefold() == wanted), None
    )
    # Callers range from ORM rows to the lightweight objects wave planning
    # builds, so the label is best-effort and never the reason this raises.
    label = "{}.{}".format(
        getattr(table, "source_schema", "") or "",
        getattr(table, "source_table", "") or "?",
    ).strip(".")
    if match is None:
        available = ", ".join(str(c.get("name")) for c in cols[:12])
        raise ValidationException(
            f"Cột phân vùng {column!r} không có trong bảng {label}. "
            f"Các cột đang có: {available}"
            f"{'…' if len(cols) > 12 else ''}."
        )
    if not _column_will_be_integer(match, getattr(table, "numeric_profile", None)):
        raise ValidationException(
            f"Cột phân vùng {column!r} của bảng {label} kiểu "
            f"{match.get('data_type')!r} không chia dải được: SeaTunnel chỉ nhận "
            "số nguyên (scale 0) cho partition_column. Bỏ trống cột phân vùng "
            "để hệ thống chọn khóa nguyên phù hợp hoặc đọc bằng một reader."
        )


def _shard_count_for(row_count_est: int) -> int:
    """Chọn số partition theo tier row_count cho safe column split."""
    if row_count_est <= 0:
        return 2  # default modest khi chưa biết size
    for threshold, n in _PARALLELISM_TIERS:
        if row_count_est <= threshold:
            return n
    return _PARALLELISM_TIERS[-1][1]


def pick_partition_column(
    table: PipelineTable,
    cached_columns: list[dict] | None,
    pipeline_partition_column: str | None,
    *,
    row_count_est: int = 0,
    sync_mode: str | None = None,
) -> str | None:
    """Tự chọn `partition_column` cho 1 PipelineTable (transparent với user).

    [SS fork 2026-08-07 refactor triệt để — 4 rule chuẩn ngành]:

    **Rule 1 — Incremental KHÔNG BAO GIỜ split**:
        sync_mode='incremental' + có watermark → cursor pattern
        (`WHERE watermark > last ORDER BY watermark`). Airbyte/Fivetran/Spark
        đều làm vậy: watermark column đã ORDER + FILTER, Oracle B-tree
        index scan là O(k) với k=rows-since-last-run. Split N-way KHÔNG
        tăng throughput mà thêm MIN/MAX overhead + N connection Oracle.

    **Rule 2 — Full-load nhỏ (< 500K rows) → không split**:
        Overhead MIN/MAX + split coord > benefit đa thread. Single query
        đơn giản, JDBC fetch_size batch đủ nhanh.

    **Rule 3 — Full-load lớn + PK INTEGER indexed → PK split**:
        PK single-column, integer, non-null → SeaTunnel FixedChunkSplitter
        chia range hiệu quả. PK LUÔN indexed → MIN/MAX <1s dù bảng tỷ row.

    **Rule 4 — Fallback → không split**:
        Không có PK integer / non-integer cột / KHÔNG crash chỉ chậm.
        User quyết định tuning tay qua pipeline.partition_column override.

    User override (pipeline-level) vẫn thắng — Rule 0 ưu tiên tuyệt đối,
    dành cho advanced tuning (chưa expose UI Wizard v2).
    """
    # Rule 0: user override tay
    if pipeline_partition_column:
        return pipeline_partition_column

    effective_mode = sync_mode or getattr(table, "sync_mode", None) or "full_load"

    cols = cached_columns or []
    profile = getattr(table, "numeric_profile", None)

    # Rule 1: cursor-only, trừ native numeric partition key (partition pruning).
    if effective_mode == "incremental" and getattr(table, "watermark_column", None):
        watermark = str(getattr(table, "watermark_column", "")).casefold()
        for c in cols:
            if (
                str(c.get("name") or "").casefold() == watermark
                and c.get("is_partition_key")
                and _column_will_be_integer(c, profile)
            ):
                return c.get("name")
        return None

    # Rule 2: bảng nhỏ full_load → không split
    if row_count_est > 0 and row_count_est < _PARTITION_MIN_ROWS:
        return None

    # Rule 3: PK integer làm split key
    for c in cols:
        if c.get("is_primary_key") and _column_will_be_integer(c, profile):
            return c.get("name")

    # [SS fork 2026-08-07] Rule 3.5: KHÔNG có PK integer → thử cột indexed
    # integer. Bảng DWH VN nhiều tỷ row thường KHÔNG PK explicit (fact table
    # chỉ có composite UK), nhưng có index cluster trên DAY_KEY/MO_KEY.
    # Crawler capture `is_indexed=true` khi cột là first-col của bất kỳ index
    # nào (position=1 vì SeaTunnel chỉ chia 1 cột). Có index → MIN/MAX B-tree
    # scan <1s dù bảng tỷ row → an toàn để partition.
    for c in cols:
        if (
            c.get("is_indexed")
            and c.get("nullable") is not True
            and _column_will_be_integer(c, profile)
        ):
            return c.get("name")

    for c in cols:
        if c.get("is_partition_key") and _column_will_be_integer(c, profile):
            return c.get("name")

    # Rule 4: fallback (không PK/indexed integer, hoặc bảng chưa crawl →
    # row_count_est=0 + không dám assume) → single thread. An toàn hơn split
    # rác — bảng tỷ row có thể chạy vài giờ nhưng không crash / không loop.
    return None


def pick_parallelism(
    tables: list[PipelineTable],
    row_count_by_table: dict[tuple[str, str], int],
    cached_columns_by_table: dict[tuple[str, str], list[dict]],
    pipeline_parallelism: int,
    pipeline_partition_column: str | None,
    pipeline_sync_mode: str,
    db_type: str = "",
) -> int:
    """Return the operator-configured SeaTunnel task/read concurrency.

    The previous implementation treated ``parallelism=1`` as an undocumented
    auto mode and could silently raise it to 8 from stale whole-table row
    counts.  Parallel readers consume real source sessions, I/O, buffer cache
    and network, so only an explicit configuration change may increase them.

    The unused table metadata arguments remain in the signature for backwards
    compatibility with callers/tests while rollout removes the old auto mode.
    """
    return max(1, int(pipeline_parallelism or 1))


def build_table_where(table: PipelineTable, pipeline_sync_mode: str) -> str:
    """WHERE clause (với placeholder watermark) cho 1 PipelineTable — '' nếu
    full. [2026-06-11 numeric guard] Public: numeric guard dùng CHUNG hàm này
    để đếm vi phạm trên ĐÚNG tập dòng codegen sẽ kéo (không tự build lại →
    không drift giữa guard và ingest)."""
    effective_mode = getattr(table, "sync_mode", None) or pipeline_sync_mode
    validate_source_filter(
        table.where_filter,
        watermark_column=(
            table.watermark_column if effective_mode == "incremental" else None
        ),
    )

    where_parts: list[str] = []
    if table.where_filter:
        where_parts.append(f"({table.where_filter})")
    if effective_mode == "incremental" and table.watermark_column:
        # Per-table placeholder — Dagster asset substitute từ pipeline state
        # key `last_watermark[sink_table]`.
        # Strict monotonic cursor. If a prior attempt failed/canceled, the
        # worker atomically removes the partially auto-committed `> cursor`
        # tail before APPEND. Late updates at the same cursor value require an
        # explicit rolling window/backfill; implicitly reloading `>= cursor`
        # would scan/delete a huge unordered SingleStore target every run.
        placeholder = f"${{LAST_WATERMARK__{table.sink_table}}}"
        where_parts.append(f"{table.watermark_column} > '{placeholder}'")
        # [2026-09-05] Upper bound, so the read stops short of whatever is
        # still landing while it runs. Without it the committed watermark can
        # advance to the highest value the scan happened to reach, and rows
        # written below that during the same read are excluded forever by the
        # next `>`. Azure Data Factory's incremental-copy tutorial makes
        # bounding both ends step two; Meltano calls it a signpost and turns it
        # on by default for datetime keys. The value comes from the clock, not
        # from `MAX(col)` at the source, so preparing a run still issues no
        # source query — see `ceiling_value_for_kind`. Kinds with no meaningful
        # clock bound (sequences) resolve to '' and the clause is stripped at
        # substitution time, exactly as the lower bound is on a first run.
        from app.services.starrocks_watermark import ceiling_value_for_kind

        kind = getattr(table, "watermark_value_kind", None) or ""
        if ceiling_value_for_kind(kind):
            ceiling = f"${{WM_CEILING__{table.sink_table}}}"
            where_parts.append(f"{table.watermark_column} <= '{ceiling}'")
    return " AND ".join(where_parts)


def generate_seatunnel_hocon(pipe: Pipeline, source_conn: Connection) -> str:
    """Legacy single-table render — KHÔNG có caller production (dead code,
    giữ cho test cũ). KHÔNG ghi file.

    [SingleStore POC 2026-07] Sink đổi từ PG datalake sang SingleStore để
    khớp template `seatunnel_job.hocon.j2` đã parametrize driver/schema —
    xem `generate_seatunnel_hocon_for_tables` (LIVE path) cho chi tiết.
    """
    src_url = jdbc_url(
        source_conn.db_type, source_conn.host, source_conn.port, source_conn.database_name
    )
    src_drv = jdbc_driver(source_conn.db_type)
    lake_dsn = parse_starrocks_dsn(settings.STARROCKS_URL)
    sink_url = jdbc_url(
        "singlestore", lake_dsn.host, lake_dsn.port, lake_dsn.database,
    )
    source_query = _escape_double_quote(
        _build_source_query(pipe, source_slug=source_conn.slug or "")
    )
    src_props = jdbc_source_properties(
        source_conn.db_type,
        read_timeout_ms=_source_read_timeout_ms(source_conn),
        connect_timeout_ms=settings.JDBC_SOURCE_CONNECT_TIMEOUT_MS,
    )

    tmpl = _env.get_template(_TEMPLATE_NAME)
    return tmpl.render(
        job_name=f"pipeline_{pipe.name}",
        parallelism=pipe.parallelism,
        sources=[
            {
                "result_table_name": "src_t0",
                "parallelism": max(1, pipe.parallelism or 1),
                "url": src_url,
                "driver": src_drv,
                "user": source_conn.username,
                "query": source_query,
                "fetch_size": pipe.batch_size,
                "partition_column": pipe.partition_column,
                "partition_num": max(1, pipe.parallelism or 1),
                "properties": src_props,
                # Legacy single-table path keeps the range splitter; the
                # template still reads these keys under StrictUndefined.
                "partition_lower_bound": None,
                "partition_upper_bound": None,
            }
        ],
        sinks=[
            {
                "source_table_name": "src_t0",
                "url": sink_url + (
                    "&" if "?" in sink_url else "?"
                ) + "rewriteBatchedStatements=true&useServerPrepStmts=false&cachePrepStmts=true",
                "driver": jdbc_driver("singlestore"),
                "user": lake_dsn.user,
                "database": lake_dsn.database,
                "schema": None,
                "table": pipe.sink_table,
                "batch_size": pipe.batch_size,
                "properties": {
                    "socketTimeout": str(settings.JDBC_SINK_SOCKET_TIMEOUT_MS),
                    "connectTimeout": str(settings.JDBC_SINK_CONNECT_TIMEOUT_MS),
                    "tcpKeepAlive": "true",
                },
            }
        ],
    )


@dataclass(frozen=True)
class _TableReadPlan:
    strategy: str
    key: str | None
    readers: int
    lower: str | None = None
    upper: str | None = None
    nullable: bool = False
    discovery: bool = False
    reason: str = ""


def _table_read_plan(table, pipe, source_conn, columns, rows, bounds=None):
    # Native segments unavailable: keep the complete scope with one reader.
    # Do not silently reinterpret source partitions as numeric ranges.
    if getattr(table, "partition_values", None) == "auto:segments":
        return _TableReadPlan("none", None, 1, reason="native_segments_unavailable")
    override = getattr(table, "partition_column", None) or pipe.partition_column
    strategy, key, readers = pick_split_strategy(
        table, columns, override, row_count_est=rows,
        sync_mode=getattr(table, "sync_mode", None) or pipe.sync_mode,
        db_type=source_conn.db_type,
        reader_limit=getattr(table, "reader_parallelism", None) or pipe.parallelism,
    )
    if strategy != "column":
        return _TableReadPlan("none", None, 1)
    lower = getattr(table, "partition_lower_bound", None)
    upper = getattr(table, "partition_upper_bound", None)
    if (lower is None) != (upper is None):
        raise ValidationException("Phải khai báo cả lower và upper bound của cột phân vùng.")
    if lower is None:
        derived = sb.bounds_for(bounds, table.source_schema, table.source_table, key)
        if derived is not None:
            lower, upper = derived
    if lower is not None:
        try:
            lo, hi = Decimal(str(lower)), Decimal(str(upper))
            if (not lo.is_finite() or not hi.is_finite() or lo.adjusted() > 127 or hi.adjusted() > 127 or lo > hi
                    or lo != lo.to_integral_value() or hi != hi.to_integral_value()):
                raise ValueError("invalid integer bounds")
        except (InvalidOperation, ValueError) as exc:
            raise ValidationException("Biên chia phải là số nguyên hữu hạn, lower <= upper.") from exc
        # FixedChunkSplitter stores the stride as a Java long. Wide domains
        # use exact Python integer predicates instead (no narrowing conversion).
        return _TableReadPlan("column", key, readers, str(int(lo)), str(int(hi)), True)
    allow = (getattr(source_conn, "extra", None) or {}).get("batch_allow_bound_discovery", False)
    if not isinstance(allow, bool):
        raise ValidationException("batch_allow_bound_discovery phải là boolean.")
    if not allow:
        return _TableReadPlan("none", None, 1, reason="bounds_unavailable_discovery_disabled")
    # Opting into discovery never opts into arithmetic overflow. Prove a
    # worst-case stride bound from the logical type before delegating to JDBC.
    import re
    column = next((c for c in columns or [] if str(c.get("name") or "").casefold() == str(key).strip('"').casefold()), {})
    dtype = str(column.get("data_type") or "").upper()
    base = dtype.split("(")[0].strip().removesuffix(" UNSIGNED")
    bits = {"TINYINT":8, "SMALLINT":16, "INT":32, "INTEGER":32, "BIGINT":64}.get(base)
    match = re.fullmatch(r"(?:NUMBER|DECIMAL|NUMERIC)\s*\(\s*(\d+)\s*,\s*0\s*\)(?: UNSIGNED)?", dtype)
    precision = int(match.group(1)) if match else 0
    domain_width = 2**bits if bits else (2*10**precision if 0 < precision <= 128 else None)
    nullable = _column_nullability(columns, key) is not False
    splits = min(128, max(1, int(getattr(table, "partition_splits", None) or max(1, readers-int(nullable)))))
    if domain_width is None or (domain_width + splits - 1)//splits > 2**63-1:
        return _TableReadPlan("none", None, 1, reason="bounds_required_for_safe_numeric_stride")
    return _TableReadPlan("column", key, readers,
                          nullable=nullable,
                          discovery=True)


def _discrete_predicates(table, pipe, conn, columns, values):
    # Two shapes of domain reach here. A list of values splits one declared
    # column; a SegmentPlan carries the table's own physical layout, including
    # the second level where one partition would otherwise hold up the run,
    # and so brings its own key columns with it.
    if isinstance(values, sseg.SegmentPlan):
        budget = max(1, int(getattr(table, "reader_parallelism", None)
                            or pipe.parallelism or 1))
        return [[sseg.predicate_for(group)]
                for group in sseg.pack(values.segments, budget)]

    key = getattr(table, "partition_column", None) or pipe.partition_column
    # Always deduplicate SQL-equivalent numeric literals, including IN mode:
    # otherwise 1 and 01 can land in separate readers and duplicate rows.
    values = pv.distinct_sql_values(values)
    budget = max(1, int(getattr(table, "reader_parallelism", None) or pipe.parallelism or 1))
    nullable = _column_nullability(columns, key) is not False
    buckets = pv.bucket_values(values, max(1, budget - int(nullable)),
                               getattr(table, "partition_value_costs", None))
    equality = _discrete_equality_union(conn)
    groups = [[pv.build_predicate(key, [v]) for v in bucket] if equality
              else [pv.build_predicate(key, bucket)] for bucket in buckets]
    if nullable:
        if budget == 1:
            groups[0].append(pv.build_null_predicate(key))
        else:
            groups.append([pv.build_null_predicate(key)])
    return groups


def _oracle_rowid_groups(table, pipe, source_conn, physical_plan):
    """Validate a ROWID plan and read it with the reader ceiling it was cut for."""
    if (
        source_conn.db_type != "oracle"
        or (getattr(table, "sync_mode", None) or pipe.sync_mode) != "full_load"
        or getattr(table, "where_filter", None)
        or getattr(pipe, "where_filter", None)
        or getattr(table, "source_set", None)
    ):
        raise ValidationException("Kế hoạch ROWID chỉ dùng cho full load Oracle không có bộ lọc/source set.")
    if physical_plan.schema != (table.source_schema or "") or physical_plan.table != table.source_table:
        raise ValidationException("Kế hoạch ROWID không khớp bảng nguồn của lượt nạp.")
    requested = max(1, int(getattr(table, "reader_parallelism", None) or pipe.parallelism or 1))
    groups = physical_plan.reader_groups(requested)
    if not groups:
        raise ValidationException("Kế hoạch ROWID không có phần dữ liệu để đọc.")
    return groups


def _oracle_rowid_queries(table, pipe, source_conn, columns, physical_plan, *, use_iceberg):
    queries = []
    for group in _oracle_rowid_groups(table, pipe, source_conn, physical_plan):
        query = " UNION ALL ".join(
            _build_table_source_query(
                table, pipe.sync_mode,
                source_slug=source_conn.slug or "", db_type=source_conn.db_type,
                cached_columns=columns, singlestore_temporal_compat=not use_iceberg,
                extra_where=orowid.slice_predicate(piece, alias="src"),
                physical_scope=piece,
            )
            for piece in group
        )
        if len(query.encode("utf-8")) > _ORACLE_ROWID_SQL_MAX_BYTES:
            raise ValidationException("SQL reader ROWID vượt giới hạn; không gửi truy vấn quá lớn tới nguồn.")
        queries.append(query)
    return queries


def estimate_table_readers(
    table: PipelineTable,
    pipe: Pipeline,
    source_conn: Connection,
    *,
    cached_columns: list[dict] | None,
    row_count_est: int,
    discrete_values: list[str] | sseg.SegmentPlan | orowid.OracleRowidPlan | None,
    split_bounds_by_table: sb.BoundsMap | None = None,
) -> int:
    """Reader width from the same plan as rendering; excludes discovery sessions.

    The wave planner admits one additional session per source that explicitly
    enables discovery, matching the renderer's connection guard.
    """
    if isinstance(discrete_values, orowid.OracleRowidPlan):
        return len(_oracle_rowid_groups(table, pipe, source_conn, discrete_values))
    if discrete_values:
        return len(_discrete_predicates(table, pipe, source_conn, cached_columns, discrete_values))
    return _table_read_plan(table, pipe, source_conn, cached_columns,
                            row_count_est, split_bounds_by_table).readers


def generate_seatunnel_hocon_for_tables(
    pipe: Pipeline,
    source_conn: Connection,
    tables: Iterable[PipelineTable],
    use_iceberg: bool | None = None,
    columns_by_table: dict[tuple[str, str], list[dict]] | None = None,
    row_count_by_table: dict[tuple[str, str], int] | None = None,
    partition_values_by_table: dict[tuple[str, str], list[str] | sseg.SegmentPlan] | None = None,
    split_bounds_by_table: sb.BoundsMap | None = None,
    pipeline_run_id: str | None = None,
) -> str:
    """D-028 multi-table: render 1 SeaTunnel job với N source + N sink.

    Mỗi PipelineTable → 1 source element (`result_table_name=src_t{i}`) +
    1 sink element (`source_table_name=src_t{i}`). Tất cả tables share
    pipeline-level: parallelism, batch_size, source connection.

    Sprint B: `use_iceberg` chọn template sink:
    - True/None+settings.USE_ICEBERG_SINK=True  → Iceberg `<sink_database>.<sink_table>` (default raw.<sink_table>)
    - False (rollback) → JDBC PG `<sink_database>.<sink_schema>.<sink_table>`
    """
    if use_iceberg is None:
        use_iceberg = settings.USE_ICEBERG_SINK

    src_url = jdbc_url(
        source_conn.db_type,
        source_conn.host,
        source_conn.port,
        source_conn.database_name,
    )
    src_drv = jdbc_driver(source_conn.db_type)
    src_props = jdbc_source_properties(
        source_conn.db_type,
        read_timeout_ms=_source_read_timeout_ms(source_conn),
        connect_timeout_ms=settings.JDBC_SOURCE_CONNECT_TIMEOUT_MS,
    )

    sources = []
    transforms: list[dict] = []
    # Record the actual strategy and fallback reason for each table.
    split_plan: list[dict] = []
    sinks = []
    ingest_metadata_enabled = bool(
        use_iceberg
        and settings.BATCH_INGEST_METADATA_COLS_ENABLED
        and pipeline_run_id
    )
    # [SingleStore POC 2026-07] use_iceberg=False → JDBC sink thẳng vào
    # SingleStore (namespace flat) thay vì legacy PG datalake rollback.
    # `parse_starrocks_dsn` đọc settings.STARROCKS_URL — alias từ
    # LAKEHOUSE_URL (xem app/core/config.py) qua model_validator Bước 3.
    sink_lake_cfg = None
    if not use_iceberg:
        lake_dsn = parse_starrocks_dsn(settings.STARROCKS_URL)
        sink_lake_cfg = {
            "url": jdbc_url(
                "singlestore", lake_dsn.host, lake_dsn.port, lake_dsn.database,
            ) + "?rewriteBatchedStatements=true&useServerPrepStmts=false&cachePrepStmts=true",
            "driver": jdbc_driver("singlestore"),
            "user": lake_dsn.user,
            "database": lake_dsn.database,
        }

    # [SS fork 2026-08-07] Materialize tables list để duyệt 2 lần (job
    # parallelism cần tính tổng thể trước loop per-source).
    tables_list = list(tables)
    row_count_map = row_count_by_table or {}
    partition_values_map = partition_values_by_table or {}
    split_bounds_map = split_bounds_by_table or {}

    def _source_block(name: str, query: str, **split: object) -> dict:
        """One JDBC reader block; `split` carries the partition options.

        Every key the template touches is defaulted here: the Jinja env uses
        StrictUndefined, so a block missing one would raise at render instead
        of quietly emitting nothing.
        """
        return {
            "result_table_name": name,
            "url": src_url,
            "driver": src_drv,
            "user": source_conn.username,
            "query": _escape_double_quote(query),
            "fetch_size": pipe.batch_size,
            "properties": src_props,
            "partition_column": None,
            "partition_num": 1,
            "partition_lower_bound": None,
            "partition_upper_bound": None,
            "parallelism": 1,
            # None leaves SeaTunnel's default (NUMBER(p,0) narrowed to
            # BOOLEAN/INT/LONG); False reads every NUMBER as DECIMAL.
            "decimal_type_narrowing": None,
            **split,
        }

    if not use_iceberg and any(getattr(t, "_source_set_readers", None) for t in tables_list):
        # A source set is checked member by member on its staging branch
        # before main moves; the JDBC sink writes straight into the target.
        raise ValidationException("Bảng gộp nhiều nguồn chỉ nạp vào Iceberg (USE_ICEBERG_SINK).")

    for i, t in enumerate(tables_list):
        result_name = f"src_t{i}"
        effective_sync_mode = getattr(t, "sync_mode", None) or pipe.sync_mode
        iceberg_full_load_fanout = False
        cached_cols = (columns_by_table or {}).get(
            (t.source_schema or "", t.source_table)
        )
        row_count = row_count_map.get((t.source_schema or "", t.source_table), 0)
        # Split only on an explicit/safe numeric column. Sources without one
        # remain single-reader; correctness is preferable to physical ROWID
        # salting that can skip/fail rows through a query wrapper. The result
        # is (strategy, split_key, n_shards):
        # - 'none': 1 source đơn (Rule 1/2/4)
        # - 'column': 1 source + partition_column (Rule 3/3.5)
        table_partition_column = (
            getattr(t, "partition_column", None) or pipe.partition_column
        )
        table_reader_limit = (
            getattr(t, "reader_parallelism", None) or pipe.parallelism
        )
        discrete_values = partition_values_map.get(
            (t.source_schema or "", t.source_table)
        )
        # [OpenSpec 011] A source set reads N member tables into this one
        # target: the planner already built one UNION ALL query per reader
        # (app/services/source_set/planner.py), each emitting the same columns.
        # Its tables are new, so NUMBER(p,0) is read as DECIMAL: narrowing
        # would turn NUMBER(1) into BOOLEAN and lose every value but 0/1.
        source_set_readers = getattr(t, "_source_set_readers", None)
        if isinstance(discrete_values, orowid.OracleRowidPlan):
            # Physical ROWID slices (app/services/codegen/oracle_rowid.py): one
            # reader block per group of slices, each its own UNION ALL.
            if source_set_readers:
                raise ValidationException("Không kết hợp kế hoạch ROWID với source set.")
            queries = _oracle_rowid_queries(
                t, pipe, source_conn, cached_cols, discrete_values, use_iceberg=use_iceberg,
            )
            result_names = [f"{result_name}_p{k}" for k in range(len(queries))]
            sources.extend(_source_block(name, query) for name, query in zip(result_names, queries))
        elif source_set_readers:
            result_names = [f"{result_name}_p{k}" for k in range(len(source_set_readers))]
            for name, query in zip(result_names, source_set_readers):
                sources.append(_source_block(name, query, decimal_type_narrowing=False))
        elif discrete_values:
            predicate_groups = _discrete_predicates(
                t, pipe, source_conn, cached_cols, discrete_values
            )
            result_names = [
                f"{result_name}_p{k}" for k in range(len(predicate_groups))
            ]
            for name, predicates in zip(result_names, predicate_groups):
                sources.append(
                    _source_block(
                        name,
                        " UNION ALL ".join(_build_table_source_query(
                            t, pipe.sync_mode,
                            source_slug=source_conn.slug or "",
                            db_type=source_conn.db_type,
                            cached_columns=cached_cols,
                            singlestore_temporal_compat=not use_iceberg,
                            extra_where=predicate,
                        ) for predicate in predicates),
                        parallelism=1,
                        partition_column=None,
                        partition_num=1,
                        partition_lower_bound=None,
                        partition_upper_bound=None,
                    )
                )
            # DROP_DATA is unsafe with several writers to one Iceberg table:
            # a late shard could erase commits from an earlier shard.  The
            # worker empties the table once before submit — on a staging
            # branch when it already serves data (`_iceberg_publish`) — and
            # every shard then uses optimistic Iceberg APPEND commits.
            iceberg_full_load_fanout = bool(
                use_iceberg
                and effective_sync_mode == "full_load"
                and len(result_names) > 1
            )
        else:
            plan = _table_read_plan(t, pipe, source_conn, cached_cols, row_count, split_bounds_map)
            strategy, split_key, n_shards = plan.strategy, plan.key, plan.readers
            explicit_lower, explicit_upper = plan.lower, plan.upper
            has_explicit_bounds = explicit_lower is not None
            split_is_nullable = plan.nullable and strategy == "column"
            if use_iceberg and effective_sync_mode == "full_load" and (
                has_explicit_bounds or split_is_nullable
            ):
                # The residual/null companion would require another DROP_DATA
                # sink for the same target. Keep this replacement as one full
                # source query; later incremental runs can use the fan-out.
                strategy, split_key, n_shards = "none", None, 1
                explicit_lower = explicit_upper = None
                has_explicit_bounds = split_is_nullable = False
            if plan.reason:
                logger.warning("batch_read_plan_fallback", table=t.source_table, reason=plan.reason)
            if has_explicit_bounds or split_is_nullable:
                n_shards = max(1, n_shards - 1)
            range_predicate = None
            if has_explicit_bounds:
                key_sql = pv.validate_partition_column(split_key)
                range_predicate = f"({key_sql} >= {explicit_lower} AND {key_sql} <= {explicit_upper})"
            elif split_is_nullable:
                # All-NULL tables make JDBC return a single unsplit query.
                # Exclude NULL here too so that fallback cannot duplicate the companion.
                range_predicate = f"{pv.validate_partition_column(split_key)} IS NOT NULL"
            base_query = _build_table_source_query(
                t, pipe.sync_mode, source_slug=source_conn.slug or "",
                db_type=source_conn.db_type, cached_columns=cached_cols,
                singlestore_temporal_compat=not use_iceberg, extra_where=range_predicate,
            )
            result_names = [result_name]
            if has_explicit_bounds and int(explicit_upper) - int(explicit_lower) + 1 > 2**63 - 1:
                # Exact integer arithmetic for wide DECIMAL domains. The JDBC
                # provider narrows its stride to long and can overflow here.
                lo, hi = int(explicit_lower), int(explicit_upper)
                width = hi - lo + 1
                result_names = [f"{result_name}_r{k}" for k in range(n_shards)]
                for k, name in enumerate(result_names):
                    start, end = lo + width*k//n_shards, lo + width*(k+1)//n_shards - 1
                    query = _build_table_source_query(
                        t, pipe.sync_mode, source_slug=source_conn.slug or "",
                        db_type=source_conn.db_type, cached_columns=cached_cols,
                        singlestore_temporal_compat=not use_iceberg,
                        extra_where=f"({key_sql} >= {start} AND {key_sql} <= {end})",
                    )
                    sources.append(_source_block(name, query))
            else:
                sources.append(_source_block(
                    result_name, base_query,
                    parallelism=n_shards if strategy == "column" else 1,
                    partition_column=split_key if strategy == "column" else None,
                    # The installed provider rounds stride to two decimal places.
                    # Above 128 splits a small remainder can round down to zero.
                    partition_num=min(128, max(1, int(getattr(t, "partition_splits", None) or n_shards))) if strategy == "column" else 1,
                    partition_lower_bound=explicit_lower,
                    partition_upper_bound=explicit_upper,
                ))
            residual_predicate = None
            if has_explicit_bounds:
                residual_predicate = pv.build_outside_range_predicate(split_key, explicit_lower, explicit_upper)
                suffix = "_tail"
            elif split_is_nullable:
                residual_predicate = pv.build_null_predicate(split_key)
                suffix = "_null"
            if residual_predicate is not None:
                name = result_name + suffix
                result_names.append(name)
                sources.append(_source_block(name, _build_table_source_query(
                    t, pipe.sync_mode, source_slug=source_conn.slug or "",
                    db_type=source_conn.db_type, cached_columns=cached_cols,
                    singlestore_temporal_compat=not use_iceberg, extra_where=residual_predicate,
                )))
        is_segmented = isinstance(discrete_values, sseg.SegmentPlan)
        if isinstance(discrete_values, orowid.OracleRowidPlan):
            split_plan.append({
                "table": f"{t.source_schema or ''}.{t.source_table}".strip("."),
                "mode": "oracle_rowid", "split_key": "ROWID",
                "readers": len(result_names), "chunks": discrete_values.chunk_count,
                "reason": "oracle_physical_rowid", "consistency": "statement",
                "row_count_est": row_count,
            })
        elif source_set_readers:
            split_plan.append({
                "table": t.sink_table, "mode": "source_set", "split_key": None,
                "readers": len(result_names), "reason": "source_set",
                "row_count_est": row_count,
            })
        else:
            split_plan.append({
                "table": f"{t.source_schema or ''}.{t.source_table}".strip("."),
                "mode": "discrete" if discrete_values else strategy,
                # Segments name their own key columns, which is the whole point of
                # them — logging the pipeline's single partition_column here would
                # hide that the run was planned on two levels.
                "split_key": (
                    ",".join(k for k, _ in discrete_values.segments[0].keys)
                    if is_segmented and discrete_values.segments
                    else table_partition_column if discrete_values else split_key
                ),
                "readers": len(result_names) if discrete_values else plan.readers,
                "reason": (
                    f"segments_{discrete_values.depth}" if is_segmented
                    else "discrete_domain" if discrete_values else plan.reason
                ),
                "row_count_est": row_count,
            })

        # A discrete table fans out into several readers that all append to the
        # same physical target, so it needs one sink block per reader.
        for src_name in result_names:
            if use_iceberg:
                # Raw namespace cho ingest layer (post-072 2-layer; bronze
                # namespace đã bị Lakekeeper DROP — see project_silver_drop_shipped).
                sink_version = getattr(t, "sink_version", 1) or 1
                sink_table_eff = (
                    t.sink_table if sink_version <= 1 else f"{t.sink_table}_v{sink_version}"
                )
                sink_source_name = src_name
                if ingest_metadata_enabled:
                    _, enriched_stage = _ingest_stage_names(src_name)
                    transforms.append(
                        _build_ingest_transform(
                            source_table_name=src_name,
                            result_table_name=enriched_stage,
                            run_id=pipeline_run_id or "",
                        )
                    )
                    sink_source_name = enriched_stage
                sinks.append(
                    {
                        "source_table_name": sink_source_name,
                        "namespace": pipe.sink_database or _ingest_ns(),
                        "table": sink_table_eff,
                        "primary_keys": [],
                        # A source set appends to the branch its publish
                        # prepared (the scope already deleted there).
                        "data_save_mode": (
                            "APPEND_DATA"
                            if iceberg_full_load_fanout or source_set_readers
                            else "DROP_DATA"
                            if effective_sync_mode == "full_load"
                            else "APPEND_DATA"
                        ),
                    }
                )
            else:
                # [SingleStore POC] Giữ cùng sink_version/drift-suffix logic
                # như nhánh Iceberg cũ — BatchDriftService bump version vẫn
                # phải áp dụng cho tên bảng vật lý thật trên SingleStore.
                sink_version = getattr(t, "sink_version", 1) or 1
                sink_table_eff = (
                    t.sink_table if sink_version <= 1 else f"{t.sink_table}_v{sink_version}"
                )
                # [SS fork 2026-08-07] Adaptive batch_size per-sink theo N cols.
                # SS parameter array limit = 1,048,576. batch_size × cols ≤
                # 1M×0.85 (margin).
                n_cols = len(cached_cols) if cached_cols else 0
                if n_cols > 0:
                    safe_batch = max(1, int(1_048_576 * 0.85 / n_cols))
                    sink_batch = min(pipe.batch_size, safe_batch)
                else:
                    sink_batch = pipe.batch_size
                sinks.append(
                    {
                        "source_table_name": src_name,
                        "url": sink_lake_cfg["url"],
                        "driver": sink_lake_cfg["driver"],
                        "user": sink_lake_cfg["user"],
                        "database": sink_lake_cfg["database"],
                        "schema": None,  # namespace flat — bare table name
                        "table": sink_table_eff,
                        "batch_size": sink_batch,
                        "properties": {
                            "socketTimeout": str(settings.JDBC_SINK_SOCKET_TIMEOUT_MS),
                            "connectTimeout": str(settings.JDBC_SINK_CONNECT_TIMEOUT_MS),
                            "tcpKeepAlive": "true",
                        },
                    }
                )

    if not sources:
        # Defensive: service layer chặn trước, nhưng giữ guard ở codegen.
        raise ValueError("tables rỗng — không tạo được SeaTunnel HOCON")

    logger.info(
        "seatunnel_split_plan",
        pipeline=str(getattr(pipe, "name", "")),
        plan=split_plan,
    )
    # A large table on one reader is not an error — it still makes progress, so
    # the stall watchdog will not catch it — but it is the shape that turns a
    # 68-minute load into an overnight one. Name it while the run is starting
    # rather than leaving it to be inferred from throughput afterwards.
    for entry in split_plan:
        if entry["readers"] <= 1 and entry["row_count_est"] >= _PARTITION_MIN_ROWS:
            logger.warning(
                "seatunnel_large_table_single_reader",
                pipeline=str(getattr(pipe, "name", "")),
                table=entry["table"],
                row_count_est=entry["row_count_est"],
                mode=entry["mode"],
                hint=(
                    "Chưa có khóa/biên đã xác minh để chia an toàn. Kiểm tra "
                    "metadata, khai báo đủ bounds hoặc miền partition_values; "
                    "MIN/MAX discovery mặc định bị tắt."
                ),
            )

    # Every source block needs at least one JDBC reader; a split source needs
    # `partition_num` readers.  FixedChunkSplitter may also hold a short-lived
    # planning connection while discovering bounds.  Treat the connection's
    # max_pool_size as the per-run source-session budget and fail before
    # submission instead of letting Oracle/IT kill an unexpectedly wide job.
    # This is deliberately conservative; cross-pipeline scheduling still has
    # to be controlled operationally because separate SeaTunnel JVM jobs do
    # not share the app's SQLAlchemy pool.
    reader_sessions = sum(int(source.get("parallelism") or 1) for source in sources)
    # SeaTunnel only opens a planning query to discover MIN/MAX when bounds
    # are absent.  Explicit lower+upper bounds skip that source query, so do
    # not reserve a phantom session and reject an otherwise exact budget
    # (e.g. 1 + 1 + 8 readers on a max_pool_size=10 connection).
    split_planner_reserve = sum(1 for source in sources if (
        source.get("partition_column")
        and (
            source.get("partition_lower_bound") is None
            or source.get("partition_upper_bound") is None
        )
    ))
    estimated_peak_sessions = reader_sessions + split_planner_reserve
    # The source's own profile outranks any operator setting. `max_pool_size`
    # is a number a person typed and cannot verify; SESSIONS_PER_USER is what
    # Oracle will actually enforce, and exceeding it raises ORA-02391 mid-run,
    # after the targets have already been truncated. See codegen/source_sessions.
    profile_limit = source_session_limit(source_conn)
    source_session_budget = min(
        max(1, int(source_conn.max_pool_size or 1)),
        max(1, int(settings.BATCH_SOURCE_MAX_READER_BUDGET)),
        profile_limit if profile_limit else 10 ** 6,
    )
    if estimated_peak_sessions > source_session_budget:
        if profile_limit and source_session_budget == profile_limit:
            raise ValidationException(
                "Cấu hình đọc nguồn có thể cần tối đa "
                f"{estimated_peak_sessions} JDBC sessions/run "
                f"({reader_sessions} readers + {split_planner_reserve} split "
                f"planner), vượt giới hạn CỦA CHÍNH ORACLE: profile của user "
                f"{source_conn.username!r} chỉ cho "
                f"SESSIONS_PER_USER={profile_limit}. Đây là trần cứng — tăng "
                "max_pool_size KHÔNG có tác dụng, run sẽ vỡ giữa chừng với "
                "ORA-02391. Hãy giảm số bảng/reader trong một pipeline, hoặc "
                "đề nghị DBA nâng SESSIONS_PER_USER cho user này."
            )
        raise ValidationException(
            "Cấu hình đọc nguồn có thể cần tối đa "
            f"{estimated_peak_sessions} JDBC sessions/run "
            f"({reader_sessions} readers + {split_planner_reserve} split planner), "
            f"vượt giới hạn connection max_pool_size={source_session_budget}. "
            "Hãy giảm Parallelism/số bảng trong một pipeline hoặc chỉ tăng "
            "max_pool_size sau khi DBA phê duyệt tải nguồn."
        )

    template_name = _TEMPLATE_ICEBERG if use_iceberg else _TEMPLATE_NAME
    tmpl = _env.get_template(template_name)
    # Source concurrency is always explicit per source connector above.
    # SingleStore sink writers are independent: run #13 showed a full
    # IntermediateQueue (2049) with one writer while Oracle had one reader.
    # Widen only the target side so throughput can improve without adding
    # source sessions.  Iceberg keeps legacy job parallelism semantics.
    source_parallelism = pick_parallelism(
        tables_list,
        row_count_map,
        columns_by_table or {},
        pipe.parallelism,
        pipe.partition_column,
        pipe.sync_mode,
        db_type=source_conn.db_type,
    )
    sink_parallelism = max(
        1, min(int(settings.BATCH_SINGLESTORE_SINK_PARALLELISM or 1), 8)
    )
    render_ctx = {
        "job_name": f"pipeline_{pipe.name}",
        "parallelism": source_parallelism if use_iceberg else sink_parallelism,
        "sources": sources,
        "transforms": transforms,
        "sinks": sinks,
    }
    if use_iceberg:
        render_ctx["iceberg"] = _iceberg_rest_config()
        # [Fullload-Iceberg fix 2026-05-26, mixed-mode follow-up 2026-06-22]
        # `data_save_mode` được tính per table ở `sinks[]` vì pipeline cha có
        # thể incremental trong khi một số bảng con vẫn full_load.
        render_ctx["sync_mode"] = pipe.sync_mode  # BC for older templates/tests.
        # [2026-05-28 batch schema drift] Đọc flag từ mapping_rules.schema.
        # Mặc định bật (15/10, batch_schema_policy) → render
        # `iceberg.table.schema-evolution-enabled: true` cho phép SeaTunnel
        # Iceberg sink tự ADD COLUMN cho cột mới. Breaking
        # changes (drop/type/tighten-not-null) vẫn bị BatchDriftService chặn
        # hoặc bump sink_version trước khi codegen chạm tới đây.
        render_ctx["schema_evolution_enabled"] = read_schema_policy(
            pipe.mapping_rules
        )[0]
    return tmpl.render(**render_ctx)


# ─── [081 / 2026-06-10] file + rest_api source codegen ────────────────────
def generate_seatunnel_hocon_for_file(
    pipe: Pipeline,
    source_conn: Connection,
    tables: Iterable[PipelineTable],
) -> str:
    """Render SeaTunnel HOCON cho `file` source (CSV/JSON/Parquet, local hoặc S3).

    Schema phải khai báo qua `table.field_mappings` — mỗi mapping cần dict với
    keys {'source': col_name, 'target': col_name, 'type': seatunnel_type}.
    SeaTunnel KHÔNG infer schema cho LocalFile/S3File một cách đáng tin
    (CSV không có type info). Wizard FE phải bắt user khai báo.

    `source_conn.extra` chứa:
      - storage: 'local' | 's3'
      - path: str (local absolute path HOẶC s3://bucket/key)
      - format: 'csv' | 'json' | 'parquet'
      - delimiter, has_header, encoding, json_root_path (theo format)
    """
    extra = source_conn.extra or {}
    storage = extra.get("storage", "local")
    fmt = extra.get("format", "csv")
    plugin_name = "S3File" if storage == "s3" else "LocalFile"

    sources: list[dict] = []
    sinks: list[dict] = []
    for i, t in enumerate(tables):
        result_name = f"src_t{i}"
        columns = _columns_from_field_mappings(t)
        if not columns:
            raise ValueError(
                f"File source cần field_mappings để khai báo schema (table "
                f"{t.sink_table}). Wizard FE phải gửi danh sách cột + type."
            )
        # [081 / 2026-06-10 fix] SeaTunnel S3File yêu cầu `bucket` (dạng
        # s3a://<bucket>) TÁCH RIÊNG khỏi `path` (chỉ là key trong bucket, có
        # leading /), và option tên `access_key`/`secret_key` (KHÔNG phải
        # fs.s3a.access-key). Endpoint qua fs.s3a.endpoint, credentials provider
        # SimpleAWSCredentialsProvider, path-style cho MinIO.
        raw_path = extra.get("path", "")
        s3_bucket = None
        file_path = raw_path
        if storage == "s3":
            p = raw_path[5:] if raw_path.startswith("s3://") else raw_path
            if "/" in p:
                bucket_name, key = p.split("/", 1)
            else:
                bucket_name, key = p, ""
            s3_bucket = f"s3a://{bucket_name}"
            file_path = f"/{key}"  # leading slash, key trong bucket
        # Pre-populate all keys (StrictUndefined trong Jinja2 env) — keys
        # không applicable set None để template branch `{% if %}` hoạt động.
        src: dict = {
            "result_table_name": result_name,
            "plugin_name": plugin_name,
            "path": file_path,
            "file_format_type": fmt,
            "encoding": extra.get("encoding", "utf-8"),
            "delimiter": extra.get("delimiter", ","),
            "has_header": extra.get("has_header", True),
            "columns": columns,
            "s3_bucket": s3_bucket,
            "s3_endpoint": settings.S3_ENDPOINT if storage == "s3" else None,
            "s3_access_key": "${S3_ACCESS_KEY}" if storage == "s3" else None,
        }
        sources.append(src)
        sink_version = getattr(t, "sink_version", 1) or 1
        sink_table_eff = (
            t.sink_table if sink_version <= 1 else f"{t.sink_table}_v{sink_version}"
        )
        sinks.append({
            "source_table_name": result_name,
            "namespace": pipe.sink_database or _ingest_ns(),
            "table": sink_table_eff,
        })

    tmpl = _env.get_template(_TEMPLATE_FILE_ICEBERG)
    return tmpl.render(
        job_name=f"pipeline_{pipe.name}",
        parallelism=pipe.parallelism,
        sources=sources,
        sinks=sinks,
        sync_mode=pipe.sync_mode or "full_load",
        iceberg=_iceberg_rest_config(),
    )


def generate_seatunnel_hocon_for_api(
    pipe: Pipeline,
    source_conn: Connection,
    tables: Iterable[PipelineTable],
) -> str:
    """Render SeaTunnel HOCON cho `rest_api` source.

    `source_conn.extra` chứa: base_url, auth_kind, api_key_header, response_path,
    extra_headers. Token (nếu auth_kind != 'none') được runtime substitute qua
    `${SOURCE_PASSWORD}` — Dagster set từ decrypt(encrypted_password).

    Cần `field_mappings` khai báo schema (giống file source).
    """
    extra = source_conn.extra or {}
    base_url = extra.get("base_url", "")
    auth_kind = extra.get("auth_kind", "none")
    api_key_header = extra.get("api_key_header", "X-API-Key")

    if not base_url:
        raise ValueError(
            f"REST API source thiếu base_url (connection {source_conn.slug})"
        )

    # auth_kind → (header_name, header_value). SeaTunnel Http source chỉ hỗ trợ
    # static headers; build value tay với placeholder ${SOURCE_PASSWORD}.
    auth_header_name: str | None = None
    auth_header_value: str | None = None
    if auth_kind == "bearer":
        auth_header_name = "Authorization"
        auth_header_value = "Bearer ${SOURCE_PASSWORD}"
    elif auth_kind == "basic":
        # User gửi base64-encoded `user:pass` qua token. Frontend hint rõ.
        auth_header_name = "Authorization"
        auth_header_value = "Basic ${SOURCE_PASSWORD}"
    elif auth_kind == "api_key":
        auth_header_name = api_key_header
        auth_header_value = "${SOURCE_PASSWORD}"

    # [081 P2 2026-06-10] Pagination → SeaTunnel `pageing` block + page_size param.
    # pageing.page_field = tên param trang; total_page_size = tổng trang (0 =
    # loop tới khi trang ngắn); batch_size = page size (stop condition). page_size
    # gửi như query param qua `params`.
    pagination_kind = extra.get("pagination_kind", "none")
    paging: dict | None = None
    extra_params: dict = {}
    if pagination_kind == "page":
        page_size = int(extra.get("page_size", 100))
        page_param = extra.get("page_param", "page")
        paging = {
            "page_field": page_param,
            "total_page_size": int(extra.get("total_pages", 0)),
            "batch_size": page_size,
        }
        size_param = extra.get("page_size_param", "size")
        if size_param:
            extra_params[size_param] = str(page_size)
        # [081 P2 fix] Seed page param vào params (giá trị khởi đầu) — SeaTunnel
        # pageing.page_field tăng dần param NÀY. Không seed → page không vào URL.
        extra_params[page_param] = "1"

    # [081 P2 fix 2026-06-10] SeaTunnel content_field cần hậu tố `.*` để CHỌN
    # CÁC PHẦN TỬ của mảng (doc: `$.store.book.*`). response_path user nhập
    # `$.data` (trỏ mảng) → dịch sang `$.data[*]` cho SeaTunnel; nếu không có
    # `.*`/`[*]` SeaTunnel parse cả object wrapper → field rỗng → lỗi parse.
    raw_response_path = (extra.get("response_path", "") or "").strip()
    st_content_field: str | None = None
    if raw_response_path:
        if raw_response_path.endswith("[*]") or raw_response_path.endswith(".*"):
            st_content_field = raw_response_path
        else:
            st_content_field = f"{raw_response_path}[*]"

    sources: list[dict] = []
    sinks: list[dict] = []
    for i, t in enumerate(tables):
        result_name = f"src_t{i}"
        columns = _columns_from_field_mappings(t)
        if not columns:
            raise ValueError(
                f"REST API source cần field_mappings (table {t.sink_table})."
            )
        sources.append({
            "result_table_name": result_name,
            "url": base_url,
            # Pre-populate cho StrictUndefined — None khi auth_kind='none'.
            "auth_header_name": auth_header_name,
            "auth_header_value": auth_header_value,
            "extra_headers": extra.get("extra_headers", {}) or {},
            "content_field": st_content_field,
            "columns": columns,
            "paging": paging,
            "params": extra_params,
        })
        sink_version = getattr(t, "sink_version", 1) or 1
        sink_table_eff = (
            t.sink_table if sink_version <= 1 else f"{t.sink_table}_v{sink_version}"
        )
        sinks.append({
            "source_table_name": result_name,
            "namespace": pipe.sink_database or _ingest_ns(),
            "table": sink_table_eff,
        })

    tmpl = _env.get_template(_TEMPLATE_HTTP_ICEBERG)
    # [081 P2 fix] Http source là SINGLE-SPLIT — SeaTunnel chỉ cho 1 reader.
    # parallelism>1 → "A single split source allows only one single reader".
    # ÉP parallelism=1 bất kể pipe.parallelism.
    return tmpl.render(
        job_name=f"pipeline_{pipe.name}",
        parallelism=1,
        sources=sources,
        sinks=sinks,
        sync_mode=pipe.sync_mode or "full_load",
        iceberg=_iceberg_rest_config(),
    )


def _columns_from_field_mappings(table: PipelineTable) -> list[dict]:
    """Rút {name, type} cho mỗi cột từ table.field_mappings.

    field_mappings shape khớp app/schemas/pipeline.py FieldMapping:
    [{source, sink, transform, col_type}, ...]. Cột name = `sink` (tên cột ở
    Iceberg); type = `col_type` (SeaTunnel data type do user khai báo ở wizard
    cho file/rest_api). col_type trống → fallback 'string' (an toàn nhất).
    Trả về list dict cho template (tránh đụng Pydantic model).
    """
    out: list[dict] = []
    for m in table.field_mappings or []:
        name = m.get("sink") or m.get("source")
        if not name:
            continue
        st_type = m.get("col_type") or "string"  # default safe
        out.append({"name": name, "type": st_type})
    return out


def independent_table_jobs(pipe: Pipeline) -> bool:
    """Whether this pipeline runs one SeaTunnel job per table (`BATCH_TABLE_JOBS_PIPELINES`)."""
    raw = (settings.BATCH_TABLE_JOBS_PIPELINES or "").strip()
    if not raw or not settings.USE_ICEBERG_SINK:
        # Built on the lake's per-table staging branches.
        return False
    if raw == "*":
        return True
    wanted = {name.strip().casefold() for name in raw.split(",") if name.strip()}
    return bool({
        str(getattr(pipe, "name", "") or "").casefold(),
        str(getattr(pipe, "id", "") or "").casefold(),
    } & wanted)


def table_job_reader_budget(source_conn: Connection) -> int:
    """Source readers the table jobs of one run may hold at once."""
    return max(1, int(wave_planner.effective_session_budget(
        source_conn,
        settings.BATCH_SOURCE_MAX_READER_BUDGET,
        source_session_limit(source_conn),
    )))


def generate_seatunnel_waves(
    pipe: Pipeline,
    source_conn: Connection,
    tables: Iterable[PipelineTable],
    use_iceberg: bool | None = None,
    columns_by_table: dict[tuple[str, str], list[dict]] | None = None,
    row_count_by_table: dict[tuple[str, str], int] | None = None,
    partition_values_by_table: dict[tuple[str, str], list[str] | sseg.SegmentPlan] | None = None,
    split_bounds_by_table: sb.BoundsMap | None = None,
    pipeline_run_id: str | None = None,
    independent: bool = False,
) -> list[str]:
    """Render this pipeline as one HOCON per wave.

    Zeta starts every source vertex at once, so a job needs one session per
    table at minimum. Where that exceeds what the source allows, each table
    becomes its own job and the jobs run one after another — the pipeline stays
    a single object while never opening more sessions than the account may
    hold, and one table's trouble stays with that table.

    A pipeline that already fits yields exactly one HOCON, identical to what
    ``generate_seatunnel_hocon_for_tables`` produces on its own — unless
    ``independent``: then every table is a wave of its own whatever the
    budget, for a run of independent table jobs (`independent_table_jobs`).
    """
    tables_list = list(tables)
    if not tables_list:
        raise ValueError("tables rỗng — không tạo được SeaTunnel HOCON")

    columns_map = columns_by_table or {}
    row_counts = row_count_by_table or {}
    values_map = partition_values_by_table or {}

    # Expensive discrete views may need the source to themselves even when
    # their session count would fit alongside cheap tables. Keep one pipeline
    # and its table identities; execute those views in their own waves.
    if (getattr(source_conn, "extra", None) or {}).get("batch_isolate_discrete_tables") is True:
        groups: list[list[PipelineTable]] = []
        pending: list[PipelineTable] = []
        for table in tables_list:
            if values_map.get((table.source_schema or "", table.source_table)):
                if pending:
                    groups.append(pending)
                    pending = []
                groups.append([table])
            else:
                pending.append(table)
        if pending:
            groups.append(pending)
        if len(groups) > 1:
            return [wave for group in groups for wave in generate_seatunnel_waves(
                pipe, source_conn, group, use_iceberg=use_iceberg,
                columns_by_table=columns_map, row_count_by_table=row_counts,
                partition_values_by_table=values_map,
                split_bounds_by_table=split_bounds_by_table,
                pipeline_run_id=pipeline_run_id,
                independent=independent,
            )]

    budget = wave_planner.effective_session_budget(
        source_conn,
        settings.BATCH_SOURCE_MAX_READER_BUDGET,
        source_session_limit(source_conn),
    )
    # Build reader costs, then add discovery costs from the same table plan.
    reader_plan: list[tuple[PipelineTable, int]] = []
    for table in tables_list:
        key = (table.source_schema or "", table.source_table)
        reader_plan.append((
            table,
            estimate_table_readers(
                table,
                pipe,
                source_conn,
                cached_columns=columns_map.get(key),
                row_count_est=row_counts.get(key, 0),
                discrete_values=values_map.get(key),
                split_bounds_by_table=split_bounds_by_table,
            ),
        ))
    # Each discovery-enabled source has its own enumerator connection.
    # Count it in that table's admission cost, using the same plan as rendering.
    reader_plan = [(table, readers + int(
        not values_map.get((table.source_schema or "", table.source_table))
        and _table_read_plan(table, pipe, source_conn,
            columns_map.get((table.source_schema or "", table.source_table)),
            row_counts.get((table.source_schema or "", table.source_table), 0),
            split_bounds_by_table).discovery
    )) for table, readers in reader_plan]
    total_readers = sum(readers for _, readers in reader_plan)
    if total_readers <= budget and not (independent and len(tables_list) > 1):
        # All readers and any explicitly enabled discovery sessions fit.
        return [
            generate_seatunnel_hocon_for_tables(
                pipe, source_conn, tables_list, use_iceberg=use_iceberg,
                columns_by_table=columns_by_table,
                row_count_by_table=row_count_by_table,
                partition_values_by_table=partition_values_by_table,
                split_bounds_by_table=split_bounds_by_table,
                pipeline_run_id=pipeline_run_id,
            )
        ]

    # One table per wave, in the operator's order. Packing several tables into
    # a wave to use the whole budget made each wave hostage to its slowest and
    # most contended table: one ORA-02391 or one refused publish took the
    # tables beside it down too, and the page showed a whole wave "running"
    # when one table was being read. A source that needs waves at all is one
    # whose sessions are scarce; reading it a table at a time is what an
    # operator does by hand, and what they asked for (25/09).
    waves = wave_planner.one_table_per_wave(tables_list)
    logger.info(
        "seatunnel_waves_planned",
        pipeline=str(getattr(pipe, "name", "")),
        waves=len(waves),
        budget=budget,
        total_readers=total_readers,
        layout=wave_planner.describe_waves(waves),
    )
    return [
        generate_seatunnel_hocon_for_tables(
            pipe, source_conn, wave, use_iceberg=use_iceberg,
            columns_by_table=columns_by_table,
            row_count_by_table=row_count_by_table,
            partition_values_by_table=partition_values_by_table,
            split_bounds_by_table=split_bounds_by_table,
            pipeline_run_id=pipeline_run_id,
        )
        for wave in waves
    ]


def generate_seatunnel_hocon_dispatch(
    pipe: Pipeline,
    source_conn: Connection,
    tables: Iterable[PipelineTable],
    use_iceberg: bool | None = None,
    columns_by_table: dict[tuple[str, str], list[dict]] | None = None,
    row_count_by_table: dict[tuple[str, str], int] | None = None,
    partition_values_by_table: dict[tuple[str, str], list[str] | sseg.SegmentPlan] | None = None,
    split_bounds_by_table: sb.BoundsMap | None = None,
    pipeline_run_id: str | None = None,
) -> str:
    """[081 / 2026-06-10] Front door: chọn generator theo source.db_type.

    - JDBC (mysql/pg/oracle/sqlserver/singlestore/starrocks): legacy
      `generate_seatunnel_hocon_for_tables`.
    - file (local/s3): `generate_seatunnel_hocon_for_file`.
    - rest_api: `generate_seatunnel_hocon_for_api`.

    `columns_by_table` (chỉ JDBC Oracle dùng): metadata cột từ
    source_table_cache — xem fetch_columns_by_table (source_columns.py).
    `row_count_by_table` [SS fork 2026-08-07]: ước lượng số row từ catalog
    để codegen auto-decide partition_column + parallelism (fetch_row_count_by_table).
    """
    db_type = source_conn.db_type
    if db_type == "file":
        return generate_seatunnel_hocon_for_file(pipe, source_conn, tables)
    if db_type == "rest_api":
        return generate_seatunnel_hocon_for_api(pipe, source_conn, tables)
    return generate_seatunnel_hocon_for_tables(
        pipe, source_conn, tables, use_iceberg=use_iceberg,
        columns_by_table=columns_by_table,
        row_count_by_table=row_count_by_table,
        partition_values_by_table=partition_values_by_table,
        split_bounds_by_table=split_bounds_by_table,
        pipeline_run_id=pipeline_run_id,
    )


def _ingest_ns() -> str:
    from app.core.lake_namespaces import ingest_namespace

    return ingest_namespace()
