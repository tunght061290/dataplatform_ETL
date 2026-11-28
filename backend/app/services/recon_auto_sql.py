"""Auto-derived count / checksum SQL for per-table reconciliation rules.

When a `pipeline_reconciliation_rules` row has `mode='auto'`, the
reconciliation service calls `derive_*` helpers in this module at execute
time to generate the COUNT (or CHECKSUM) comparison instead of asking the
operator to author SQL by hand.

Heuristic
---------
- `sync_mode='full_load'`        → source: whole table aggregate
                                  condition: 1=1 (count whole sink)
- `sync_mode='incremental'`      → source/condition gated on the
                                  watermark column using `:ngay` (single
                                  business day window, T+1 bank pattern)
- `sync_mode='cdc'`              → same as incremental; CDC pipelines
                                  use `pipeline_tables.watermark_column`
                                  (typically updated_at) for daily count.

When `watermark_column` is missing on an incremental/cdc table we fall
back to full_load semantics with a warning baked into the SQL (comment),
so operators see WHY the rule may over-count and can flip to 'custom'.

Identifier hardening
--------------------
All identifiers (source_schema, source_table, watermark_column, checksum
columns) are validated against `_IDENT_RE` before composition. Output SQL
is plain text — `:ngay` remains a bind placeholder consumed by
`reconciliation_validator.bind_ngay` at execute time.

Comparison modes (mig 063)
--------------------------
- `count`            → SELECT COUNT(*) — original v1.1 behaviour.
- `checksum`         → SELECT COUNT(*), <hash-aggregate> — full scan
                       deterministic across source vs dest.
- `sampled_checksum` → same as checksum but rows pre-filtered by a
                       reproducible sampling predicate keyed on the
                       business day so source + dest pick the SAME rows.

Hash strategy
-------------
We use the well-known md5+substring+bitstring trick that is portable
across PG and StarRocks/MySQL:

  sum( ('x' || substring(md5(concat_ws('|', col_i::text, ...)),1,15))
        ::bit(60)::bigint )

- Per-row: concat all chosen columns with a `|` separator, NULL-safe via
  concat_ws (so 'a' + NULL renders 'a|', not NULL, eliminating a whole
  class of false matches).
- 60-bit prefix of md5 is enough to avoid practical collisions at billion-
  row scale while staying inside `bigint`. The hex prefix is read as a
  signed integer.
- Aggregated with `sum`, which is commutative — source and dest can scan
  in any order and the row-set sum still matches.
- On MySQL/StarRocks `bit(60)::bigint` isn't a thing; we use the
  conv(substring(md5(...),1,15),16,10) → unsigned bigint cast instead.

Sampling strategy
-----------------
Source and lakehouse both bucket on the same 60-bit MD5 prefix. The SQL
syntax is rendered per dialect, but the arithmetic is identical; this avoids
the earlier PostgreSQL `hashtext` vs MySQL `md5` bucket mismatch.

The "seed" is the business day (`:ngay`) so a rule re-run on the same day
hits the same sampled rows — important for incident investigation. Cross-
day comparisons get fresh samples by design.

Why one consolidated module
---------------------------
Keeping count + checksum + sampling SQL adjacent means a reviewer can
read the entire reconciliation surface without bouncing across files.
Three dialects × three modes × two sync_modes = 18 cells; the table-of-
cases approach below makes the matrix easy to audit.
"""
from __future__ import annotations

import re
from decimal import Decimal
from typing import Iterable, Optional

from app.core.exceptions import ValidationException
from app.models.pipeline_table import PipelineTable
from app.services.source_filter import validate_source_filter

# Allow letters, digits, underscore, #, and $ (for Oracle C## schemas and $ tables); up to 127 chars.
_IDENT_RE = re.compile(r"^[A-Za-z_#\$][A-Za-z0-9_#\$]{0,127}$")


def _qident(name: str, field: str) -> str:
    """Validate `name` and return it unquoted. See migration 061 notes."""
    if not name or not _IDENT_RE.match(name):
        raise ValidationException(f"Định danh {field} không hợp lệ: {name!r}")
    return name


def _fqn(pt: PipelineTable) -> str:
    schema_part = ""
    if pt.source_schema:
        schema_part = _qident(pt.source_schema, "source_schema") + "."
    return f"{schema_part}{_qident(pt.source_table, 'source_table')}"


def _column_list(pt: PipelineTable, override: Optional[Iterable[str]]) -> list[str]:
    """Resolve the column set for checksum.

    - If `override` is a non-empty iterable, use it verbatim (validated).
    - Else fall back to `pipeline_tables.field_mappings[*].source`.
    - SELECT-* JDBC tables usually have no mappings, so finally use the
      captured `source_schema_snapshot` column order.

    Raises ValidationException when no columns can be resolved (zero
    field_mappings + empty override) — a checksum over no columns is
    nonsense and we'd silently always-match.
    """
    if override:
        cols = [str(c) for c in override if c]
        if cols:
            return [_qident(c, "checksum_column") for c in cols]

    mappings = pt.field_mappings or []
    derived: list[str] = []
    for m in mappings:
        if not isinstance(m, dict):
            continue
        src = m.get("source_column") or m.get("source") or m.get("name")
        if src:
            derived.append(str(src))
    if not derived:
        for item in pt.source_schema_snapshot or []:
            if not isinstance(item, dict):
                continue
            src = item.get("name") or item.get("column_name")
            if src:
                derived.append(str(src))
    if not derived:
        raise ValidationException(
            "Không xác định được cột để checksum — chỉ định danh sách cột "
            "hoặc refresh catalog/schema snapshot của bảng nguồn."
        )
    return list(dict.fromkeys(_qident(c, "checksum_column") for c in derived))


def validate_checksum_dialect(mode: str, db_type: str) -> None:
    """Reject cross-engine checksum combinations not proven equivalent.

    Oracle and SQL Server need explicit canonical serialization for dates,
    decimals, binary and NULL values before a hash can be compared with the
    lakehouse. The old implementation emitted MySQL functions directly on
    those sources, which either failed at the DB or could report false drift.
    Count reconciliation remains supported for every JDBC source dialect.
    """
    if mode not in ("checksum", "sampled_checksum"):
        return
    dialect = (db_type or "").lower()
    if dialect not in ("postgresql", "mysql"):
        raise ValidationException(
            f"{mode} chưa an toàn cho nguồn {db_type!r} -> lakehouse; "
            "hãy dùng count. Hệ thống từ chối để tránh lỗi cú pháp hoặc "
            "kết quả hash sai."
        )


def _snapshot_type_for_column(pt: PipelineTable, column: str) -> str | None:
    """Best-effort source type lookup from pipeline_tables.source_schema_snapshot."""
    snapshot = pt.source_schema_snapshot or []
    target = column.lower()
    for item in snapshot:
        if not isinstance(item, dict):
            continue
        raw_name = (
            item.get("name")
            or item.get("column_name")
            or item.get("source_column")
        )
        if raw_name is None or str(raw_name).lower() != target:
            continue
        raw_type = (
            item.get("data_type")
            or item.get("column_type")
            or item.get("type")
        )
        return str(raw_type) if raw_type else None
    return None


def _type_family(data_type: str | None) -> str | None:
    """Collapse vendor data types into date/numeric/text families."""
    if not data_type:
        return None
    t = data_type.strip().lower()
    if any(tok in t for tok in ("timestamp", "datetime", "date")):
        return "date"
    if any(
        tok in t
        for tok in (
            "number",
            "numeric",
            "decimal",
            "bigint",
            "integer",
            "int",
            "smallint",
            "tinyint",
            "float",
            "double",
            "real",
        )
    ):
        return "numeric"
    if any(
        tok in t
        for tok in ("varchar", "nvarchar", "char", "nchar", "string", "text", "clob")
    ):
        return "text"
    return None


def _key_granularity(column: str) -> str | None:
    """Recognise common bank date keys without mistaking updated_date for a key."""
    compact = re.sub(r"[^A-Za-z0-9]", "", column or "").upper()
    month_suffixes = (
        "MOKEY",
        "MONTHKEY",
        "MONTHID",
        "MONTHCODE",
        "YYYYMM",
        "YYYYMMKEY",
    )
    day_suffixes = (
        "DAYKEY",
        "DATEKEY",
        "DAYID",
        "DATEID",
        "NGAYKEY",
        "NGAYID",
        "YYYYMMDD",
        "YYYYMMDDKEY",
    )
    if any(compact == s or compact.endswith(s) for s in month_suffixes):
        return "month_key"
    if any(compact == s or compact.endswith(s) for s in day_suffixes):
        return "day_key"
    return None


def _watermark_profile(pt: PipelineTable) -> tuple[str, str]:
    """Return (granularity, storage): date/date, day_key/numeric, etc.

    Incremental pipelines in this estate commonly use NUMBER keys such as
    DAY_KEY=YYYYMMDD and MO_KEY=YYYYMM. Treating those as DATE columns makes
    Oracle raise ORA-00932. Snapshot type wins; column-name heuristics fill in
    old rows that do not have source_schema_snapshot yet.
    """
    wm = pt.watermark_column or ""
    family = _type_family(_snapshot_type_for_column(pt, wm))
    key = _key_granularity(wm)

    if family == "date":
        return ("date", "date")
    if key:
        return (key, "text" if family == "text" else "numeric")
    if family == "numeric":
        raise ValidationException(
            "Không tự sinh đối soát theo ngày cho watermark numeric "
            f"{wm!r} nếu không phải DAY_KEY/MO_KEY. Hãy cấu hình custom rule."
        )
    return ("date", "date")


def _source_period_expr(db_type: str, granularity: str, *, next_day: bool = False) -> str:
    """Render YYYYMMDD/YYYYMM from :ngay in the source dialect."""
    if db_type == "postgresql":
        date_expr = "CAST(:ngay AS DATE)"
        if next_day:
            date_expr = f"({date_expr} + INTERVAL '1 day')"
        fmt = "YYYYMMDD" if granularity == "day_key" else "YYYYMM"
        return f"TO_CHAR({date_expr}, '{fmt}')"

    if db_type == "oracle":
        date_expr = "TO_DATE(:ngay, 'YYYY-MM-DD')"
        if next_day:
            date_expr = f"{date_expr} + 1"
        fmt = "YYYYMMDD" if granularity == "day_key" else "YYYYMM"
        return f"TO_CHAR({date_expr}, '{fmt}')"

    if db_type == "sqlserver":
        date_expr = "CAST(:ngay AS date)"
        if next_day:
            date_expr = f"DATEADD(day, 1, {date_expr})"
        fmt = "yyyyMMdd" if granularity == "day_key" else "yyyyMM"
        return f"FORMAT({date_expr}, '{fmt}')"

    date_expr = "CAST(:ngay AS DATE)"
    if next_day:
        date_expr = f"DATE_ADD({date_expr}, INTERVAL 1 DAY)"
    fmt = "%Y%m%d" if granularity == "day_key" else "%Y%m"
    return f"DATE_FORMAT({date_expr}, '{fmt}')"


def _source_key_expr(
    db_type: str,
    granularity: str,
    storage: str,
    *,
    next_day: bool = False,
) -> str:
    expr = _source_period_expr(db_type, granularity, next_day=next_day)
    if storage != "numeric":
        return expr
    if db_type == "oracle":
        return f"TO_NUMBER({expr})"
    if db_type == "mysql":
        return f"CAST({expr} AS UNSIGNED)"
    return f"CAST({expr} AS BIGINT)"


def _dest_period_expr(granularity: str, *, next_day: bool = False) -> str:
    date_expr = "DATE(:ngay)"
    if next_day:
        date_expr = f"DATE_ADD({date_expr}, INTERVAL 1 DAY)"
    fmt = "%Y%m%d" if granularity == "day_key" else "%Y%m"
    return f"DATE_FORMAT({date_expr}, '{fmt}')"


def _dest_key_expr(granularity: str, storage: str, *, next_day: bool = False) -> str:
    expr = _dest_period_expr(granularity, next_day=next_day)
    if storage == "numeric":
        return f"CAST({expr} AS BIGINT)"
    return expr


def _day_window_predicate(pt: PipelineTable, db_type: str) -> str:
    """Return a source-side date/day-key/month-key predicate."""
    wm = _qident(pt.watermark_column or "", "watermark_column")
    granularity, storage = _watermark_profile(pt)
    if granularity == "day_key":
        start = _source_key_expr(db_type, granularity, storage)
        end = _source_key_expr(db_type, granularity, storage, next_day=True)
        return f"{wm} >= {start} AND {wm} < {end}"
    if granularity == "month_key":
        month = _source_key_expr(db_type, granularity, storage)
        return f"{wm} = {month}"

    if db_type == "postgresql":
        return (
            f"{wm} >= CAST(:ngay AS DATE) "
            f"AND {wm} <  (CAST(:ngay AS DATE) + INTERVAL '1 day')"
        )
    if db_type == "oracle":
        # Oracle: TRUNC cắt time-part. TO_DATE + 1 cho next-day boundary.
        # :ngay bind param giữ nguyên — được thay bởi bind_ngay() trước khi
        # chạy (format YYYY-MM-DD), Oracle cast DATE literal không cần format
        # nếu NLS_DATE_FORMAT = 'YYYY-MM-DD', nhưng để an toàn dùng TO_DATE.
        return (
            f"TRUNC({wm}) >= TO_DATE(:ngay, 'YYYY-MM-DD') "
            f"AND TRUNC({wm}) < TO_DATE(:ngay, 'YYYY-MM-DD') + 1"
        )
    if db_type == "sqlserver":
        return (
            f"{wm} >= CAST(:ngay AS date) "
            f"AND {wm} <  DATEADD(day, 1, CAST(:ngay AS date))"
        )
    # MySQL + fallback for unknown.
    return (
        f"{wm} >= CAST(:ngay AS DATE) "
        f"AND {wm} <  DATE_ADD(CAST(:ngay AS DATE), INTERVAL 1 DAY)"
    )


def _dest_day_window_predicate(pt: PipelineTable) -> str:
    """Dest is always StarRocks (MySQL wire) — single dialect."""
    wm = _qident(pt.watermark_column or "", "watermark_column")
    granularity, storage = _watermark_profile(pt)
    if granularity == "day_key":
        start = _dest_key_expr(granularity, storage)
        end = _dest_key_expr(granularity, storage, next_day=True)
        return f"{wm} >= {start} AND {wm} < {end}"
    if granularity == "month_key":
        month = _dest_key_expr(granularity, storage)
        return f"{wm} = {month}"

    return (
        f"{wm} >= DATE(:ngay) "
        f"AND {wm} <  DATE_ADD(DATE(:ngay), INTERVAL 1 DAY)"
    )


# ─────────────────────────────────────────────────────────────────────
#  Mode 1: COUNT (v1.1 behaviour — kept for backward compat)
# ─────────────────────────────────────────────────────────────────────

def _source_scope_predicates(
    pt: PipelineTable,
    db_type: str,
    *,
    include_window: bool = True,
) -> list[str]:
    """Return the exact source subset expected to exist in the target.

    ``where_filter`` is intentionally source-side only. The target should be
    counted without that filter so stale rows left by an unsafe historical
    filter change are visible as a reconciliation mismatch.
    """
    validate_source_filter(
        pt.where_filter,
        watermark_column=(
            pt.watermark_column if pt.sync_mode != "full_load" else None
        ),
    )
    predicates: list[str] = []
    if pt.where_filter and pt.where_filter.strip():
        predicates.append(f"({pt.where_filter.strip()})")
    if (
        include_window
        and pt.sync_mode != "full_load"
        and pt.watermark_column
    ):
        predicates.append(_day_window_predicate(pt, db_type))
    return predicates


def _where_suffix(predicates: list[str]) -> str:
    return " WHERE " + " AND ".join(predicates) if predicates else ""


def derive_source_sql(pt: PipelineTable, db_type: str = "postgresql") -> str:
    """Source-side `SELECT COUNT(*)` for a pipeline_tables row.

    `db_type` selects the day-window arithmetic dialect. Unknown db_types
    fall back to MySQL-compatible syntax (sqlglot parses under both).
    Supported: postgresql, mysql, oracle, sqlserver.
    """
    fqn = _fqn(pt)

    predicates = _source_scope_predicates(pt, db_type)
    if pt.sync_mode == "full_load" or not pt.watermark_column:
        return (
            f"/* AUTO:full_load */ SELECT COUNT(*) FROM {fqn}"
            f"{_where_suffix(predicates)}"
        )

    if db_type == "postgresql":
        tag = "pg"
    elif db_type == "oracle":
        tag = "oracle"
    elif db_type == "sqlserver":
        tag = "sqlserver"
    else:
        tag = "mysql"
    return (
        f"/* AUTO:incremental:{tag} */ SELECT COUNT(*) FROM {fqn}"
        f"{_where_suffix(predicates)}"
    )


def derive_condition(pt: PipelineTable) -> str:
    """WHERE-suffix used for the StarRocks dest-side count."""
    if pt.sync_mode == "full_load" or not pt.watermark_column:
        return "1=1"
    return _dest_day_window_predicate(pt)


# ─────────────────────────────────────────────────────────────────────
#  Mode 2 + 3: CHECKSUM / SAMPLED_CHECKSUM
# ─────────────────────────────────────────────────────────────────────
#
#  Each helper returns a *single* SELECT that yields exactly two columns:
#    row_count BIGINT,  checksum_value BIGINT
#  Callers (reconciliation_executor) unpack the row and store both into
#  reconciliation_log. The aggregate is `sum(...)` so it commutes — no
#  ordering required between source and dest scans.
# ─────────────────────────────────────────────────────────────────────


def _pg_row_hash_expr(cols: list[str]) -> str:
    """PG: 60-bit prefix of md5 over concat_ws of cols, all cast to text."""
    pieces = ", ".join(f"{c}::text" for c in cols)
    return (
        "( 'x' || substring(md5(concat_ws('|', "
        f"{pieces})), 1, 15) )::bit(60)::bigint"
    )


def _mysql_row_hash_expr(cols: list[str]) -> str:
    """MySQL/StarRocks: conv(15 hex chars of md5, 16, 10) → unsigned bigint.

    `cast(... as signed)` to land in BIGINT so sum() doesn't overflow
    UNSIGNED on large row counts. The high bit is randomised by md5 so the
    signed/unsigned interpretation is uniformly distributed and matches
    PG's `bit(60)::bigint` mapping (both produce a signed int from the
    same hex prefix)."""
    pieces = ", ".join(f"CAST({c} AS CHAR)" for c in cols)
    return (
        "CAST(CONV(SUBSTRING(MD5(CONCAT_WS('|', "
        f"{pieces})), 1, 15), 16, 10) AS SIGNED)"
    )


def derive_checksum_sql(
    pt: PipelineTable,
    db_type: str = "postgresql",
    columns: Optional[Iterable[str]] = None,
) -> str:
    """Source-side `SELECT COUNT(*), SUM(hash)` over all rows in the day window.

    Result columns are positional: (row_count, checksum_value).
    Supported db_type: postgresql, mysql. Other dialects are rejected instead
    of emitting invalid or non-equivalent cross-engine hash SQL.
    """
    validate_checksum_dialect("checksum", db_type)
    fqn = _fqn(pt)
    cols = _column_list(pt, columns)

    if db_type == "postgresql":
        hash_expr = _pg_row_hash_expr(cols)
        tag = "pg"
    else:
        hash_expr = _mysql_row_hash_expr(cols)
        tag = "mysql"

    predicates = _source_scope_predicates(pt, db_type)
    if pt.sync_mode == "full_load" or not pt.watermark_column:
        return (
            f"/* AUTO:checksum:full_load:{tag} */ "
            f"SELECT COUNT(*), COALESCE(SUM({hash_expr}), 0) FROM {fqn}"
            f"{_where_suffix(predicates)}"
        )

    return (
        f"/* AUTO:checksum:incremental:{tag} */ "
        f"SELECT COUNT(*), COALESCE(SUM({hash_expr}), 0) FROM {fqn}"
        f"{_where_suffix(predicates)}"
    )


def derive_checksum_dest_sql(
    pt: PipelineTable,
    sink_fqn: str,
    columns: Optional[Iterable[str]] = None,
) -> str:
    """Dest-side checksum SELECT against StarRocks (MySQL wire).

    `sink_fqn` is composed by the executor (catalog.namespace.table) since
    the dest catalog depends on layer (default_catalog for mart, etc.) and
    isn't on the PipelineTable row.
    """
    cols = _column_list(pt, columns)
    hash_expr = _mysql_row_hash_expr(cols)

    if pt.sync_mode == "full_load" or not pt.watermark_column:
        return (
            f"/* AUTO:checksum:dest:full_load */ "
            f"SELECT COUNT(*), COALESCE(SUM({hash_expr}), 0) FROM {sink_fqn}"
        )

    pred = _dest_day_window_predicate(pt)
    return (
        f"/* AUTO:checksum:dest:incremental */ "
        f"SELECT COUNT(*), COALESCE(SUM({hash_expr}), 0) FROM {sink_fqn} "
        f"WHERE {pred}"
    )


# ─────────────────────────────────────────────────────────────────────
#  SAMPLED_CHECKSUM
# ─────────────────────────────────────────────────────────────────────
#
#  The sampling predicate must agree between source and dest. We hash the
#  *same* columns we checksum (cols arg) and take rows whose hash mod
#  10000 < bucket. Bucket = round(sample_percent * 100) → exact ratio.
#
#  This is deterministic given fixed cols + fixed pct + fixed day window;
#  source rows that survive the predicate land in the sink and therefore
#  appear in the dest scan with the same predicate satisfied (provided
#  the ingest is faithful — which is exactly what we're checking).
# ─────────────────────────────────────────────────────────────────────


def _bucket_from_pct(pct: Decimal | float) -> int:
    """Map 0 < pct <= 100 → integer in (0, 10000]. CHECK constraint at the
    DB layer keeps pct in range; assert here as defence in depth."""
    p = float(pct)
    if p <= 0 or p > 100:
        raise ValidationException(
            f"sample_percent {pct} ngoài khoảng (0, 100]"
        )
    bucket = round(p * 100)  # 0.01% → 1, 100% → 10000
    if bucket < 1:
        bucket = 1
    return bucket


def _pg_sample_predicate(cols: list[str], bucket: int) -> str:
    """PG: bucket on the same MD5 prefix the lakehouse renders."""
    return f"({_pg_row_hash_expr(cols)} % 10000) < {bucket}"


def _mysql_sample_predicate(cols: list[str], bucket: int) -> str:
    """MySQL/StarRocks: same idea via md5 mod 10000."""
    pieces = ", ".join(f"CAST({c} AS CHAR)" for c in cols)
    return (
        "(CAST(CONV(SUBSTRING(MD5(CONCAT_WS('|', "
        f"{pieces})), 1, 15), 16, 10) AS SIGNED) % 10000 + 10000) % 10000 "
        f"< {bucket}"
    )


def derive_sampled_checksum_sql(
    pt: PipelineTable,
    sample_percent: Decimal | float,
    db_type: str = "postgresql",
    columns: Optional[Iterable[str]] = None,
) -> str:
    """Source-side sampled checksum SELECT. Two-column result, like full."""
    validate_checksum_dialect("sampled_checksum", db_type)
    fqn = _fqn(pt)
    cols = _column_list(pt, columns)
    bucket = _bucket_from_pct(sample_percent)

    if db_type == "postgresql":
        hash_expr = _pg_row_hash_expr(cols)
        sample_pred = _pg_sample_predicate(cols, bucket)
        tag = "pg"
    else:
        hash_expr = _mysql_row_hash_expr(cols)
        sample_pred = _mysql_sample_predicate(cols, bucket)
        tag = "mysql"

    preds: list[str] = [sample_pred]
    preds.extend(_source_scope_predicates(pt, db_type))
    where_clause = " AND ".join(preds)

    return (
        f"/* AUTO:sampled_checksum:{tag} bucket={bucket}/10000 */ "
        f"SELECT COUNT(*), COALESCE(SUM({hash_expr}), 0) "
        f"FROM {fqn} WHERE {where_clause}"
    )


def derive_sampled_checksum_dest_sql(
    pt: PipelineTable,
    sink_fqn: str,
    sample_percent: Decimal | float,
    columns: Optional[Iterable[str]] = None,
) -> str:
    """Dest-side sampled checksum SELECT against the lakehouse (StarRocks).

    The source renderer uses the same MD5-prefix integer, so both sides
    deterministically select the same bucket for canonically equal values.
    """
    cols = _column_list(pt, columns)
    hash_expr = _mysql_row_hash_expr(cols)
    bucket = _bucket_from_pct(sample_percent)
    sample_pred = _mysql_sample_predicate(cols, bucket)

    preds: list[str] = [sample_pred]
    if pt.sync_mode != "full_load" and pt.watermark_column:
        preds.append(_dest_day_window_predicate(pt))
    where_clause = " AND ".join(preds)

    return (
        f"/* AUTO:sampled_checksum:dest bucket={bucket}/10000 */ "
        f"SELECT COUNT(*), COALESCE(SUM({hash_expr}), 0) "
        f"FROM {sink_fqn} WHERE {where_clause}"
    )
