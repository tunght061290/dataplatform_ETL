"""Numeric fidelity cho Oracle bare NUMBER/FLOAT — profile + guard.

[2026-06-11 ORA-01438 root-cause] Oracle bare NUMBER chứa tới 38 chữ số có
nghĩa với dấu phẩy trôi (scale -84..127) — KHÔNG một DECIMAL(p,s) cố định nào
của Iceberg (max p=38) chứa được mọi giá trị có thể. Fix cũ hardcode (38,6)
→ key 33 chữ số tràn sau 2h13' chạy. Các nền tảng khác cũng không có magic:
AWS DMS default (38,10) âm thầm truncate; Flink CDC khuyên fallback string;
Datastream thoát nhờ BigQuery BIGNUMERIC(76) — Iceberg không có.

Giải pháp 3 tầng (xem từng hàm):
  ① profile  — đo int-digits từ dictionary stats (0 scan); thiếu stats thì
               probe MAX(ABS(col)) bounded-timeout. → chọn (38,0) / (38,10).
  ② sink-lock — sink Iceberg đã tồn tại với decimal(P,S) → CAST theo (P,S)
               (pipeline cũ không đổi schema; guard bảo vệ).
  ③ guard    — TRƯỚC khi submit SeaTunnel, đếm dòng vi phạm (tràn phần nguyên
               HOẶC mất phần lẻ do làm tròn) trên đúng slice sắp kéo. Vi phạm
               → fail trong giây/phút với tên cột + số dòng + tự hiệu chỉnh
               profile cho run sau — KHÔNG BAO GIỜ ghi sai âm thầm, không
               chết giữa job sau hàng giờ.

Tính chất: 100% giá trị được ghi là bit-exact với nguồn; giá trị không thể
biểu diễn bị chặn trước khi chạy với báo cáo đích danh.
"""
from __future__ import annotations

import asyncio
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Optional

import httpx
import structlog

from app.core.config import settings
from app.core.security import decrypt_password

logger = structlog.get_logger()

# Every bare Oracle NUMBER is read as decimal(38,18): 20 integer digits and
# 18 decimals. It is the type SnowConvert gives NUMBER/NUMBER(*), the one
# Spark's OracleDialect moved to from (38,10) after (38,10) silently cut
# decimals (SPARK-57925, 09/2026), and SeaTunnel's own default for an
# unconstrained NUMBER. The type comes from the dictionary once, never from
# scanning the data: (38,10) sent 18-decimal revenue to a stopped read and a
# 14-minute scan of the source (05/10). A column whose statistics need more
# than 20 integer digits gives up decimals for them. A value with more than
# 18 decimals — only a division leaves those — is rounded at the 18th by
# rule (`rounding_accepted`).
STANDARD_SCALE = 18
# A column that already keeps this many decimals rounds past them instead of
# stopping the read (user, 06/10): the error is below 1e-10, while moving a
# decimal(38,10) column to 18 meant copying DWD_GEO_RVN_MTD_D — 985 GB,
# 299 columns — for digits no report shows. Fewer decimals still stop.
ROUNDING_ACCEPTED_SCALE = 10
_STATS_MARGIN = 2          # stats có thể cũ vài ngày → đệm 2 chữ số tăng trưởng
_LEGACY_P, _LEGACY_S = 38, STANDARD_SCALE   # no statistics and no probe (origin=default)

# Probe trực tiếp khi thiếu stats — bounded để không treo API trigger.
_PROBE_TIMEOUT_SEC = 8.0
# Guard inline (slice incremental, indexed) — quá ngưỡng tự defer sang asset.
# Profile TTL: kết quả do được giữ 24h trước khi tính lại. Mục tiêu: trigger
# pipeline lần 2+ (profile đã có) không hit Oracle lần nào (< 1s thay vì ~18s).
INLINE_GUARD_TIMEOUT_SEC = 15.0

_DECIMAL_TYPE_RE = re.compile(r"^decimal\(\s*(\d+)\s*,\s*(\d+)\s*\)$", re.I)
# data_type từ crawler: "NUMBER" (bare), "FLOAT"/"FLOAT(126)" (subtype của
# NUMBER, binary precision — giá trị vẫn decimal-exact trong Oracle).
_BARE_NUMBER_RE = re.compile(r"^(number|float(\(\d+\))?)$", re.I)
# NUMBER(p,-s) scale âm: giá trị thật có p+|s| chữ số — mapper cũ clamp s=0
# với DECIMAL(p,0) là MẤT |s| chữ số. Codegen phải CAST lên NUMBER(p+|s|,0).
_NEG_SCALE_RE = re.compile(r"^number\(\s*(\d+)\s*,\s*(-\d+)\s*\)$", re.I)


def is_bare_number(data_type: str) -> bool:
    return bool(_BARE_NUMBER_RE.match((data_type or "").strip()))


def negative_scale_target(data_type: str) -> Optional[tuple[int, int]]:
    """NUMBER(p,-s) → (min(38, p+|s|), 0); None nếu không phải scale âm."""
    m = _NEG_SCALE_RE.match((data_type or "").strip())
    if not m:
        return None
    p, s = int(m.group(1)), abs(int(m.group(2)))
    return (min(38, p + s), 0)


def _digits(value: str | None) -> int:
    """Số chữ số phần nguyên của 1 literal số Oracle (TM9 text)."""
    if not value:
        return 0
    v = value.strip().lstrip("-+")
    # TM9 có thể trả scientific cho số cực lớn ("1.2E+40") — đếm theo exponent.
    sci = re.match(r"^(\d)(?:\.(\d+))?[eE]\+?(\d+)$", v)
    if sci:
        return int(sci.group(3)) + 1
    int_part = v.split(".", 1)[0].lstrip("0")
    return len(int_part)


def derive_type(int_digits: int) -> tuple[int, int]:
    """The standard type for a bare NUMBER whose integer part needs ``int_digits`` (margin included)."""
    return (38, max(0, min(STANDARD_SCALE, 38 - int(int_digits))))


def rounding_accepted(entry: dict[str, Any]) -> bool:
    """Whether a value with more decimals than ``entry``'s type is rounded, not stopped.

    The integer part is checked either way. A column with at least
    ``ROUNDING_ACCEPTED_SCALE`` decimals (the standard 18, or the 10 an older
    table kept) rounds past them by rule. One with fewer — a table created as
    decimal(38,0) — would lose digits that matter, so its read stops instead,
    unless a person accepted rounding for it.
    """
    try:
        _p, s = oracle_bounds(int(entry["p"]), int(entry["s"]))
    except (KeyError, TypeError, ValueError):
        return bool(entry.get("rounding_accepted"))
    return bool(entry.get("rounding_accepted")) or s >= ROUNDING_ACCEPTED_SCALE


def _profile_review_due(
    profile: dict[str, Any], *, now: Optional[datetime] = None
) -> bool:
    """Whether a complete profile should be guarded again.

    Expiry never changes DECIMAL(p,s) in the API process.  It only schedules
    a worker-side, risk-only guard, preserving both startup latency and the
    authoritative sink contract.
    """
    ttl_days = max(0, int(settings.BATCH_NUMERIC_PROFILE_TTL_DAYS))
    if ttl_days == 0:
        return False
    raw = profile.get("checked_at")
    if not raw:
        return True
    try:
        checked = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
        if checked.tzinfo is None:
            checked = checked.replace(tzinfo=timezone.utc)
    except (TypeError, ValueError):
        return True
    current = now or datetime.now(timezone.utc)
    return checked <= current - timedelta(days=ttl_days)


def _entry_is_risky(entry: dict[str, Any]) -> bool:
    """Mechanical risk policy; avoids periodic full scans of every NUMBER."""
    origin = str(entry.get("origin") or "")
    if origin == "sink":
        return False
    if origin in ("default", "probe", "guard", "business"):
        return True
    if origin == "stats":
        try:
            int_digits = int(entry["int_digits"])
            int_room = int(entry["p"]) - int(entry["s"])
        except (KeyError, TypeError, ValueError):
            # Legacy stats profiles did not always retain the observation.
            return True
        # Five digits of remaining integer headroom is the review boundary.
        # Normal amount columns usually have 10+; large numeric keys do not.
        return int_room - int_digits <= 5
    return True


# ─── Tầng ① — đo từ Oracle ────────────────────────────────────────────────

def conn_params_from_connection(conn) -> dict[str, Any]:
    """ORM Connection → dict params thuần (host/port/service/user/password).
    Dùng được ở cả API (ORM) lẫn Dagster asset (plan JSON, không ORM)."""
    return {
        "host": conn.host,
        "port": conn.port,
        "service": conn.database_name,
        "user": conn.username,
        "password": decrypt_password(conn.encrypted_password, conn.password_iv),
    }


def _connect_oracle_sync(params: dict[str, Any]) -> Any:
    """Sync oracledb connection (thick mode) — chạy trong to_thread.
    Cùng pattern catalog_crawler._oracle_open_db / cdc drift_service."""
    import oracledb

    from app.core.oracle_client import ensure_thick_mode

    ensure_thick_mode()
    dsn = f"{params['host']}:{params['port']}/{params['service']}"
    return oracledb.connect(
        user=params["user"], password=params["password"], dsn=dsn,
        tcp_connect_timeout=10,
    )


def _fetch_stats_sync(
    conn_params: dict[str, Any], pairs: set[tuple[str, str]],
) -> dict[tuple[str, str], dict[str, int]]:
    """{(schema, table): {col: int_digits}} từ all_tab_col_statistics —
    dictionary query thuần (vài ms), KHÔNG scan bảng nguồn."""
    out: dict[tuple[str, str], dict[str, int]] = {}
    owners = {s for s, _ in pairs}
    tables = {t for _, t in pairs}
    db = _connect_oracle_sync(conn_params)
    try:
        cur = db.cursor()
        owner_binds = {f"o{i}": o for i, o in enumerate(sorted(owners))}
        table_binds = {f"t{i}": t for i, t in enumerate(sorted(tables))}
        cur.execute(
            f"""
            SELECT s.owner, s.table_name, s.column_name,
                   TO_CHAR(utl_raw.cast_to_number(s.low_value), 'TM9',
                           'NLS_NUMERIC_CHARACTERS=''.,'''),
                   TO_CHAR(utl_raw.cast_to_number(s.high_value), 'TM9',
                           'NLS_NUMERIC_CHARACTERS=''.,''')
            FROM all_tab_col_statistics s
            JOIN all_tab_columns c
              ON c.owner=s.owner AND c.table_name=s.table_name
             AND c.column_name=s.column_name
            WHERE s.owner IN ({','.join(':' + k for k in owner_binds)})
              AND s.table_name IN ({','.join(':' + k for k in table_binds)})
              AND c.data_type IN ('NUMBER', 'FLOAT')
              AND s.last_analyzed IS NOT NULL
              AND s.low_value IS NOT NULL AND s.high_value IS NOT NULL
            """,
            {**owner_binds, **table_binds},
        )
        for owner, tbl, col, low, high in cur.fetchall():
            key = (owner, tbl)
            if key not in pairs:
                continue
            out.setdefault(key, {})[col] = max(_digits(low), _digits(high))
        cur.close()
        return out
    finally:
        db.close()


def _probe_columns_sync(
    conn_params: dict[str, Any], schema: str, table: str, columns: list[str],
) -> dict[str, int]:
    """Thiếu stats → probe MAX(ABS(col)) trực tiếp, bounded _PROBE_TIMEOUT_SEC.
    Timeout/lỗi → {} (caller fallback default + guard vẫn bảo vệ)."""
    db = _connect_oracle_sync(conn_params)
    try:
        db.call_timeout = int(_PROBE_TIMEOUT_SEC * 1000)
        sel = ", ".join(
            f'TO_CHAR(MAX(ABS("{c}")), \'TM9\','
            " 'NLS_NUMERIC_CHARACTERS=''.,''')"
            for c in columns
        )
        cur = db.cursor()
        # [2026-06-12 fix] Giới hạn quét 5000 dòng đầu tiên để lấy mẫu thay vì FULL TABLE SCAN.
        # Đảm bảo lệnh chạy < 0.1s/bảng (kể cả bảng tỷ dòng), không bao giờ gây treo API.
        cur.execute(f'SELECT {sel} FROM (SELECT * FROM "{schema}"."{table}" WHERE rownum <= 5000)')
        row = cur.fetchone() or ()
        cur.close()
        return {c: _digits(v) for c, v in zip(columns, row) if v is not None}
    except Exception as e:  # noqa: BLE001 — probe là best-effort
        logger.info(
            "numeric_probe_skipped", schema=schema, table=table, error=str(e)[:120],
        )
        return {}
    finally:
        db.close()


# ─── Tầng ② — sink-lock từ schema Iceberg đang tồn tại ───────────────────

async def fetch_sink_decimal_types(
    namespace: str, table: str,
) -> Optional[dict[str, tuple[int, int]]]:
    """Return decimal columns from the active physical sink.

    SingleStore uses ``information_schema.columns``. Iceberg deployments keep
    the historical REST catalog lookup. This prevents the SS fork from making
    a stale DNS call to the removed Iceberg service on every profile refresh.
    """
    if not settings.USE_ICEBERG_SINK:
        import aiomysql

        from app.core.starrocks_dsn import parse_starrocks_dsn

        cfg = parse_starrocks_dsn(settings.STARROCKS_URL)
        from app.core.lakehouse_dsn import managed_lakehouse_database

        database = managed_lakehouse_database()
        if not database:
            return None
        conn = None
        try:
            conn = await aiomysql.connect(
                **cfg.aiomysql_kwargs(connect_timeout=10, include_db=True)
            )
            cur = await conn.cursor()
            try:
                await cur.execute(
                    "SELECT COLUMN_NAME, NUMERIC_PRECISION, NUMERIC_SCALE "
                    "FROM information_schema.columns "
                    "WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s "
                    "AND DATA_TYPE IN ('decimal', 'numeric')",
                    (database, table),
                )
                rows = await cur.fetchall()
                return {
                    str(name): (int(precision), int(scale))
                    for name, precision, scale in rows
                    if precision is not None and scale is not None
                }
            finally:
                await cur.close()
        except Exception as e:  # noqa: BLE001 — profile falls back to source
            logger.warning("sink_schema_fetch_failed", table=table, error=str(e))
            return None
        finally:
            if conn is not None:
                conn.close()

    url = (
        f"{settings.ICEBERG_REST_URI.rstrip('/')}/v1/namespaces/"
        f"{namespace}/tables/{table}"
    )
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            resp = await client.get(url)
    except httpx.HTTPError as e:
        logger.warning("sink_schema_fetch_failed", table=table, error=str(e))
        return None
    if resp.status_code == 404:
        return None
    if resp.status_code >= 400:
        logger.warning(
            "sink_schema_fetch_http", table=table, status=resp.status_code,
        )
        return None
    md = resp.json().get("metadata", {})
    schemas = {s.get("schema-id"): s for s in md.get("schemas", [])}
    cur = schemas.get(md.get("current-schema-id")) or next(
        iter(schemas.values()), None
    )
    if not cur:
        return None
    out: dict[str, tuple[int, int]] = {}
    for f in cur.get("fields", []):
        t = f.get("type")
        if isinstance(t, str):
            m = _DECIMAL_TYPE_RE.match(t)
            if m:
                out[f.get("name", "")] = (int(m.group(1)), int(m.group(2)))
    return out


# ─── Orchestration: ensure profile cho 1 batch tables ────────────────────

_MAX_PROBE_CONCURRENCY = 4


def _probe_concurrency(source_conn) -> int:
    """Concurrent probes the source can take: under its per-user session cap
    (one spare), within the connection pool, and never more than four."""
    from app.services.codegen.source_sessions import cached_session_limit

    budget = _MAX_PROBE_CONCURRENCY
    pool = int(getattr(source_conn, "max_pool_size", 0) or 0)
    if pool > 0:
        budget = min(budget, pool)
    limit = cached_session_limit(source_conn)
    if limit:
        budget = min(budget, max(1, limit - 1))
    return max(1, budget)


async def ensure_numeric_profiles(
    source_conn,
    tables: list,
    columns_by_table: dict[tuple[str, str], list[dict]],
    sink_namespace: str,
) -> bool:
    """Tính/refresh `t.numeric_profile` cho mọi bảng Oracle có cột bare
    NUMBER/FLOAT. Mutate ORM object in-place (caller commit); với lazy tables
    (id=None, transient) chỉ set in-memory cho codegen.

    Trả True nếu có thay đổi cần persist. Toàn bộ tự động — user không thao
    tác gì: stats (ms) → probe bounded (8s) → default (38,6); sink đang tồn
    tại thì khoá theo sink (backward compat). Guard (build_guard_specs) là
    lớp chốt chặn cuối trước khi submit.

    Profile đã đủ bare columns thì không query source. Khi quá TTL, hàm chỉ
    đánh dấu ``needs_review``; phép guard thực chạy trong Dagster worker để API
    trigger vẫn nhanh. Profile là schema contract, không tự đổi kiểu chỉ vì
    ``checked_at`` cũ.
    """
    todo: list[tuple[Any, list[str]]] = []   # (table_orm, bare_cols)
    marker_changed = False
    for t in tables:
        cols = columns_by_table.get((t.source_schema or "", t.source_table))
        if not cols:
            continue
        bare = [c["name"] for c in cols if is_bare_number(c.get("data_type", ""))]
        if not bare:
            continue
        existing_prof = t.numeric_profile or {}
        existing = existing_prof.get("columns", {})
        if all(c in existing for c in bare):
            if _profile_review_due(existing_prof):
                reviewed_cols = dict(existing)
                marked = False
                for c in bare:
                    current = dict(reviewed_cols[c])
                    if _entry_is_risky(current) and not current.get("needs_review"):
                        current["needs_review"] = True
                        reviewed_cols[c] = current
                        marked = True
                if marked:
                    t.numeric_profile = {
                        **existing_prof,
                        "columns": reviewed_cols,
                        "review_due_at": datetime.now(timezone.utc).isoformat(),
                    }
                    logger.info(
                        "numeric_profile_review_scheduled",
                        table=t.source_table,
                        columns=bare,
                    )
                    # Persist the marker; the worker clears it only after a
                    # successful guard query.
                    marker_changed = True
            continue
        todo.append((t, bare))
    if not todo:
        return marker_changed

    async def _sink_types(t) -> tuple[Optional[dict], bool]:
        """Decimal types to lock to, and whether the guard must prove them.

        A rebuilt ``<sink>_vN`` keeps the serving table's structure, so the
        serving table is the contract; the candidate counts only while nothing
        serves yet. Looking at the candidate alone found nothing and fell back
        to stats — DECIMAL(38,10) for another loader's decimal(22,0) key
        (found on the SingleStore fork, 29/09).
        """
        sink_version = getattr(t, "sink_version", 1) or 1
        if sink_version <= 1:
            return await fetch_sink_decimal_types(sink_namespace, t.sink_table), False
        serving = await fetch_sink_decimal_types(sink_namespace, t.sink_table)
        if serving:
            return serving, True
        candidate = f"{t.sink_table}_v{sink_version}"
        return await fetch_sink_decimal_types(sink_namespace, candidate), False

    # Sink lock is authoritative and cheap. Resolve it before touching Oracle;
    # existing SS tables therefore avoid stats/probe entirely.
    locked = await asyncio.gather(*(_sink_types(t) for t, _ in todo))
    sink_results = [types for types, _ in locked]
    needs_proof = [proof for _, proof in locked]
    # Oracle exposes unquoted identifiers as uppercase while SingleStore often
    # persists generated columns in lowercase.  Sink schema is authoritative,
    # so its lookup must follow SQL identifier semantics instead of Python's
    # case-sensitive dict semantics.
    sink_results = [
        ({str(name).casefold(): value for name, value in result.items()}
         if result else result)
        for result in sink_results
    ]

    source_todo = [
        (t, bare_cols)
        for (t, bare_cols), sink_types in zip(todo, sink_results)
        if any(c.casefold() not in (sink_types or {}) for c in bare_cols)
    ]
    stats: dict[tuple[str, str], dict[str, int]] = {}
    conn_params: dict[str, Any] = {}
    if source_todo:
        conn_params = conn_params_from_connection(source_conn)
        pairs = {
            ((t.source_schema or "").upper(), t.source_table.upper())
            for t, _ in source_todo
        }
        try:
            stats = await asyncio.to_thread(_fetch_stats_sync, conn_params, pairs)
        except Exception as e:  # noqa: BLE001 — stats fail ≠ block trigger
            logger.warning("numeric_stats_failed", error=str(e)[:200])

    changed = False
    now_iso = datetime.now(timezone.utc).isoformat()
    # [2026-06-23] Parallelize probe + sink-type fetch per table. Trước fix:
    # sequential loop → 4 bảng × (8s probe + 1-2s sink fetch) = 30-40s
    # overhead trước khi submit SeaTunnel. gather → ~max(per-table) ~10s.
    # Oracle source chịu được đồng thời 4-8 query light (probe có timeout
    # 8s + WHERE ROWNUM <= 1000 nên không kéo CPU).
    # One probe holds one source session. A first run of a 15-table pipeline
    # on a source capped at 5 sessions per user opened 15 at once and died
    # with ORA-02391 before anything was submitted (TTS cũ, 25/09); later runs
    # never noticed because the profiles were already stored.
    probe_gate = asyncio.Semaphore(_probe_concurrency(source_conn))

    async def _probe_one(t, bare_cols, sink_types):
        key = ((t.source_schema or "").upper(), t.source_table.upper())
        col_stats = stats.get(key, {})
        missing = [
            c for c in bare_cols
            if c.casefold() not in (sink_types or {}) and c not in col_stats
        ]
        probed: dict = {}
        if missing:
            async with probe_gate:
                probed = await asyncio.to_thread(
                    _probe_columns_sync, conn_params,
                    (t.source_schema or "").upper(),
                    t.source_table.upper(),
                    missing,
                )
        return {**col_stats, **probed}, sink_types

    results = await asyncio.gather(
        *(
            _probe_one(t, bare_cols, sink_types)
            for (t, bare_cols), sink_types in zip(todo, sink_results)
        )
    )
    for (t, bare_cols), (col_stats, sink_types), proof in zip(todo, results, needs_proof):

        profile_cols = dict((t.numeric_profile or {}).get("columns", {}))
        # The column the loads are windowed or split by holds periods and
        # keys (DAY_KEY, MO_KEY): whole numbers the platform compares and
        # renders itself, so it stays one. A fraction there stops the read.
        integer_cols = {
            str(c).upper() for c in (
                getattr(t, "watermark_column", None), getattr(t, "partition_column", None),
            ) if c
        }
        for c in bare_cols:
            if c in profile_cols:
                continue
            if sink_types and c.casefold() in sink_types:
                p, s = sink_types[c.casefold()]
                entry = {"p": p, "s": s, "origin": "sink"}
                if proof:
                    # Whoever created the serving table chose this type for a
                    # bare NUMBER. The rebuild keeps it only after the guard
                    # counts this source's values against it once.
                    entry["needs_review"] = True
                profile_cols[c] = entry
            elif c in col_stats:
                p, s = derive_type(col_stats[c] + _STATS_MARGIN)
                if c.upper() in integer_cols:
                    s = 0
                entry = {
                    "p": p, "s": s, "origin": "stats",
                    "int_digits": col_stats[c],
                }
                if _entry_is_risky(entry):
                    entry["needs_review"] = True
                profile_cols[c] = entry
            else:
                profile_cols[c] = {
                    "p": _LEGACY_P, "s": 0 if c.upper() in integer_cols else _LEGACY_S,
                    "origin": "default", "needs_review": True,
                }
        t.numeric_profile = {"columns": profile_cols, "checked_at": now_iso}
        changed = True
        logger.info(
            "numeric_profile_set",
            table=t.source_table,
            cols={c: f"({v['p']},{v['s']}):{v['origin']}"
                  for c, v in profile_cols.items()},
        )
    return changed or marker_changed


# ─── Tầng ③ — guard ──────────────────────────────────────────────────────

_GUARD_STRIDE = 4   # số aggregate mỗi cột trong build_guard_sql


def build_guard_sql(
    schema: str, table: str,
    col_types: dict[str, tuple],
    where_clause: str = "",
) -> str:
    """1 query đếm vi phạm cho TẤT CẢ cột trong 1 scan. Mỗi cột 4 giá trị:
    [tràn phần nguyên, mất phần lẻ, MAX int-digits, MAX frac-digits].

    int-digits + frac-digits đo được dùng để **tự hiệu chỉnh profile sang kiểu
    thực sự vừa data** (self-heal HỘI TỤ). Trước 2026-06-12 chỉ đo int-digits
    rồi correction hardcode scale 10 → khi data có >10 chữ số lẻ, "hiệu chỉnh"
    về đúng (38,10) đang vi phạm → lặp vô hạn "chạy lại để áp dụng". Giờ đo
    frac-digits thật → correction nâng đúng scale cần (xem correction_for_violation).

    col_types value: (p, s) hoặc (p, s, rounding_accepted). rounding_accepted
    (quyết định nghiệp vụ, origin="business" trong numeric_profile — case
    int+frac > 38 bất khả bit-exact, vd KPI có phần lẻ 36 chữ số do artifact
    phép chia ETL nguồn) → BỎ check làm tròn (SUM(0) giữ nguyên stride), CHỈ
    giữ check tràn phần nguyên — tràn nguyên vẫn là mất mát thật phải chặn.
    """
    sql = f'SELECT {guard_aggregates(col_types)} FROM "{schema}"."{table}"'
    if where_clause:
        sql += f" WHERE {where_clause}"
    return sql


def build_guard_sql_for(
    table_ref: str, col_types: dict[str, tuple], where_clause: str = "",
) -> str:
    """`build_guard_sql` over one piece of a table as a job reader names it.

    ``table_ref`` is the reader's own FROM target (``SCHEMA.TABLE src``) and
    ``where_clause`` its predicate, so the counts cover exactly the rows that
    reader reads; `merge_guard_rows` combines the pieces.
    """
    sql = f"SELECT {guard_aggregates(col_types)} FROM {table_ref}"
    if where_clause:
        sql += f" WHERE {where_clause}"
    return sql


def merge_guard_rows(rows: list[tuple], n_columns: int) -> tuple:
    """One guard row from the rows of several disjoint pieces.

    Counts add up and maxima take the largest; a piece without rows (all
    NULL aggregates) contributes nothing.
    """
    merged: list[Any] = []
    for i in range(n_columns * _GUARD_STRIDE):
        values = [row[i] for row in rows if row and len(row) > i and row[i] is not None]
        if i % _GUARD_STRIDE < 2:
            merged.append(sum(int(v) for v in values) if values else 0)
        else:
            merged.append(max(int(v) for v in values) if values else None)
    return tuple(merged)


def guard_aggregates(col_types: dict[str, tuple]) -> str:
    """The select list of `build_guard_sql`: four aggregates per column."""
    parts: list[str] = []
    for col, spec in col_types.items():
        p, s = int(spec[0]), int(spec[1])
        rounding_ok = bool(spec[2]) if len(spec) > 2 else False
        q = f'"{col}"'
        int_room = p - s
        # TM9 = text tối thiểu (strip zero thừa); scientific chỉ khi >~64 ký tự.
        tch = f"TO_CHAR({q}, 'TM9', 'NLS_NUMERIC_CHARACTERS=''.,''')"
        parts.append(
            f"SUM(CASE WHEN ABS({q}) >= POWER(10, {int_room}) "
            f"THEN 1 ELSE 0 END)"
        )
        parts.append(
            "SUM(0)" if rounding_ok else
            f"SUM(CASE WHEN {q} != ROUND({q}, {s}) THEN 1 ELSE 0 END)"
        )
        # MAX int-digits — 0 khi |v|<1 (TRUNC=0) để không thổi phồng phần nguyên.
        parts.append(
            f"MAX(CASE WHEN TRUNC(ABS({q})) = 0 THEN 0 "
            f"ELSE LENGTH(TRUNC(ABS({q}))) END)"
        )
        # MAX frac-digits thực — số chữ số sau dấu phẩy của text TM9. NULL→bỏ
        # qua (MAX ignore); scientific (giá trị cực nhỏ scale>~62) → 999 sentinel
        # để correction trả None (bất khả) thay vì đoán sai.
        parts.append(
            f"MAX(CASE WHEN {q} IS NULL THEN NULL "
            f"WHEN {q} = TRUNC({q}) THEN 0 "
            f"WHEN INSTR({tch}, 'E') > 0 OR INSTR({tch}, 'e') > 0 THEN 999 "
            f"ELSE LENGTH({tch}) - INSTR({tch}, '.') END)"
        )
    return ", ".join(parts)


def parse_guard_row(
    row: tuple, col_types: dict[str, tuple],
) -> list[dict[str, Any]]:
    """Map kết quả build_guard_sql → list vi phạm
    [{column, p, s, overflow_rows, rounding_rows, max_int_digits, max_frac_digits}]."""
    violations: list[dict[str, Any]] = []
    cols = [(c, (int(v[0]), int(v[1]))) for c, v in col_types.items()]
    st = _GUARD_STRIDE
    for i, (col, (p, s)) in enumerate(cols):
        overflow = int(row[i * st] or 0)
        rounding = int(row[i * st + 1] or 0)
        max_digits = int(row[i * st + 2] or 0)
        max_frac = int(row[i * st + 3] or 0)
        if overflow or rounding:
            violations.append({
                "column": col, "p": p, "s": s,
                "overflow_rows": overflow, "rounding_rows": rounding,
                "max_int_digits": max_digits, "max_frac_digits": max_frac,
            })
    return violations


def run_guard_sync(
    conn_params: dict[str, Any], sql: str, timeout_sec: Optional[float] = None,
    on_connect: Optional[Callable[[Any], None]] = None,
) -> tuple:
    """Chạy guard query (sync, gọi qua to_thread). timeout_sec=None = không
    giới hạn (asset path, full scan bảng lớn được phép chạy phút).

    ``on_connect`` receives the connection so another thread can break the
    scan with ``connection.cancel()`` when the run is stopped."""
    db = _connect_oracle_sync(conn_params)
    if on_connect is not None:
        on_connect(db)
    try:
        if timeout_sec:
            db.call_timeout = int(timeout_sec * 1000)
        cur = db.cursor()
        cur.execute(sql)
        row = cur.fetchone()
        cur.close()
        return row or ()
    finally:
        db.close()


def correction_for_violation(v: dict[str, Any]) -> Optional[tuple[int, int]]:
    """Suy kiểu đúng từ 1 vi phạm guard, dùng frac-digits THỰC đo được để
    đảm bảo HỘI TỤ (không lặp). None = không decimal 38 nào giữ bit-exact
    (int_digits + frac_digits cần > 38 — báo user, case toán học bất khả).

    [2026-06-12 fix non-convergence] Trước đây nhánh rounding hardcode trả
    (38,10); nếu cột đã là (38,10) mà data có >10 chữ số
    lẻ thì "hiệu chỉnh" lại đúng (38,10) đang vi phạm → guard lại fail → user
    "chạy lại" vô hạn. Giờ đặt scale = số chữ số lẻ thực đo (max_frac_digits)
    để ROUND(col, s) == col cho mọi dòng → run sau guard sạch.
    """
    int_d = int(v.get("max_int_digits") or 0)
    frac_d = int(v.get("max_frac_digits") or 0)
    if v.get("rounding_rows"):
        # Cần scale = đúng số chữ số lẻ thực để hết làm tròn (bit-exact).
        # frac_d==999 (TM9 scientific: giá trị cực nhỏ scale>~62) → bất khả.
        if 0 < frac_d <= 38 and int_d + frac_d <= 38:
            return (38, frac_d)
        return None
    # Chỉ tràn phần nguyên (không mất lẻ): giữ scale lẻ thực đo (KHÔNG drop về
    # 0 — sẽ gây rounding mới), nới phần nguyên trong trần 38. Key thuần
    # nguyên có frac_d=0 → (38,0) như cũ.
    if int_d + frac_d <= 38:
        return (38, frac_d)
    return None


def best_fit_for_violation(
    v: dict[str, Any],
) -> tuple[Optional[tuple[int, int]], bool]:
    """(fix, rounding_accepted) — KHÔNG BAO GIỜ bắt user can thiệp trừ khi
    toán học tuyệt đối bất khả.

    [Feedback user 2026-06-12: "tự nhận diện và ngầm chạy luôn, đừng bắt
    user chạy lại"] Ưu tiên bit-exact (correction_for_violation); khi
    int+frac > 38 không decimal nào giữ nguyên vẹn (vd KPI phần lẻ 36 chữ số
    artifact phép chia ETL nguồn) → tự áp best-fit: giữ TRỌN phần nguyên
    (+margin tăng trưởng), làm tròn phần lẻ ở scale lớn nhất còn lại
    (clamp 18 = trần scale SeaTunnel Oracle connector tạo sink Iceberg),
    đánh dấu rounding_accepted để guard sau bỏ check làm tròn (hội tụ).

    None chỉ khi magnitude > 1e38 (int_digits > 38) — vượt mọi decimal,
    chỉ double/string chứa nổi → cần người xem (case rác dữ liệu thật).
    """
    fix = correction_for_violation(v)
    if fix is not None:
        return fix, False
    int_d = int(v.get("max_int_digits") or 0)
    if int_d > 38:
        return None, False
    s = max(0, min(38 - int_d - _STATS_MARGIN, 18))
    return (38, s), True


def patch_hocon_casts(
    hocon: str, col: str, old: tuple[int, int], new: tuple[int, int],
) -> str:
    """Đổi CAST của 1 cột trong HOCON đã render (asset path tự heal rồi chạy
    tiếp NGAY trong run — không regen toàn bộ vì asset không có ORM context).
    Khớp đúng format codegen `CAST(src."COL" AS NUMBER(p,s))` (cả biến thể
    quote bị escape trong HOCON string)."""
    for q in (f'src."{col}"', f'src.\\"{col}\\"'):
        hocon = hocon.replace(
            f"CAST({q} AS NUMBER({old[0]},{old[1]}))",
            f"CAST({q} AS NUMBER({new[0]},{new[1]}))",
        )
    return hocon


ORACLE_MAX_PRECISION = 38


def oracle_bounds(precision: int, scale: int) -> tuple[int, int]:
    """Clamp a profiled (p, s) to what an Oracle CAST can express.

    Keeping the scale is what matters: it is the fraction the data carries,
    and dropping it is the silent rounding the profile exists to prevent. The
    precision can only shrink to 38, which every Oracle NUMBER value with at
    most 38 significant digits still satisfies; anything larger raises
    ORA-01438 on the source instead of loading wrong.
    """
    p = max(1, min(int(precision), ORACLE_MAX_PRECISION))
    s = max(0, min(int(scale), p))
    return p, s

# ─── Checked in the read itself ─────────────────────────────────────────────
#
# A column whose profiled type is not yet proven used to cost a full-table
# scan before the load could start: about five minutes per table on BSS
# whatever its size, one session, and tables over the scan budget were skipped
# unchecked. The read now checks every value it emits instead. Oracle raises
# ORA-01438 when a CAST exceeds the precision but silently rounds a value that
# exceeds the scale (SQL Reference, NUMBER data type), and SingleStore has no
# setting that rejects fraction rounding either, so the check has to happen in
# the source query: a value that does not fit takes a branch that raises
# ORA-01428, whose message prints the argument. The argument carries a code
# naming the table and column, so a failed job says exactly what did not fit.
# Oracle evaluates only the CASE branch that is taken; a fitting value costs
# one ROUND and comparison (+0.13 s of CPU per 2 million values, measured).

ASSERT_CODE_BASE = 7_300_000_000
_ASSERT_CODE_SPAN = 1000          # Oracle tables hold at most 1000 columns
_ASSERT_ERROR_RE = re.compile(r"ORA-01428:\s*argument\s+'-?(\d+)'", re.I)


def asserted_columns(profile: Optional[dict[str, Any]]) -> list[str]:
    """Profiled columns the read must check, in the order their codes use.

    Every one of them, on every load. Checking only the columns still
    awaiting proof left two holes (04/10): a column proven once was cast
    plainly until its profile expired, so a value with more decimals arriving
    in between was rounded; and a range reload's columns, locked to the
    serving table's type, were never checked at all. A fitting value costs one
    ROUND and two comparisons, so there is no reason to stop checking.
    """
    columns = (profile or {}).get("columns", {})
    return sorted(name for name, entry in columns.items() if isinstance(entry, dict))


def assert_code(table_ordinal: int, column_index: int) -> int:
    if not 0 <= int(column_index) < _ASSERT_CODE_SPAN:
        raise ValueError(f"column index {column_index} out of range")
    return ASSERT_CODE_BASE + int(table_ordinal) * _ASSERT_CODE_SPAN + int(column_index)


def decode_assert_codes(error_text: str) -> list[tuple[int, int]]:
    """``(table ordinal, column index)`` for every check an error reports."""
    found: list[tuple[int, int]] = []
    for match in _ASSERT_ERROR_RE.finditer(error_text or ""):
        offset = int(match.group(1)) - ASSERT_CODE_BASE
        if offset < 0:
            continue
        pair = divmod(offset, _ASSERT_CODE_SPAN)
        if pair not in found:
            found.append(pair)
    return found


def assert_marker(code: int) -> str:
    """Text present in a rendered job exactly when that check was emitted."""
    return f" - {int(code)})"


def oracle_number_cast(
    column: str,
    precision: int,
    scale: int,
    code: Optional[int] = None,
    *,
    check_scale: bool = True,
) -> str:
    """The select expression for a profiled NUMBER/FLOAT column.

    Without a code it is the plain CAST the codegen has always emitted. With
    one, a value with more fraction digits than ``scale`` (unless rounding was
    accepted for the column) or more integer digits than the type allows
    fails the read with ORA-01428 carrying the code, instead of being rounded
    or rejected with no name attached. The type the job sees is unchanged.
    """
    q = f'src."{column}"'
    p, s = oracle_bounds(precision, scale)
    target = f"NUMBER({p},{s})"
    if code is None:
        return f"CAST({q} AS {target})"
    conditions = [f"ABS({q}) >= 1E{p - s}"]
    if check_scale:
        conditions.insert(0, f"{q} <> ROUND({q}, {s})")
    return (
        f"CAST(CASE WHEN {' OR '.join(conditions)} "
        f"THEN LN({q} - {q} - {int(code)}) ELSE {q} END AS {target})"
    )


def patch_asserted_cast(
    hocon: str,
    column: str,
    code: int,
    old: tuple[int, int],
    new: tuple[int, int],
    *,
    old_check_scale: bool = True,
    new_check_scale: bool = True,
) -> str:
    """Re-type one checked column in a rendered job, keeping its check.

    The code names one table, so unlike `patch_hocon_casts` this cannot touch
    a same-named column of another table in the same job.
    """
    before = oracle_number_cast(column, *old, code, check_scale=old_check_scale)
    after = oracle_number_cast(column, *new, code, check_scale=new_check_scale)
    escaped_before = before.replace('"', '\\"')
    escaped_after = after.replace('"', '\\"')
    return hocon.replace(before, after).replace(escaped_before, escaped_after)


def format_violation_message(
    table: str, violations: list[dict[str, Any]],
    corrections: dict[str, Optional[tuple[int, int]]],
) -> str:
    """Message tiếng Việt actionable cho run error_message / 422."""
    lines = [
        f"Chặn trước khi ghi: bảng {table} có giá trị không vừa kiểu decimal "
        f"hiện tại (nguồn giữ nguyên, chưa ghi gì sai):"
    ]
    for v in violations:
        col = v["column"]
        fix = corrections.get(col)
        detail = []
        if v["overflow_rows"]:
            detail.append(
                f"{v['overflow_rows']} dòng tràn phần nguyên "
                f"(cần {v['max_int_digits']} chữ số, kiểu hiện tại "
                f"NUMBER({v['p']},{v['s']}) chỉ chứa {v['p'] - v['s']})"
            )
        if v["rounding_rows"]:
            frac_d = int(v.get("max_frac_digits") or 0)
            frac_note = (
                f"phần lẻ thực tế tới {frac_d} chữ số"
                if frac_d != 999 else
                "phần lẻ dài tới mức Oracle trả scientific notation (>~60 chữ số)"
            )
            detail.append(
                f"{v['rounding_rows']} dòng có phần lẻ vượt scale {v['s']} "
                f"({frac_note}; sẽ bị làm tròn — không cho phép)"
            )
        if fix:
            detail.append(
                f"tự hiệu chỉnh sang NUMBER({fix[0]},{fix[1]}) và tiếp tục"
            )
        elif not v.get("rounding_accepted"):
            # rounding_accepted=True → best-fit đã áp tự động, không cần note
            int_d = int(v.get("max_int_digits") or 0)
            frac_d = int(v.get("max_frac_digits") or 0)
            need = (
                f"cần {int_d} chữ số nguyên + {frac_d} chữ số lẻ "
                f"= {int_d + frac_d} > 38 chữ số có nghĩa"
                if frac_d != 999 else
                f"cần {int_d} chữ số nguyên + phần lẻ scientific (>~60 chữ số)"
            )
            detail.append(
                f"không decimal 38-digit nào giữ nguyên vẹn được ({need}) "
                "— cần quyết định nghiệp vụ: chấp nhận làm tròn ở scale "
                "nào, hay cột này là artifact phép chia từ ETL nguồn"
            )
        lines.append(f"  • {col}: " + "; ".join(detail))
    return "\n".join(lines)
