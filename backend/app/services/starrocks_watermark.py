"""Query MAX(watermark_column) hiện tại ở bảng đích trên SingleStore.

[2026-06-11] Dùng cho nút "Lấy MAX hiện tại" khi chuyển full_load→incremental:
FE auto-điền `watermark_initial` = MAX hiện có ở đích → lần incremental đầu chỉ
nạp ngày MỚI HƠN, không nhân đôi data cũ. Read-only, best-effort (lỗi → None).

[2026-06-23, adapted SingleStore POC 2026-07] Bổ sung phân biệt "sink chưa
tồn tại" vs "sink rỗng" — trước NULL cho cả 2 trường hợp → FE chỉ biết
"không có MAX" không biết tại sao. Giờ FE có thể show context-specific
guidance ("Bảng đích chưa được tạo — dùng biểu thức động
{{ run_date_offset(days=-1) }}").

Tách khỏi orchestration/_pipeline_run_db.py (chạy trong Dagster) vì endpoint
sống ở API container — cùng pattern aiomysql như lineage_schema.py.
"""
from __future__ import annotations

import asyncio
import re

import aiomysql
import structlog

from app.core.config import settings
from app.core.starrocks_dsn import InvalidStarRocksDSN, parse_starrocks_dsn

logger = structlog.get_logger(__name__)

_IDENT_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,63}")


def _safe_ident(name: str) -> bool:
    return bool(name and _IDENT_RE.fullmatch(name))


def _stringify(v: object) -> str:
    if hasattr(v, "isoformat"):
        return v.isoformat()  # type: ignore[attr-defined]
    # DAY_KEY là DECIMAL(38,6) → MAX trả Decimal('20260610.000000'); chuẩn hoá
    # về dạng người dùng nhập (số nguyên không phần lẻ thừa) khi là số nguyên.
    s = str(v)
    if re.fullmatch(r"-?\d+\.0+", s):
        return s.split(".")[0]
    return s


def _table_ref(sink_schema: str, sink_table: str) -> str | None:
    """Physical reference of a sink table for this deployment.

    [2026-09-27] The Lake keeps targets in the Iceberg catalog
    (`iceberg_catalog.<namespace>.<table>`); the bare name, which is right on
    the SingleStore fork, resolves to nothing there, so every Lake target used
    to be reported "missing" and the pipeline page asked for a recovery
    backfill of tables that were intact.
    """
    if settings.USE_ICEBERG_SINK:
        if not _safe_ident(sink_schema):
            return None
        return f"`{settings.STARROCKS_ICEBERG_CATALOG}`.`{sink_schema}`.`{sink_table}`"
    return f"`{sink_table}`"


async def _probe_iceberg_table_status(ref: str) -> str:
    try:
        cfg = parse_starrocks_dsn(settings.STARROCKS_URL)
        conn = await aiomysql.connect(
            **cfg.aiomysql_kwargs(connect_timeout=10), autocommit=True,
        )
    except Exception as exc:  # noqa: BLE001
        logger.debug("watermark_probe_connect_failed", error=str(exc)[:200])
        return "unknown"
    try:
        async with conn.cursor() as cur:
            await cur.execute(f"SELECT 1 FROM {ref} LIMIT 1")
            return "present" if await cur.fetchone() is not None else "empty"
    except Exception as exc:  # noqa: BLE001
        message = str(exc).casefold()
        if "unknown table" in message or "not exist" in message:
            return "missing"
        logger.debug("watermark_probe_failed", table=ref, error=str(exc)[:200])
        return "unknown"
    finally:
        conn.close()


async def _probe_table_status(table_name: str, sink_schema: str = "") -> str:
    """[SingleStore POC 2026-07] Phân biệt sink chưa tồn tại vs sink rỗng —
    trước đây qua PyIceberg snapshot (`app.integrations.iceberg_client`, đã
    xoá Bước 3), giờ query trực tiếp information_schema + LIMIT 1 trên
    SingleStore.

    Trả: "missing" (bảng chưa tồn tại) | "empty" (có bảng, 0 dòng) |
    "present" (có data) | "unknown" (lỗi connect/query).

    FE dùng cho context-specific guidance: missing → "Bảng đích chưa tạo,
    dùng biểu thức động"; empty → "Bảng đích rỗng, dùng biểu thức động hoặc
    nhập tay"; present → "MAX = X".
    """
    if not _safe_ident(table_name) or not settings.STARROCKS_URL:
        return "unknown"
    if settings.USE_ICEBERG_SINK:
        ref = _table_ref(sink_schema, table_name)
        return await _probe_iceberg_table_status(ref) if ref else "unknown"
    try:
        cfg = parse_starrocks_dsn(settings.STARROCKS_URL)
        conn = await aiomysql.connect(
            **cfg.aiomysql_kwargs(connect_timeout=10, include_db=True),
            autocommit=True,
        )
    except Exception as exc:  # noqa: BLE001
        logger.debug("watermark_probe_connect_failed", error=str(exc)[:200])
        return "unknown"
    try:
        async with conn.cursor() as cur:
            await cur.execute(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = %s AND table_name = %s LIMIT 1",
                (cfg.database, table_name),
            )
            if await cur.fetchone() is None:
                return "missing"
            await cur.execute(f"SELECT 1 FROM `{table_name}` LIMIT 1")
            return "present" if await cur.fetchone() is not None else "empty"
    except Exception as exc:  # noqa: BLE001
        logger.debug(
            "watermark_probe_failed", table=table_name, error=str(exc)[:200],
        )
        return "unknown"
    finally:
        conn.close()


async def query_watermark_max(
    requests: list[tuple[str, str, str]],
) -> dict[str, str | None]:
    """requests = [(sink_schema, sink_table, watermark_column)].

    [SingleStore POC 2026-07] Namespace flat — `sink_schema` KHÔNG còn dùng
    để qualify (giữ trong chữ ký cho caller không phải sửa), bảng vật lý là
    bare `sink_table` trong 1 database (đã pin qua include_db=True).

    Trả {sink_table: max_str | None}. Bảng rỗng/chưa tồn tại/lỗi → None.
    """
    out: dict[str, str | None] = {}
    if not requests or not settings.STARROCKS_URL:
        return {st: None for _, st, _ in requests}
    try:
        cfg = parse_starrocks_dsn(settings.STARROCKS_URL)
    except InvalidStarRocksDSN:
        return {st: None for _, st, _ in requests}

    try:
        conn = await aiomysql.connect(
            **cfg.aiomysql_kwargs(connect_timeout=10, include_db=True),
            autocommit=True,
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning("watermark_max_connect_failed", error=str(exc))
        return {st: None for _, st, _ in requests}

    try:
        async with conn.cursor() as cur:
            for sink_schema, sink_table, wm_col in requests:
                ref = _table_ref(sink_schema, sink_table)
                if not (ref and _safe_ident(sink_table) and _safe_ident(wm_col)):
                    out[sink_table] = None
                    continue
                try:
                    await cur.execute(f"SELECT MAX(`{wm_col}`) FROM {ref}")
                    row = await cur.fetchone()
                    val = row[0] if row else None
                    out[sink_table] = _stringify(val) if val is not None else None
                except Exception as exc:  # noqa: BLE001
                    logger.debug(
                        "watermark_max_query_failed",
                        table=sink_table,
                        error=str(exc)[:200],
                    )
                    out[sink_table] = None
    finally:
        conn.close()
    return out


# ─── [2026-06-24] Value-kind detection ─────────────────────────────────────
# FE backfill dialog cần biết format watermark để default ô "Từ" ĐÚNG (ngày /
# tháng / ISO datetime…) — không hardcode YYYYMMDD như cũ (sai bét cho MO_KEY).

_YYYYMMDD_RE = re.compile(r"^\d{8}$")
_YYYYMM_RE = re.compile(r"^\d{6}$")
_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_ISO_DATETIME_RE = re.compile(r"^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}(:\d{2})?")
_PURE_INT_RE = re.compile(r"^\d+$")


def detect_value_kind(value: str | None, column_name: str | None) -> str:
    """Return one of: 'yyyymmdd' | 'yyyymm' | 'iso_date' | 'iso_datetime' |
    'integer' | 'unknown'.

    Ưu tiên data thật (value hiện tại) — chính xác hơn tên cột. Fallback theo
    pattern tên cột phổ biến của DWH/BI:
      - DAY_KEY / DATE_KEY / *_DATE_ID → yyyymmdd
      - MO_KEY / MONTH_KEY / *_MONTH_ID → yyyymm
      - updated_at / created_at / *_at / *_time → iso_datetime
      - business_date / event_date / *_date → iso_date
    """
    if value:
        if _YYYYMMDD_RE.match(value):
            return "yyyymmdd"
        if _YYYYMM_RE.match(value):
            return "yyyymm"
        if _ISO_DATETIME_RE.match(value):
            return "iso_datetime"
        if _ISO_DATE_RE.match(value):
            return "iso_date"
        if _PURE_INT_RE.match(value):
            return "integer"
    name = (column_name or "").lower()
    if any(k in name for k in ("day_key", "date_key", "date_id")):
        return "yyyymmdd"
    if any(k in name for k in ("mo_key", "month_key", "month_id")):
        return "yyyymm"
    if name.endswith("_at") or "timestamp" in name or "_time" in name:
        return "iso_datetime"
    if name.endswith("_date") or "business_date" in name or "event_date" in name:
        return "iso_date"
    return "unknown"


def default_value_for_kind(kind: str, *, today=None) -> str:
    """Suggested DEFAULT khi sink rỗng / chưa có history. Per kind:
      - yyyymmdd  → (today - 1) yyyymmdd
      - yyyymm    → today yyyymm
      - iso_date  → (today - 1) iso
      - iso_datetime → (today - 1) iso T00:00:00
      - integer / unknown → '' (user phải tự nhập)
    """
    from datetime import date, datetime, timedelta, timezone
    d = today or datetime.now(timezone.utc).date()
    if kind == "yyyymmdd":
        return (d - timedelta(days=1)).strftime("%Y%m%d")
    if kind == "yyyymm":
        return d.strftime("%Y%m")
    if kind == "iso_date":
        return (d - timedelta(days=1)).isoformat()
    if kind == "iso_datetime":
        y = d - timedelta(days=1)
        return f"{y.isoformat()}T00:00:00"
    return ""


def ceiling_value_for_kind(kind: str, *, now=None) -> str:
    """Upper bound for one run's read window, or '' when the kind has none.

    A cursor query bounded only from below reads whatever has landed by the
    time the scan reaches it, so the committed watermark can advance into a
    stretch the scan only partly covered: rows written during the read, above
    the last value actually read, are then excluded forever by the next run's
    `> watermark`. Refusing to read that in-flight tail is the fix — Azure Data
    Factory's incremental-copy tutorial makes it step two (look up the new
    watermark, then copy *between* the two), and the Meltano Singer SDK calls
    the same device a signpost and enables it by default for datetime keys.

    ADF measures the ceiling with `MAX(cursor)` at the source. We derive it
    from the clock instead: a `MAX` on an unindexed column is a full scan on
    every run, and a clock-derived bound is strictly more conservative — it can
    only defer rows to the next run, never skip them. That also keeps the
    promise that preparing a run issues no query against the source.

    Sequence-like cursors (integer, unknown) get no ceiling: a time has no
    meaning against them, and inventing one would exclude real rows.
    """
    from datetime import datetime, timezone as _tz

    from app.core.config import settings as _s

    if kind not in ("yyyymmdd", "yyyymm", "iso_date", "iso_datetime"):
        return ""
    if now is None:
        try:
            from zoneinfo import ZoneInfo

            now = datetime.now(ZoneInfo(_s.APP_TIMEZONE))
        except Exception:  # noqa: BLE001 - bad/absent tz config must not block a run
            now = datetime.now(_tz.utc)
    if kind == "yyyymmdd":
        return now.strftime("%Y%m%d")
    if kind == "yyyymm":
        return now.strftime("%Y%m")
    if kind == "iso_date":
        return now.date().isoformat()
    return now.strftime("%Y-%m-%dT%H:%M:%S")


async def query_watermark_with_status(
    requests: list[tuple[str, str, str]],
) -> dict[str, dict]:
    """[2026-06-23, adapted SingleStore POC 2026-07] Mở rộng
    `query_watermark_max` trả thêm status sink:

    Returns:
        {sink_table: {"current_max": str | None, "status": str}}
        status ∈ {"missing", "empty", "present", "unknown"}

    Khi MAX là None: probe SingleStore để phân biệt missing/empty/present
    (data có nhưng cột watermark NULL). FE hiển thị guidance phù hợp thay
    vì chỉ "không đọc được MAX". Probe chạy đồng thời cho mọi sink rỗng.
    """
    max_values = await query_watermark_max(requests)
    needs_probe = [
        (sink_schema, sink_table)
        for sink_schema, sink_table, _ in requests
        if max_values.get(sink_table) is None
    ]
    status_by_sink: dict[str, str] = {}
    if needs_probe:
        results = await asyncio.gather(
            *(_probe_table_status(table, schema) for schema, table in needs_probe)
        )
        for (_schema, sink_table), status in zip(needs_probe, results):
            status_by_sink[sink_table] = status

    out: dict[str, dict] = {}
    for sink_schema, sink_table, _ in requests:
        max_v = max_values.get(sink_table)
        if max_v is not None:
            out[sink_table] = {"current_max": max_v, "status": "present"}
        else:
            out[sink_table] = {
                "current_max": None,
                "status": status_by_sink.get(sink_table, "unknown"),
            }
    return out


async def query_watermark_values(
    sink_schema: str, sink_table: str, wm_col: str, kind: str, lo: str, hi: str,
) -> tuple[set[str] | None, str]:
    """Distinct watermark values the target holds in [lo, hi], in `kind`'s form.

    Returns ``(values, status)``, status "read" / "missing" (no such table) /
    "unknown" (could not read; ``values`` is None). Measured on the Lake (01/10/2026): two months of DAY_KEY across
    all 34 sliced tables in 10 s, 0.8 s on the 10-billion-row GEO table —
    the reader prunes on file statistics, so this is not a scan.
    """
    ref = _table_ref(sink_schema, sink_table)
    if not (ref and _safe_ident(sink_table) and _safe_ident(wm_col)) or not settings.STARROCKS_URL:
        return None, "unknown"
    if kind in ("iso_date", "iso_datetime"):
        # DATE, DATETIME or text: compare on the day, end bound exclusive.
        from datetime import date, timedelta

        upper = (date.fromisoformat(hi[:10]) + timedelta(days=1)).isoformat()
        sql = (
            f"SELECT DISTINCT CAST(`{wm_col}` AS DATE) FROM {ref} "
            f"WHERE `{wm_col}` >= %s AND `{wm_col}` < %s"
        )
        params: tuple[str, str] = (lo[:10], upper)
    else:
        sql = f"SELECT DISTINCT `{wm_col}` FROM {ref} WHERE `{wm_col}` >= %s AND `{wm_col}` <= %s"
        params = (lo, hi)
    try:
        cfg = parse_starrocks_dsn(settings.STARROCKS_URL)
        conn = await aiomysql.connect(
            **cfg.aiomysql_kwargs(connect_timeout=10, include_db=True), autocommit=True,
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning("watermark_values_connect_failed", error=str(exc)[:200])
        return None, "unknown"
    try:
        async with conn.cursor() as cur:
            await cur.execute(sql, params)
            rows = await cur.fetchall()
    except Exception as exc:  # noqa: BLE001
        message = str(exc).casefold()
        if "unknown table" in message or "not exist" in message:
            return set(), "missing"
        logger.warning("watermark_values_query_failed", table=sink_table, error=str(exc)[:200])
        return None, "unknown"
    finally:
        conn.close()
    values = {
        text[:10] if kind in ("iso_date", "iso_datetime") else text
        for text in (_stringify(row[0]) for row in rows if row[0] is not None)
    }
    return values, "read"
