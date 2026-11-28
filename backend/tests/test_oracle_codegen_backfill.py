"""Tests cho 3 thay đổi 2026-06-11 (pipeline OCDM Oracle):

1. Oracle bare-NUMBER CAST trong select-list tường minh (decimal overflow fix
   — "Cannot write value as decimal(38,18), too large").
2. Watermark date-key NUMBER (DAY_KEY/MO_KEY) được detector nhận diện.
3. Backfill substitution: thay clause watermark bằng range [from, to].
"""
import re
from types import SimpleNamespace

from app.services.codegen.seatunnel_generator import (
    _build_table_source_query,
    _oracle_explicit_select,
)
from app.services.incremental_detector import _classify_column, _is_integer
from app.services.pipeline_run_service import _substitute_placeholders


def _tbl(**kw):
    base = dict(
        source_schema="OCDM_STAGE",
        source_table="SUMMARY_IOC_DATA_BH",
        sink_table="bi_summary",
        field_mappings=[],
        where_filter=None,
        sync_mode=None,
        watermark_column=None,
        sink_version=1,
    )
    base.update(kw)
    return SimpleNamespace(**base)


# ─── 1. Oracle bare NUMBER → CAST(38,18) ──────────────────────────────────
def test_oracle_bare_number_cast_in_select():
    cols = [
        {"name": "DAY_KEY", "data_type": "NUMBER"},
        {"name": "AGENT_CODE", "data_type": "VARCHAR2(50)"},
        {"name": "AMT", "data_type": "NUMBER(18,2)"},
    ]
    sel = _oracle_explicit_select(cols)
    assert 'CAST(src."DAY_KEY" AS NUMBER(38,18)) AS "DAY_KEY"' in sel
    assert 'src."AGENT_CODE"' in sel
    # NUMBER(18,2) khai báo precision → KHÔNG cast.
    assert 'CAST(src."AMT"' not in sel
    assert 'src."AMT"' in sel


def test_table_query_uses_explicit_select_for_oracle():
    q = _build_table_source_query(
        _tbl(),
        "full_load",
        source_slug="bi",
        db_type="oracle",
        cached_columns=[{"name": "DAY_KEY", "data_type": "NUMBER"}],
    )
    assert 'CAST(src."DAY_KEY" AS NUMBER(38,18))' in q
    assert "src.*" not in q
    # [2026-06-23] Bỏ provenance cols — không còn _source_connection.
    assert '"_source_connection"' not in q


def test_table_query_serializes_oracle_spatial_columns():
    q = _build_table_source_query(
        _tbl(source_table="DWR_GEO_STATE"),
        "full_load",
        source_slug="bi",
        db_type="oracle",
        cached_columns=[
            {"name": "GEO_STATE_KEY", "data_type": "NUMBER(10,0)"},
            {"name": "GEOM", "data_type": "SDO_GEOMETRY"},
        ],
    )
    assert (
        'SDO_GEOM.VALIDATE_GEOMETRY_WITH_CONTEXT(src."GEOM", 0.005) = '
        "'TRUE'"
    ) in q
    assert 'THEN SDO_UTIL.TO_WKTGEOMETRY(src."GEOM")' in q
    assert 'SDO_UTIL.TO_WKTGEOMETRY(src."GEOM") AS "GEOM"' not in q


def test_table_query_fallback_star_without_cache():
    q = _build_table_source_query(
        _tbl(), "full_load", source_slug="bi", db_type="oracle",
        cached_columns=None,
    )
    assert "src.*" in q


def test_table_query_star_for_non_oracle():
    q = _build_table_source_query(
        _tbl(), "full_load", source_slug="pg", db_type="postgresql",
        cached_columns=[{"name": "id", "data_type": "integer"}],
    )
    assert "src.*" in q


# ─── 2. Detector nhận date-key NUMBER ────────────────────────────────────
def test_detector_day_key_number():
    assert _is_integer("number")
    assert _is_integer("number(8)")
    assert _is_integer("number(10,0)")
    assert not _is_integer("number(10,2)")
    rank_day = _classify_column({"name": "DAY_KEY", "data_type": "NUMBER"})
    rank_mo = _classify_column({"name": "MO_KEY", "data_type": "NUMBER"})
    assert rank_day is not None and rank_mo is not None
    # Cột key thường KHÔNG được nhận nhầm.
    assert _classify_column({"name": "PROD_OFR_KEY", "data_type": "NUMBER"}) is None


# ─── 3. Backfill substitution ────────────────────────────────────────────
_HOCON = (
    '{"query": "SELECT src.* FROM T src WHERE '
    "DAY_KEY > '${LAST_WATERMARK__bi_summary}'\"}"
)


def test_backfill_replaces_watermark_clause_with_range():
    out = _substitute_placeholders(
        _HOCON,
        source_password="p",
        sink_password="s",
        last_watermark="",
        per_table_watermarks={},
        backfill_from="20260610",
        backfill_to=None,
    )
    assert "DAY_KEY >= '20260610' AND DAY_KEY <= '20260610'" in out
    assert "LAST_WATERMARK" not in out
    assert "1=1" not in out


def test_backfill_range_from_to():
    out = _substitute_placeholders(
        _HOCON,
        source_password="p",
        sink_password="s",
        last_watermark="",
        per_table_watermarks={},
        backfill_from="20260601",
        backfill_to="20260610",
    )
    assert "DAY_KEY >= '20260601' AND DAY_KEY <= '20260610'" in out


def test_no_backfill_keeps_existing_behavior():
    # Không backfill + chưa có watermark state → strip về 1=1 (first run).
    out = _substitute_placeholders(
        _HOCON,
        source_password="p",
        sink_password="s",
        last_watermark="",
        per_table_watermarks={},
    )
    assert "1=1" in out
    # Có state → substitute giá trị như cũ.
    out2 = _substitute_placeholders(
        _HOCON,
        source_password="p",
        sink_password="s",
        last_watermark="",
        per_table_watermarks={"bi_summary": "20260609"},
    )
    assert re.search(r"DAY_KEY > '20260609'", out2)


# ─── Mốc bắt đầu (watermark_initial) — 2026-06-11 ─────────────────────────
def test_initial_floor_first_run_inclusive():
    """Lần đầu (chưa có run watermark) + có mốc → `wm_col >= initial`,
    KHÔNG phải 1=1 (chặn kéo full bảng khổng lồ)."""
    out = _substitute_placeholders(
        _HOCON,
        source_password="p",
        sink_password="s",
        last_watermark="",
        per_table_watermarks={},
        per_table_initial={"bi_summary": "20240101"},
    )
    assert "DAY_KEY >= '20240101'" in out
    assert "1=1" not in out
    assert "LAST_WATERMARK" not in out


def test_initial_floor_ignored_when_run_watermark_exists():
    """Đã chạy (có run watermark) → steady-state `> run_wm`, mốc bị bỏ qua."""
    out = _substitute_placeholders(
        _HOCON,
        source_password="p",
        sink_password="s",
        last_watermark="",
        per_table_watermarks={"bi_summary": "20260609"},
        per_table_initial={"bi_summary": "20240101"},
    )
    assert "DAY_KEY > '20260609'" in out
    assert "20240101" not in out


def test_initial_floor_no_value_falls_back_to_full():
    """Không mốc + lần đầu → 1=1 (full, hành vi cũ cho bảng nhỏ)."""
    out = _substitute_placeholders(
        _HOCON,
        source_password="p",
        sink_password="s",
        last_watermark="",
        per_table_watermarks={},
        per_table_initial={},
    )
    assert "1=1" in out


def test_backfill_precedence_over_initial():
    """Backfill ưu tiên: clause bị thay bằng range, mốc không can thiệp."""
    out = _substitute_placeholders(
        _HOCON,
        source_password="p",
        sink_password="s",
        last_watermark="",
        per_table_watermarks={},
        per_table_initial={"bi_summary": "20240101"},
        backfill_from="20260601",
        backfill_to="20260610",
    )
    assert "DAY_KEY >= '20260601' AND DAY_KEY <= '20260610'" in out
    assert "20240101" not in out
