"""Tests cho numeric fidelity 2026-06-11 (sau sự cố ORA-01438 run b4c38dcd).

Phủ 4 lớp:
1. derive/parse thuần (digits, derive_type, bare-number detect, scale âm).
2. Guard SQL builder + parse + correction (self-heal).
3. Codegen `_oracle_explicit_select` đọc numeric_profile per-column +
   SYS_EXTRACT_UTC cho TIMESTAMP WITH TIME ZONE + CAST scale âm.
4. ensure_numeric_profiles orchestration (mock stats/probe/sink REST).
"""
import asyncio
from types import SimpleNamespace

import pytest

from app.core.config import settings
from app.services.codegen import numeric_profile as np_svc
from app.services.codegen.numeric_profile import (
    _digits,
    build_guard_sql,
    correction_for_violation,
    derive_type,
    ensure_numeric_profiles,
    format_violation_message,
    is_bare_number,
    negative_scale_target,
    parse_guard_row,
)
from app.services.codegen.seatunnel_generator import (
    _build_table_source_query,
    _oracle_explicit_select,
    build_table_where,
)
from app.services.pipeline_run_service import PipelineRunService
from app.services.codegen.seatunnel_types import oracle_to_seatunnel


# ─── 1. Hàm thuần ─────────────────────────────────────────────────────────

@pytest.mark.parametrize("value,expected", [
    (None, 0),
    ("", 0),
    ("0", 0),                       # 0 không cần ô phần nguyên nào
    (".5", 0),                      # TM9 không in leading zero
    ("-12345.67", 5),
    ("123456789012345678901234567890123", 33),   # key 33 digit (thủ phạm)
    ("1.2E+40", 41),                # TM9 chuyển scientific khi quá dài
    ("1E+32", 33),
])
def test_digits(value, expected):
    assert _digits(value) == expected


def test_derive_type_branches():
    # The standard type: 20 integer digits, 18 decimals (SnowConvert,
    # Spark 4.x, SeaTunnel's default for an unconstrained NUMBER).
    assert derive_type(13) == (38, 18)
    assert derive_type(20) == (38, 18)
    # A wider integer part gives up decimals for its digits, down to none.
    assert derive_type(25) == (38, 13)
    assert derive_type(35) == (38, 3)
    assert derive_type(40) == (38, 0)


def test_rounding_past_the_standard_scale_is_the_rule():
    from app.services.codegen import numeric_profile as np_svc

    assert np_svc.rounding_accepted({"p": 38, "s": 18}) is True
    # An older table's 10 decimals round past the 10th too (user, 06/10).
    assert np_svc.rounding_accepted({"p": 38, "s": 10}) is True
    assert np_svc.rounding_accepted({"p": 38, "s": 9}) is False
    assert np_svc.rounding_accepted({"p": 38, "s": 0}) is False
    assert np_svc.rounding_accepted({"p": 38, "s": 0, "rounding_accepted": True}) is True


@pytest.mark.parametrize("dt,expected", [
    ("NUMBER", True),
    ("number", True),
    ("FLOAT", True),
    ("FLOAT(126)", True),
    ("NUMBER(18,2)", False),
    ("NUMBER(8)", False),
    ("VARCHAR2(50)", False),
    ("", False),
])
def test_is_bare_number(dt, expected):
    assert is_bare_number(dt) is expected


def test_negative_scale_target():
    assert negative_scale_target("NUMBER(5,-2)") == (7, 0)
    assert negative_scale_target("NUMBER(38,-10)") == (38, 0)  # cap 38
    assert negative_scale_target("NUMBER(18,2)") is None
    assert negative_scale_target("NUMBER") is None


def test_mapper_negative_scale_widens_precision():
    # NUMBER(18,-2) chứa tới 20 chữ số nguyên → DECIMAL(20,0), không BIGINT.
    assert oracle_to_seatunnel("NUMBER(18,-2)") == "DECIMAL(20,0)"
    # Nhỏ vẫn BIGINT (10 digit ≤ 18).
    assert oracle_to_seatunnel("NUMBER(8,-2)") == "BIGINT"


# ─── 2. Guard ─────────────────────────────────────────────────────────────

_COLS = {"SUB_PARTITION_KEY": (38, 6), "PAYMENT_AMOUNT": (38, 10)}


def test_build_guard_sql_shape():
    sql = build_guard_sql("OCDM_SYS", "DWB_PROD_SBRP", _COLS, "DAY_KEY > '20260610'")
    # Mỗi cột 4 aggregate: overflow, rounding, max int-digits, max frac-digits.
    assert sql.count("SUM(CASE") == 4          # overflow + rounding × 2 cột
    assert sql.count("LENGTH(TRUNC(ABS(") == 2  # int-digits × 2 cột
    assert "NLS_NUMERIC_CHARACTERS" in sql      # frac-digits đo qua TM9
    assert sql.count("THEN 999") == 2           # sentinel scientific × 2 cột
    assert 'POWER(10, 32)' in sql      # 38-6 cho SUB_PARTITION_KEY
    assert 'POWER(10, 28)' in sql      # 38-10 cho PAYMENT_AMOUNT
    assert sql.endswith("WHERE DAY_KEY > '20260610'")
    assert '"OCDM_SYS"."DWB_PROD_SBRP"' in sql


def test_build_guard_sql_no_where():
    sql = build_guard_sql("S", "T", {"C": (38, 0)})
    assert "WHERE" not in sql


def test_parse_guard_row_clean():
    # NULL aggregates (bảng rỗng) → không vi phạm. Stride 4: 2 cột = 8 ô.
    assert parse_guard_row((None,) * 8, _COLS) == []
    # col1 [overflow,rounding,int,frac]=0,0,13,2 ; col2=0,0,5,1 → sạch.
    assert parse_guard_row((0, 0, 13, 2, 0, 0, 5, 1), _COLS) == []


def test_parse_guard_row_violations():
    # Cột 1 tràn 7 dòng (33 int-digit, 0 frac), cột 2 sạch.
    out = parse_guard_row((7, 0, 33, 0, 0, 0, 5, 2), _COLS)
    assert len(out) == 1
    v = out[0]
    assert v["column"] == "SUB_PARTITION_KEY"
    assert v["overflow_rows"] == 7
    assert v["max_int_digits"] == 33
    assert v["max_frac_digits"] == 0


def test_correction_overflow_key():
    # Tràn nguyên 33 digit → (38,0) chứa được.
    v = {"column": "K", "p": 38, "s": 6, "overflow_rows": 7,
         "rounding_rows": 0, "max_int_digits": 33}
    assert correction_for_violation(v) == (38, 0)


def test_correction_rounding():
    # Mất phần lẻ: scale mới = số chữ số lẻ THỰC đo (15), không hardcode 10.
    # Đây là fix non-convergence: (38,10) đang vi phạm phải nâng lên (38,15).
    v = {"column": "A", "p": 38, "s": 10, "overflow_rows": 0,
         "rounding_rows": 3, "max_int_digits": 13, "max_frac_digits": 15}
    assert correction_for_violation(v) == (38, 15)


def test_correction_rounding_converges():
    # Hội tụ: sau khi đặt (38, frac_d), guard re-run với chính frac_d đó →
    # ROUND(col, frac_d) == col → KHÔNG còn rounding_rows. Mô phỏng:
    v = {"column": "A", "p": 38, "s": 10, "overflow_rows": 0,
         "rounding_rows": 3, "max_int_digits": 12, "max_frac_digits": 12}
    fix = correction_for_violation(v)
    assert fix == (38, 12)
    # parse_guard_row với scale mới: rounding_rows=0 (đã đủ scale) → sạch.
    clean = parse_guard_row((0, 0, 12, 12), {"A": fix})
    assert clean == []


def test_correction_overflow_keeps_measured_frac():
    # Tràn nguyên nhưng cột có phần lẻ hợp lệ → giữ scale lẻ thực (KHÔNG drop
    # về 0 gây rounding mới ở run sau).
    v = {"column": "M", "p": 38, "s": 10, "overflow_rows": 4,
         "rounding_rows": 0, "max_int_digits": 30, "max_frac_digits": 2}
    assert correction_for_violation(v) == (38, 2)   # int_room 36 ≥ 30


def test_correction_impossible():
    # Vừa cần 35 digit nguyên vừa có phần lẻ 10 → 45 > 38 sig digit, bất khả.
    v = {"column": "X", "p": 38, "s": 10, "overflow_rows": 0,
         "rounding_rows": 2, "max_int_digits": 35, "max_frac_digits": 10}
    assert correction_for_violation(v) is None
    # Quá 38 digit nguyên (Oracle magnitude 1e40, 3 sig digits).
    v2 = {"column": "Y", "p": 38, "s": 0, "overflow_rows": 1,
          "rounding_rows": 0, "max_int_digits": 41, "max_frac_digits": 0}
    assert correction_for_violation(v2) is None
    # TM9 scientific sentinel 999 → bất khả (giá trị cực nhỏ, scale > 62).
    v3 = {"column": "Z", "p": 38, "s": 10, "overflow_rows": 0,
          "rounding_rows": 1, "max_int_digits": 0, "max_frac_digits": 999}
    assert correction_for_violation(v3) is None


def test_guard_sql_rounding_accepted_skips_round_check():
    # (p, s, rounding_accepted=True) — quyết định nghiệp vụ cho cột int+frac>38
    # (vd KPI phần lẻ 36 chữ số artifact phép chia): bỏ check làm tròn nhưng
    # GIỮ check tràn nguyên; stride 4 không đổi (SUM(0) placeholder).
    sql = build_guard_sql("S", "T", {"KPI": (38, 24, True), "AMT": (38, 10)})
    assert "SUM(0)" in sql                       # KPI: rounding check tắt
    assert sql.count("!= ROUND(") == 1           # chỉ còn AMT
    assert 'ABS("KPI") >= POWER(10, 14)' in sql  # overflow check vẫn giữ
    # Row stride 4: KPI sạch (0 overflow, SUM(0)=0 rounding) → không vi phạm.
    assert parse_guard_row((0, 0, 14, 36, 0, 0, 5, 2),
                           {"KPI": (38, 24, True), "AMT": (38, 10)}) == []


def test_guard_sql_rounding_accepted_still_catches_overflow():
    # rounding_accepted KHÔNG miễn check tràn nguyên — int 15 digit vào
    # (38,24) room 14 vẫn phải chặn (mất mát phần nguyên là thật).
    out = parse_guard_row((3, 0, 15, 36), {"KPI": (38, 24, True)})
    assert len(out) == 1
    assert out[0]["overflow_rows"] == 3


def test_format_violation_message_vietnamese_actionable():
    v = {"column": "SUB_PARTITION_KEY", "p": 38, "s": 6,
         "overflow_rows": 7, "rounding_rows": 0, "max_int_digits": 33}
    msg = format_violation_message(
        "OCDM_SYS.DWB_PROD_SBRP", [v], {"SUB_PARTITION_KEY": (38, 0)},
    )
    assert "OCDM_SYS.DWB_PROD_SBRP" in msg
    assert "SUB_PARTITION_KEY" in msg
    assert "33" in msg and "NUMBER(38,6)" in msg
    assert "NUMBER(38,0)" in msg          # correction hiện trong message
    assert "chưa ghi gì sai" in msg       # khẳng định không corrupt


# ─── 3. Codegen với numeric_profile ──────────────────────────────────────

_CACHED = [
    {"name": "SUB_PARTITION_KEY", "data_type": "NUMBER"},
    {"name": "PAYMENT_AMOUNT", "data_type": "NUMBER"},
    {"name": "RATE", "data_type": "FLOAT"},
    {"name": "AMT_DECLARED", "data_type": "NUMBER(18,2)"},
    {"name": "QTY_NEG", "data_type": "NUMBER(18,-2)"},
    {"name": "EVT_TZ", "data_type": "TIMESTAMP(6) WITH TIME ZONE"},
    {"name": "EVT_LTZ", "data_type": "TIMESTAMP(6) WITH LOCAL TIME ZONE"},
    {"name": "EVT", "data_type": "TIMESTAMP(6)"},
    {"name": "GEOM", "data_type": "SDO_GEOMETRY"},
    {"name": "DOC_XML", "data_type": "XMLTYPE"},
    {"name": "NAME", "data_type": "VARCHAR2(50)"},
]

_PROFILE = {
    "columns": {
        "SUB_PARTITION_KEY": {"p": 38, "s": 0, "origin": "stats"},
        "PAYMENT_AMOUNT": {"p": 38, "s": 10, "origin": "stats"},
        "RATE": {"p": 38, "s": 10, "origin": "probe"},
    }
}


def test_explicit_select_per_column_profile():
    sel = _oracle_explicit_select(_CACHED, numeric_profile=_PROFILE)
    # Per-column theo profile — KHÔNG còn một hằng chung.
    assert 'CAST(src."SUB_PARTITION_KEY" AS NUMBER(38,0))' in sel
    assert 'CAST(src."PAYMENT_AMOUNT" AS NUMBER(38,10))' in sel
    assert 'CAST(src."RATE" AS NUMBER(38,10))' in sel
    # Khai báo đủ precision → giữ nguyên.
    assert 'src."AMT_DECLARED"' in sel
    assert 'CAST(src."AMT_DECLARED"' not in sel
    # Scale âm → nới precision, scale 0.
    assert 'CAST(src."QTY_NEG" AS NUMBER(20,0))' in sel
    # TZ → instant UTC deterministic.
    assert 'SYS_EXTRACT_UTC(src."EVT_TZ") AS "EVT_TZ"' in sel
    assert 'SYS_EXTRACT_UTC(src."EVT_LTZ") AS "EVT_LTZ"' in sel
    # TIMESTAMP thường giữ nguyên.
    assert 'src."EVT"' in sel and 'SYS_EXTRACT_UTC(src."EVT")' not in sel
    # Oracle object/opaque types phải serialize sang text để SeaTunnel JDBC
    # source factory không chết ở bước metadata introspection.
    assert (
        'SDO_GEOM.VALIDATE_GEOMETRY_WITH_CONTEXT(src."GEOM", 0.005) = '
        "'TRUE'"
    ) in sel
    assert 'THEN SDO_UTIL.TO_WKTGEOMETRY(src."GEOM")' in sel
    assert 'XMLSERIALIZE(CONTENT src."DOC_XML" AS CLOB) AS "DOC_XML"' in sel
    assert 'src."NAME"' in sel


def test_explicit_select_legacy_fallback_without_profile():
    """Chưa profile (legacy/cosmetic hocon) → bare NUMBER (38,6) như cũ,
    FLOAT giữ nguyên (không đổi hành vi pipeline cũ)."""
    sel = _oracle_explicit_select(_CACHED, numeric_profile=None)
    assert 'CAST(src."SUB_PARTITION_KEY" AS NUMBER(38,18))' in sel
    assert 'CAST(src."RATE"' not in sel
    assert 'src."RATE"' in sel


def _tbl(**kw):
    base = dict(
        source_schema="OCDM_SYS",
        source_table="DWB_PROD_SBRP",
        sink_table="bi_prod_sbrp",
        field_mappings=[],
        where_filter=None,
        sync_mode=None,
        watermark_column=None,
        sink_version=1,
        numeric_profile=None,
    )
    base.update(kw)
    return SimpleNamespace(**base)


def test_table_query_reads_profile_from_table():
    q = _build_table_source_query(
        _tbl(numeric_profile=_PROFILE),
        "full_load",
        source_slug="bi",
        db_type="oracle",
        cached_columns=_CACHED,
    )
    assert 'CAST(src."SUB_PARTITION_KEY" AS NUMBER(38,0))' in q
    # [2026-06-23] Bỏ provenance cols — không còn _source_connection trong SQL.
    assert '"_source_connection"' not in q


def test_build_table_where_matches_codegen():
    t = _tbl(sync_mode="incremental", watermark_column="DAY_KEY",
             where_filter="STATUS = 'A'")
    w = build_table_where(t, "full_load")
    assert w == (
        "(STATUS = 'A') AND DAY_KEY > '${LAST_WATERMARK__bi_prod_sbrp}'"
    )
    # Query codegen chứa đúng where này → guard đếm đúng tập dòng sẽ kéo.
    q = _build_table_source_query(
        t, "full_load", source_slug="bi", db_type="oracle",
        cached_columns=_CACHED,
    )
    assert q.endswith(f"WHERE {w}")


# ─── 4. ensure_numeric_profiles (mock IO) ────────────────────────────────

class _Conn(SimpleNamespace):
    pass


def _source_conn():
    return _Conn(
        host="h", port=1521, database_name="SVC", username="u",
        encrypted_password="x", password_iv="y", db_type="oracle",
    )


def test_ensure_profiles_stats_path(monkeypatch):
    monkeypatch.setattr(
        np_svc, "conn_params_from_connection", lambda c: {"host": "h"},
    )
    monkeypatch.setattr(
        np_svc, "_fetch_stats_sync",
        lambda params, pairs: {
            ("OCDM_SYS", "DWB_PROD_SBRP"): {
                "SUB_PARTITION_KEY": 33, "PAYMENT_AMOUNT": 13,
            },
        },
    )

    async def _no_sink(ns, tbl):
        return None

    monkeypatch.setattr(np_svc, "fetch_sink_decimal_types", _no_sink)

    t = _tbl()
    cols_map = {("OCDM_SYS", "DWB_PROD_SBRP"): [
        {"name": "SUB_PARTITION_KEY", "data_type": "NUMBER"},
        {"name": "PAYMENT_AMOUNT", "data_type": "NUMBER"},
        {"name": "NAME", "data_type": "VARCHAR2(50)"},
    ]}
    changed = asyncio.get_event_loop().run_until_complete(
        ensure_numeric_profiles(_source_conn(), [t], cols_map, "raw")
    )
    assert changed is True
    cols = t.numeric_profile["columns"]
    # Key 33+margin > 28 → (38,0); amount 13+margin ≤ 28 → (38,10).
    assert (cols["SUB_PARTITION_KEY"]["p"], cols["SUB_PARTITION_KEY"]["s"]) == (38, 3)
    assert (cols["PAYMENT_AMOUNT"]["p"], cols["PAYMENT_AMOUNT"]["s"]) == (38, 18)
    # Only the 33-digit key is near its integer capacity. A normal amount
    # column must not trigger an expensive full-table guard.
    assert cols["SUB_PARTITION_KEY"]["needs_review"] is True
    assert "needs_review" not in cols["PAYMENT_AMOUNT"]
    # VARCHAR2 không vào profile.
    assert "NAME" not in cols


def test_ensure_profiles_sink_lock_wins(monkeypatch):
    """Sink Iceberg đã tồn tại decimal(38,6) → khoá theo sink (backward
    compat pipeline cũ — guard bảo vệ thay vì đổi schema)."""
    monkeypatch.setattr(
        np_svc, "conn_params_from_connection", lambda c: {"host": "h"},
    )
    monkeypatch.setattr(
        np_svc, "_fetch_stats_sync",
        lambda params, pairs: {
            ("OCDM_SYS", "DWB_PROD_SBRP"): {"PAYMENT_AMOUNT": 13},
        },
    )

    async def _sink(ns, tbl):
        # SingleStore commonly returns generated identifiers in lowercase,
        # while Oracle catalog metadata uses uppercase.
        return {"payment_amount": (38, 6)}

    monkeypatch.setattr(np_svc, "fetch_sink_decimal_types", _sink)

    t = _tbl()
    cols_map = {("OCDM_SYS", "DWB_PROD_SBRP"): [
        {"name": "PAYMENT_AMOUNT", "data_type": "NUMBER"},
    ]}
    asyncio.get_event_loop().run_until_complete(
        ensure_numeric_profiles(_source_conn(), [t], cols_map, "raw")
    )
    entry = t.numeric_profile["columns"]["PAYMENT_AMOUNT"]
    assert (entry["p"], entry["s"]) == (38, 6)
    assert entry["origin"] == "sink"



def test_rebuilt_candidate_locks_to_the_serving_table_and_asks_the_guard(monkeypatch):
    """Ported from the SingleStore fork (29/09): a `<sink>_vN` candidate was
    looked up alone, found nothing and fell back to stats — DECIMAL(38,10)
    for the decimal(22,0) the serving table carries. The serving table is the
    contract; the guard proves once that the source's values fit it."""
    monkeypatch.setattr(
        np_svc, "conn_params_from_connection", lambda c: {"host": "h"},
    )
    monkeypatch.setattr(
        np_svc, "_fetch_stats_sync",
        lambda params, pairs: {("OCDM_SYS", "DWB_PROD_SBRP"): {"PHANVUNG_ID": 2}},
    )
    looked_up: list[str] = []

    async def _sink(ns, tbl):
        looked_up.append(tbl)
        return {"phanvung_id": (22, 0)} if tbl == "bi_prod_sbrp" else {}

    monkeypatch.setattr(np_svc, "fetch_sink_decimal_types", _sink)

    t = _tbl(sink_version=2)
    cols_map = {("OCDM_SYS", "DWB_PROD_SBRP"): [
        {"name": "PHANVUNG_ID", "data_type": "NUMBER"},
    ]}
    asyncio.get_event_loop().run_until_complete(
        ensure_numeric_profiles(_source_conn(), [t], cols_map, "raw")
    )
    entry = t.numeric_profile["columns"]["PHANVUNG_ID"]
    assert looked_up == ["bi_prod_sbrp"]
    assert (entry["p"], entry["s"], entry["origin"]) == (22, 0, "sink")
    assert entry["needs_review"] is True


def test_a_candidate_without_a_serving_table_uses_its_own_types(monkeypatch):
    monkeypatch.setattr(
        np_svc, "conn_params_from_connection", lambda c: {"host": "h"},
    )
    monkeypatch.setattr(np_svc, "_fetch_stats_sync", lambda params, pairs: {})
    looked_up: list[str] = []

    async def _sink(ns, tbl):
        looked_up.append(tbl)
        return {"phanvung_id": (38, 0)} if tbl == "bi_prod_sbrp_v2" else {}

    monkeypatch.setattr(np_svc, "fetch_sink_decimal_types", _sink)

    t = _tbl(sink_version=2)
    cols_map = {("OCDM_SYS", "DWB_PROD_SBRP"): [
        {"name": "PHANVUNG_ID", "data_type": "NUMBER"},
    ]}
    asyncio.get_event_loop().run_until_complete(
        ensure_numeric_profiles(_source_conn(), [t], cols_map, "raw")
    )
    entry = t.numeric_profile["columns"]["PHANVUNG_ID"]
    assert looked_up == ["bi_prod_sbrp", "bi_prod_sbrp_v2"]
    assert (entry["p"], entry["s"], entry["origin"]) == (38, 0, "sink")
    assert "needs_review" not in entry


def test_the_guard_never_drops_a_serving_full_load_table():
    """The inline self-heal used to purge a full-load Iceberg table to
    re-create it with the new type: data, partition spec, sort order and
    properties gone, and no table for readers during the run."""
    import inspect

    from app.services import pipeline_run_service

    assert not hasattr(np_svc, "drop_sink_table")
    assert "drop_sink_table" not in inspect.getsource(pipeline_run_service)

def test_ensure_profiles_default_when_unmeasurable(monkeypatch):
    """Không stats + probe fail → (38,4) origin=default; guard vẫn chặn
    trước khi ghi nên không bao giờ corrupt âm thầm."""
    monkeypatch.setattr(
        np_svc, "conn_params_from_connection", lambda c: {"host": "h"},
    )
    monkeypatch.setattr(np_svc, "_fetch_stats_sync", lambda params, pairs: {})
    monkeypatch.setattr(
        np_svc, "_probe_columns_sync", lambda params, s, t, c: {},
    )

    async def _no_sink(ns, tbl):
        return None

    monkeypatch.setattr(np_svc, "fetch_sink_decimal_types", _no_sink)

    t = _tbl()
    cols_map = {("OCDM_SYS", "DWB_PROD_SBRP"): [
        {"name": "MYSTERY", "data_type": "NUMBER"},
    ]}
    asyncio.get_event_loop().run_until_complete(
        ensure_numeric_profiles(_source_conn(), [t], cols_map, "raw")
    )
    entry = t.numeric_profile["columns"]["MYSTERY"]
    assert (entry["p"], entry["s"]) == (38, 18)
    assert entry["origin"] == "default"


def test_ensure_profiles_skips_when_complete(monkeypatch):
    """Profile đã đủ cột → không gọi Oracle (0 IO mỗi trigger steady-state)."""
    def _boom(*a, **kw):
        raise AssertionError("không được gọi Oracle khi profile đã đủ")

    monkeypatch.setattr(np_svc, "_fetch_stats_sync", _boom)
    monkeypatch.setattr(np_svc, "conn_params_from_connection", _boom)

    t = _tbl(numeric_profile={
        **_PROFILE,
        "checked_at": "2999-01-01T00:00:00+00:00",
    })
    cols_map = {("OCDM_SYS", "DWB_PROD_SBRP"): [
        {"name": "SUB_PARTITION_KEY", "data_type": "NUMBER"},
    ]}
    changed = asyncio.get_event_loop().run_until_complete(
        ensure_numeric_profiles(_source_conn(), [t], cols_map, "raw")
    )
    assert changed is False


def test_expired_profile_schedules_worker_review_without_oracle_io(monkeypatch):
    """TTL only marks risk; it must not put source scans back on Run API."""
    def _boom(*_args, **_kwargs):
        raise AssertionError("complete numeric contract must perform zero IO")

    monkeypatch.setattr(np_svc, "_fetch_stats_sync", _boom)
    monkeypatch.setattr(np_svc, "conn_params_from_connection", _boom)
    monkeypatch.setattr(np_svc, "fetch_sink_decimal_types", _boom)

    stale = {**_PROFILE, "checked_at": "2020-01-01T00:00:00+00:00"}
    t = _tbl(numeric_profile=stale)
    cols_map = {("OCDM_SYS", "DWB_PROD_SBRP"): [
        {"name": "SUB_PARTITION_KEY", "data_type": "NUMBER"},
        {"name": "PAYMENT_AMOUNT", "data_type": "NUMBER"},
        {"name": "RATE", "data_type": "FLOAT"},
    ]}

    changed = asyncio.get_event_loop().run_until_complete(
        ensure_numeric_profiles(_source_conn(), [t], cols_map, "raw")
    )
    assert changed is True
    assert t.numeric_profile["review_due_at"]
    assert all(
        entry["needs_review"]
        for entry in t.numeric_profile["columns"].values()
    )


def test_profile_ttl_can_be_disabled(monkeypatch):
    monkeypatch.setattr(settings, "BATCH_NUMERIC_PROFILE_TTL_DAYS", 0)

    def _boom(*_args, **_kwargs):
        raise AssertionError("TTL disabled must perform zero IO")

    monkeypatch.setattr(np_svc, "_fetch_stats_sync", _boom)
    monkeypatch.setattr(np_svc, "conn_params_from_connection", _boom)
    monkeypatch.setattr(np_svc, "fetch_sink_decimal_types", _boom)
    stale = {**_PROFILE, "checked_at": "2020-01-01T00:00:00+00:00"}
    t = _tbl(numeric_profile=stale)
    cols_map = {("OCDM_SYS", "DWB_PROD_SBRP"): _CACHED}

    changed = asyncio.get_event_loop().run_until_complete(
        ensure_numeric_profiles(_source_conn(), [t], cols_map, "raw")
    )
    assert changed is False


def test_trigger_builds_worker_guard_only_for_marked_columns(monkeypatch):
    monkeypatch.setattr(
        np_svc, "conn_params_from_connection", lambda _conn: {"host": "oracle"}
    )
    risky = _tbl(
        numeric_profile={
            "columns": {
                "SAFE": {"p": 38, "s": 10, "origin": "stats"},
                "RISK": {
                    "p": 38,
                    "s": 4,
                    "origin": "default",
                    "needs_review": True,
                },
            }
        }
    )
    risky.id = None
    pipe = SimpleNamespace(id="pipe-id", sink_database="raw", sync_mode="full_load")
    svc = object.__new__(PipelineRunService)

    hocon, plan = asyncio.get_event_loop().run_until_complete(
        svc._numeric_guard(
            pipe=pipe,
            source_conn=_source_conn(),
            run_tables=[risky],
            base_hocon="env {}",
            regen_hocon=lambda: "must-not-run",
            watermark="",
            per_table_wm={},
            per_table_initial={},
            backfill_from=None,
            backfill_to=None,
        )
    )

    assert hocon == "env {}"
    assert '"mode": "risk_only"' in plan
    assert '"RISK"' in plan
    assert '"SAFE"' not in plan
