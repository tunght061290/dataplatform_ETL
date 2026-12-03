"""Source sets: N source tables into one target (OpenSpec 011)."""
from __future__ import annotations

import json
from datetime import date, datetime
from types import SimpleNamespace

import pytest

from app.services.source_set import contract as ct
from app.services.source_set import periods as per
from app.services.source_set.config import format_period, parse_config


def _danhba(**over):
    cfg = {
        "kind": "periodic", "schema_prefix": "CCS_", "table": "DANHBA_DDS_{MMYYYY}",
        "member_column": "MA_TINH", "period_column": "MO_KEY", "period_format": "MMYYYY",
        "include": ["HNI", "HCM", "BCN"], "window": "18:00-02:00",
    }
    cfg.update(over)
    return parse_config(cfg)


# ── config ───────────────────────────────────────────────────────────────

def test_config_renders_table_and_period_value():
    cfg = _danhba()
    assert cfg.table_for("202610") == "DANHBA_DDS_102026"
    assert cfg.period_value("202610") == "102026"
    assert cfg.member_code("CCS_HNI", "DANHBA_DDS_102026", "202610") == "HNI"
    assert cfg.schema_for("HNI") == "CCS_HNI"
    # The old prefix is read as the pattern it stood for.
    assert cfg.schema_ == "CCS_{member}" and cfg.member_in == "schema"
    assert cfg.label == "CCS_{member}.DANHBA_DDS_{MMYYYY}"
    assert format_period("202610", "YYYYMM") == "202610"


def test_config_owner_pattern_is_anchored():
    cfg = _danhba()
    table = "DANHBA_DDS_102026"
    assert cfg.member_code("CCS_HNI", table, "202610") == "HNI"
    assert cfg.member_code("ccs_hni", table.lower(), "202610") == "hni"  # the dictionary's case
    assert cfg.member_code("CCSXHNI", table, "202610") is None
    assert cfg.member_code("CCS_", table, "202610") is None
    assert cfg.member_code("CCS_HNI", "DANHBA_DDS_092026", "202610") is None


@pytest.mark.parametrize("bad, message", [
    ({"table": "DANHBA_DDS"}, "ký hiệu kỳ"),
    ({"include": []}, "thành viên"),
    ({"member_column": None}, "mã thành viên"),
    ({"period_column": None}, "cột kỳ"),
    ({"table": "DANHBA_{MMYYYY}_{YYYYMM}"}, "một ký hiệu kỳ"),
    ({"member_column": "MO_KEY"}, "khác nhau"),
    ({"window": "18-02"}, "Khung giờ"),
])
def test_config_rejects(bad, message):
    with pytest.raises(ValueError, match=message):
        _danhba(**bad)


def test_snapshot_single_schema_needs_no_member_column():
    cfg = parse_config({"kind": "snapshot", "schemas": ["CCS_COMMON"], "table": "SUBSCRIBER_VCC",
                        "db_link": "bi_billing"})
    assert cfg.db_link == "BI_BILLING"
    assert cfg.label == "CCS_COMMON.SUBSCRIBER_VCC@BI_BILLING"
    assert cfg.table_for(None) == "SUBSCRIBER_VCC"
    assert not cfg.counts_rows


def test_window_wraps_midnight():
    cfg = _danhba()
    assert cfg.inside_window(20 * 60)
    assert cfg.inside_window(1 * 60 + 30)
    assert not cfg.inside_window(5 * 60)
    assert not cfg.inside_window(12 * 60)


# ── periods ──────────────────────────────────────────────────────────────

def test_first_run_loads_last_month():
    due = per.due_periods(_danhba(), None, date(2026, 11, 2))
    assert [(d.period, d.reason) for d in due] == [("202610", "new")]


def test_same_month_rerun_owes_nothing_but_a_forced_run_reloads():
    state = per.record_publish(None, {"202610": {"changed": True, "rows": 10}}, today=date(2026, 11, 2), run_id="r1")
    assert state["periods"]["202610"]["status"] == "provisional"
    assert per.due_periods(_danhba(), state, date(2026, 11, 3)) == []
    forced = per.due_periods(_danhba(), state, date(2026, 11, 3), forced=True)
    assert [(d.period, d.reason, d.compare) for d in forced] == [("202610", "forced", True)]


def test_next_month_refreshes_until_two_loads_agree():
    cfg = _danhba()
    state = per.record_publish(None, {"202610": {"changed": True, "rows": 10}}, today=date(2026, 11, 2), run_id="r1")
    due = per.due_periods(cfg, state, date(2026, 12, 2))
    assert [(d.period, d.reason) for d in due] == [("202611", "new"), ("202610", "refresh")]
    assert due[1].compare
    # December: October changed (late status updates) → refreshed, still owed.
    state = per.record_publish(state, {"202610": {"changed": True, "rows": 10},
                                       "202611": {"changed": True, "rows": 9}},
                               today=date(2026, 12, 2), run_id="r2")
    assert state["periods"]["202610"]["status"] == "refreshed"
    # January: October identical to what is served → final, never read again.
    state = per.record_publish(state, {"202610": {"changed": False, "rows": 10},
                                       "202611": {"changed": True, "rows": 9}},
                               today=date(2027, 1, 2), run_id="r3")
    assert state["periods"]["202610"]["status"] == "final"
    due = per.due_periods(cfg, state, date(2027, 2, 2))
    # February owes January (new), December (never loaded), November (refresh).
    assert [(d.period, d.reason) for d in due] == [
        ("202701", "new"), ("202612", "missing"), ("202611", "refresh")]
    assert "202610" not in [d.period for d in due]


def test_missed_month_is_owed_with_the_same_period():
    cfg = _danhba(first_period="202610")
    # November's run never happened; December owes October and November.
    due = per.due_periods(cfg, None, date(2026, 12, 3))
    assert [(d.period, d.reason) for d in due] == [("202611", "new"), ("202610", "missing")]


def test_first_period_in_future_owes_nothing():
    assert per.due_periods(_danhba(first_period="202612"), None, date(2026, 11, 2)) == []


def test_snapshot_once_a_month():
    state = per.record_publish(None, {}, today=date(2026, 11, 3), run_id="r", snapshot_rows=5)
    assert not per.snapshot_due(state, date(2026, 11, 4))
    assert per.snapshot_due(state, date(2026, 12, 3))
    assert per.snapshot_due(state, date(2026, 11, 4), forced=True)


# ── contract ─────────────────────────────────────────────────────────────

def _col(name, base, length=None, precision=None, scale=None, column_id=1, nullable=True):
    from app.services.catalog_crawler import _ora_type

    return {"name": name, "base_type": base, "data_type": _ora_type(base, length, precision, scale),
            "data_length": length, "precision": precision, "scale": scale,
            "nullable": nullable, "column_id": column_id}


def _target():
    T = ct.TargetColumn
    return [
        T("MA_TINH", "varchar", "varchar(10)", char_length=10),
        T("MO_KEY", "varchar", "varchar(6)", char_length=6),
        T("SOMAY", "varchar", "varchar(100)", char_length=100),
        T("CUOC_TB", "decimal", "decimal(38,2)", precision=38, scale=2),
        T("DOITUONG_SD", "decimal", "decimal(38,10)", precision=38, scale=10),
        T("NGAY_CN", "datetime", "datetime"),
        T("MANV_PT", "longtext", "longtext", char_length=4294967295),
    ]


def _members():
    bcn = [_col("SOMAY", "VARCHAR2", 30, column_id=1), _col("CUOC_TB", "NUMBER", 22, 16, 2, 2),
           _col("DOITUONG_SD", "NUMBER", 22, column_id=3), _col("NGAY_CN", "DATE", 7, column_id=4),
           _col("MANV_PT", "VARCHAR2", 600, column_id=5)]
    hcm = [_col("SOMAY", "VARCHAR2", 30, column_id=1), _col("CUOC_TB", "NUMBER", 22, 16, 2, 2),
           _col("DOITUONG_SD", "NUMBER", 22, column_id=3), _col("NGAY_CN", "DATE", 7, column_id=4),
           _col("NHAN_TN", "NUMBER", 22, column_id=5)]
    return {"CCS_BCN.DANHBA_DDS_102026": bcn, "CCS_HCM.DANHBA_DDS_102026": hcm}


def test_contract_follows_target_and_adds_new_columns():
    c = ct.build_contract(_danhba(), _members(), _target())
    assert c.names == ["MA_TINH", "MO_KEY", "SOMAY", "CUOC_TB", "DOITUONG_SD", "NGAY_CN", "MANV_PT", "NHAN_TN"]
    assert c.added == ["NHAN_TN"]
    manv = next(x for x in c.columns if x.name == "MANV_PT")
    assert manv.missing_in == ["CCS_HCM.DANHBA_DDS_102026"]
    # Declared NUMBER(16,2) fits DECIMAL(38,2): plain cast. Bare NUMBER into
    # DECIMAL(38,10) needs the checked cast.
    assert c.checked_columns == ["DOITUONG_SD", "NHAN_TN"]
    assert c.numeric_profile["columns"]["DOITUONG_SD"] == {"p": 38, "s": 10, "origin": "sink"}
    assert c.numeric_profile["columns"]["NHAN_TN"]["origin"] == "standard"


def test_member_select_emits_every_column_in_order():
    cfg = _danhba()
    c = ct.build_contract(cfg, _members(), _target())
    sql = ct.member_select(cfg, c, owner="CCS_HCM", table="DANHBA_DDS_102026", code="HCM",
                           period="202610", member_columns=_members()["CCS_HCM.DANHBA_DDS_102026"],
                           table_ordinal=3)
    assert sql.startswith("SELECT CAST('HCM' AS VARCHAR2(10)) AS \"MA_TINH\", CAST('102026' AS VARCHAR2(6)) AS \"MO_KEY\"")
    assert 'CAST(src."CUOC_TB" AS NUMBER(38,2)) AS "CUOC_TB"' in sql
    assert "CAST(NULL AS VARCHAR2(600)) AS \"MANV_PT\"" in sql
    assert "LN(src.\"DOITUONG_SD\"" in sql  # checked cast with the table's code
    # An Iceberg target keeps years below 1000 (only SingleStore DATETIME cannot).
    assert 'src."NGAY_CN" AS "NGAY_CN"' in sql and "EXTRACT(YEAR" not in sql
    assert sql.endswith('FROM "CCS_HCM"."DANHBA_DDS_102026" src')
    # Every member names the same columns in the same order.
    other = ct.member_select(cfg, c, owner="CCS_BCN", table="DANHBA_DDS_102026", code="BCN",
                             period="202610", member_columns=_members()["CCS_BCN.DANHBA_DDS_102026"],
                             table_ordinal=3)
    aliases = lambda q: [p.rsplit(" AS ", 1)[1] for p in q[len("SELECT "):q.index(" FROM ")].split(", \"") if " AS " in p]  # noqa: E731
    assert sql.count(" AS \"") == other.count(" AS \"") == len(c.columns)
    assert aliases(sql)[-1] == aliases(other)[-1]


def test_contract_family_change_in_one_member_needs_it_empty():
    members = _members()
    members["CCS_HCM.DANHBA_DDS_102026"][1] = _col("CUOC_TB", "VARCHAR2", 20, column_id=2)
    c = ct.build_contract(_danhba(), members, _target())
    assert c.must_be_empty == {"CCS_HCM.DANHBA_DDS_102026": ["CUOC_TB"]}


@pytest.mark.asyncio
async def test_planner_refuses_a_member_with_rows_and_another_type(monkeypatch):
    from app.core.exceptions import ValidationException
    from app.services.source_set import discovery as disc
    from app.services.source_set import planner

    members = _members()
    members["CCS_HCM.DANHBA_DDS_102026"][1] = _col("CUOC_TB", "VARCHAR2", 20, column_id=2)
    found = [
        disc.MemberObject(owner=k.split(".")[0], table=k.split(".")[1], period="202610",
                          code=k.split(".")[0][4:], object_type="TABLE", status="VALID",
                          created=datetime(2026, 11, 1, 18, 0), last_ddl=None, num_rows=10, columns=v)
        for k, v in members.items()
    ]
    monkeypatch.setattr(disc, "discover_sync", lambda params, cfg, periods: disc.Discovery(
        source_now=datetime(2026, 11, 2, 20, 0), found=found, elapsed_ms=1))
    monkeypatch.setattr(disc, "count_members_sync", lambda params, cfg, ms: {(m.owner, m.table): 10 for m in ms})
    monkeypatch.setattr("app.services.codegen.numeric_profile.conn_params_from_connection", lambda c: {})

    async def target(name):
        return _target()

    table = SimpleNamespace(sink_table="ZZ_TEST_X", source_set=_danhba(include=["BCN", "HCM"]).model_dump(),
                            source_set_state=None, ordinal=0, id="t1", source_schema=None, source_table="x")
    with pytest.raises(ValidationException, match=r"CCS_HCM\.DANHBA_DDS_102026 \(CUOC_TB\)"):
        await planner.plan_table(table, SimpleNamespace(), now=datetime(2026, 11, 2, 20, 0),
                                 triggered_by="schedule", session_budget=4, target_columns=target)


@pytest.mark.asyncio
async def test_planner_builds_readers_and_slice(monkeypatch):
    from app.services.source_set import discovery as disc
    from app.services.source_set import planner

    members = _members()
    found = [
        disc.MemberObject(owner=k.split(".")[0], table=k.split(".")[1], period="202610",
                          code=k.split(".")[0][4:], object_type="TABLE", status="VALID",
                          created=datetime(2026, 11, 1, 18, 0), last_ddl=None, num_rows=10, columns=v)
        for k, v in members.items()
    ]
    monkeypatch.setattr(disc, "discover_sync", lambda params, cfg, periods: disc.Discovery(
        source_now=datetime(2026, 11, 2, 20, 0), found=found, elapsed_ms=1))
    monkeypatch.setattr(disc, "count_members_sync", lambda params, cfg, ms: {(m.owner, m.table): 10 for m in ms})
    monkeypatch.setattr("app.services.codegen.numeric_profile.conn_params_from_connection", lambda c: {})

    async def target(name):
        return _target()

    table = SimpleNamespace(sink_table="ZZ_TEST_X", source_set=_danhba(include=["BCN", "HCM", "HNI"]).model_dump(),
                            source_set_state=None, ordinal=0, id="t1", source_schema=None, source_table="x")
    plan, skip = await planner.plan_table(table, SimpleNamespace(), now=datetime(2026, 11, 2, 20, 0),
                                          triggered_by="schedule", session_budget=4, target_columns=target)
    assert plan is None and skip["reason"] == "source_not_ready" and "CCS_HNI.DANHBA_DDS_102026" in skip["message"]

    table.source_set = _danhba(include=["BCN", "HCM"]).model_dump()
    plan, skip = await planner.plan_table(table, SimpleNamespace(), now=datetime(2026, 11, 2, 20, 0),
                                          triggered_by="schedule", session_budget=4, target_columns=target)
    assert skip is None and len(plan.readers) == 2
    sl = plan.slice("ZZ_TEST_X", "2026-11-02")
    assert sl["scope"] == {"values": ["102026"]}
    assert sl["source_set"]["expected"] == {"102026": {"BCN": 10, "HCM": 10}}
    assert sl["source_set"]["cycle"] == "month" and "expected_empty" not in sl["source_set"]
    # Outside the window an automatic run loads nothing.
    plan, skip = await planner.plan_table(table, SimpleNamespace(), now=datetime(2026, 11, 2, 9, 0),
                                          triggered_by="schedule", session_budget=4, target_columns=target)
    assert plan is None and skip["reason"] == "outside_window"


def test_contract_blocks_member_column_clash():
    members = _members()
    members["CCS_BCN.DANHBA_DDS_102026"].append(_col("MA_TINH", "VARCHAR2", 5, column_id=9))
    with pytest.raises(ct.ContractBlocked, match="trùng tên cột gắn thêm"):
        ct.build_contract(_danhba(), members, _target())


def test_null_columns_are_forced_null():
    cfg = _danhba(null_columns=["MANV_PT"])
    c = ct.build_contract(cfg, _members(), _target())
    sql = ct.member_select(cfg, c, owner="CCS_BCN", table="DANHBA_DDS_102026", code="BCN",
                           period="202610", member_columns=_members()["CCS_BCN.DANHBA_DDS_102026"],
                           table_ordinal=0)
    assert 'src."MANV_PT"' not in sql


def test_without_target_derived_columns_lead():
    c = ct.build_contract(_danhba(), _members(), None)
    assert c.names[:2] == ["MA_TINH", "MO_KEY"]
    assert set(c.added) == set(c.names) - {"MA_TINH", "MO_KEY"}


def test_db_link_in_from_clause():
    cfg = parse_config({"kind": "periodic", "schemas": ["REPORT"], "table": "KHDN_DANHBA_CHOT_{MMYYYY}",
                        "db_link": "BI_BILLING", "period_column": "MO_KEY", "period_format": "MMYYYY",
                        "null_columns": ["KHOI"]})
    T = ct.TargetColumn
    target = [T("MO_KEY", "varchar", "varchar(6)", char_length=6), T("SOMAY", "varchar", "varchar(20)", char_length=20),
              T("KHOI", "decimal", "decimal(38,10)", precision=38, scale=10)]
    cols = [_col("SOMAY", "VARCHAR2", 20), _col("KHOI", "NUMBER", 22, column_id=2)]
    c = ct.build_contract(cfg, {"REPORT.KHDN_DANHBA_CHOT_102026": cols}, target)
    sql = ct.member_select(cfg, c, owner="REPORT", table="KHDN_DANHBA_CHOT_102026", code="REPORT",
                           period="202610", member_columns=cols, table_ordinal=0)
    assert sql.endswith('FROM "REPORT"."KHDN_DANHBA_CHOT_102026"@BI_BILLING src')
    assert "CAST(NULL AS NUMBER(38,10)) AS \"KHOI\"" in sql


def test_pack_readers_balances_by_weight():
    groups = ct.pack_readers({"HCM": 300, "HNI": 280, "BCN": 5, "AGG": 14, "THA": 54}, 2)
    assert len(groups) == 2
    assert {"HCM", "HNI"} not in [set(g) for g in groups]
    assert sorted(sum(groups, [])) == ["AGG", "BCN", "HCM", "HNI", "THA"]


# ── staging scope and member checks (worker) ─────────────────────────────

def test_scope_predicates():
    from orchestration.assets._range_replace import parse_plan

    plan = json.dumps({"version": 1, "slices": [
        {"table_name": "T1", "watermark_column": "MO_KEY", "lo": "092026", "hi": "102026",
         "scope": {"values": ["092026", "102026"]}},
        {"table_name": "T2", "watermark_column": "", "lo": "*", "hi": "*", "scope": {"all": True},
         "source_set": {"kind": "snapshot"}},
    ]})
    one, two = parse_plan(plan)
    assert one.scope_values == ("092026", "102026") and not one.scope_all
    assert two.scope_all and two.watermark_column == ""
    assert two.source_set == {"kind": "snapshot"}


def test_mixed_number_and_text_reads_as_text_into_a_text_target():
    cfg = parse_config({"kind": "snapshot", "schema_prefix": "CCS_", "table": "THUEBAO_LDS",
                        "member_column": "MA_TINH", "include": ["A", "B"]})
    T = ct.TargetColumn
    target = [T("MA_TINH", "varchar", "varchar(10)", char_length=10), T("KHUYENMAI_ID", "longtext", "longtext")]
    members = {"CCS_A.THUEBAO_LDS": [_col("KHUYENMAI_ID", "NUMBER", 22, 10, 0)],
               "CCS_B.THUEBAO_LDS": [_col("KHUYENMAI_ID", "VARCHAR2", 100)]}
    c = ct.build_contract(cfg, members, target)
    col = next(x for x in c.columns if x.name == "KHUYENMAI_ID")
    assert col.sql_type == "VARCHAR2(100)" and not col.checked
    sql_a = ct.member_select(cfg, c, owner="CCS_A", table="THUEBAO_LDS", code="A", period=None,
                             member_columns=members["CCS_A.THUEBAO_LDS"], table_ordinal=0)
    assert 'TO_CHAR(src."KHUYENMAI_ID") AS "KHUYENMAI_ID"' in sql_a


def test_member_with_a_type_the_target_cannot_hold_must_be_empty():
    cfg = parse_config({"kind": "snapshot", "schema_prefix": "CCS_", "table": "HOPDONG_LDS",
                        "member_column": "MA_TINH", "include": ["A", "DCG"]})
    T = ct.TargetColumn
    target = [T("MA_TINH", "varchar", "varchar(10)", char_length=10), T("NGAYCAP_GT", "datetime", "datetime")]
    members = {"CCS_A.HOPDONG_LDS": [_col("NGAYCAP_GT", "DATE", 7)],
               "CCS_DCG.HOPDONG_LDS": [_col("NGAYCAP_GT", "VARCHAR2", 30)]}
    c = ct.build_contract(cfg, members, target)
    assert c.must_be_empty == {"CCS_DCG.HOPDONG_LDS": ["NGAYCAP_GT"]}
    sql = ct.member_select(cfg, c, owner="CCS_DCG", table="HOPDONG_LDS", code="DCG", period=None,
                           member_columns=members["CCS_DCG.HOPDONG_LDS"], table_ordinal=0)
    assert 'CAST(NULL AS DATE) AS "NGAYCAP_GT"' in sql
    # Every member of another type: no way to read it.
    with pytest.raises(ct.ContractBlocked):
        ct.build_contract(cfg, {"CCS_DCG.HOPDONG_LDS": members["CCS_DCG.HOPDONG_LDS"]}, target)


def test_wizard_payload_of_source_sets_needs_no_watermark():
    import uuid

    from app.schemas.pipeline import PipelineCreate

    def table(sink: str) -> dict:
        return {"source_schema": None, "source_table": "x", "sink_table": sink, "field_mappings": [],
                "sync_mode": "incremental", "watermark_column": None, "delete_handling": "none",
                "source_set": {"kind": "periodic", "schema_prefix": "CCS_", "table": "DANHBA_DDS_{MMYYYY}",
                               "member_column": "MA_TINH", "period_column": "MO_KEY", "period_format": "MMYYYY",
                               "include": ["HNI"]}}

    p = PipelineCreate(
        name="x", source_connection_id=uuid.uuid4(), sink_database="d", sink_schema="public",
        sync_mode="incremental", schedule_type="cron", cron_expression="0 20 2-8 * *",
        tables=[table("ZZ_TEST_A"), table("ZZ_TEST_B")],
    )
    assert [t.source_table for t in p.tables] == ["CCS_{member}.DANHBA_DDS_{MMYYYY}"] * 2
    assert p.tables[0].source_set["schema"] == "CCS_{member}" and "schema_prefix" not in p.tables[0].source_set
    # A plain incremental table still needs its watermark.
    plain = {"source_schema": "S", "source_table": "T", "sink_table": "Z", "sync_mode": "incremental"}
    with pytest.raises(ValueError, match="watermark_column"):
        PipelineCreate(name="x", source_connection_id=uuid.uuid4(), sink_database="d", sink_schema="public",
                       sync_mode="incremental", tables=[plain])


# ── Lake: Iceberg publish ────────────────────────────────────────────────

def test_member_problems_finds_missing_mismatch_and_stray():
    from orchestration.assets._iceberg_source_set import member_problems

    ss = {"counted": True, "expected": {"102026": {"HNI": 10, "HCM": 20, "BCN": 5}}, "expected_empty": []}
    per, problems = member_problems({("102026", "HNI"): 10, ("102026", "HCM"): 20, ("102026", "BCN"): 5}, ss, by_member=True)
    assert per == {"102026": 35} and problems == []
    _, problems = member_problems({("102026", "HNI"): 10, ("102026", "HCM"): 19, ("102026", "KHD"): 1}, ss, by_member=True)
    assert "HCM kỳ 102026: nguồn đếm 20 dòng, đọc được 19" in problems
    assert "BCN kỳ 102026: nguồn đếm 5 dòng, đọc được 0" in problems
    assert any(p.startswith("dòng lạ KHD") for p in problems)


def test_member_problems_snapshot_empty_and_exact_members():
    from orchestration.assets._iceberg_source_set import member_problems

    ss = {"counted": False, "expected": {"*": {"HNI": -1, "DCG": 0}}, "expected_empty": ["DCG"], "exact": ["DCG"]}
    assert member_problems({("*", "HNI"): 7}, ss, by_member=True) == ({"*": 7}, [])
    _, problems = member_problems({("*", "HNI"): 7, ("*", "DCG"): 3}, ss, by_member=True)
    assert problems == ["DCG: nguồn đếm 0 dòng, đọc được 3"]
    _, problems = member_problems({("*", "HNI"): 7}, {**ss, "expected_empty": [], "exact": []}, by_member=True)
    assert problems == ["DCG: không có dòng nào"]


def test_the_source_count_of_a_slice_is_known_only_when_every_member_was_held_to_one():
    from orchestration.assets._iceberg_source_set import counted_source_rows

    counted = {"counted": True, "expected": {"092026": {"HNI": 10, "HCM": 20}, "102026": {"HNI": 5}}}
    assert counted_source_rows(counted) == 35
    # A live snapshot reads what the source holds then: no count to stand on.
    assert counted_source_rows({"counted": False, "expected": {"*": {"HNI": -1, "DCG": 0}}, "exact": ["DCG"]}) is None
    assert counted_source_rows({"counted": False, "expected": {"*": {"DCG": 0}}, "exact": ["DCG"]}) == 0
    assert counted_source_rows({"counted": True, "expected": {"*": {"HNI": None}}}) is None
    assert counted_source_rows({"counted": True, "expected": {}}) is None


def test_iceberg_scope_filters_match_starrocks_predicates():
    from pyiceberg.expressions import AlwaysTrue, EqualTo, In
    from pyiceberg.schema import Schema
    from pyiceberg.types import NestedField, StringType

    from orchestration.assets._iceberg_range import iceberg_filter, starrocks_predicate
    from orchestration.assets._range_replace import RangeSlice

    schema = Schema(NestedField(1, "MO_KEY", StringType(), required=False))
    two = RangeSlice(table_name="T", watermark_column="MO_KEY", lo="092026", hi="102026",
                     scope_values=("092026", "102026"))
    assert iceberg_filter(two, schema) == In("MO_KEY", {"092026", "102026"})
    assert starrocks_predicate(two, schema) == "`MO_KEY` IN ('092026', '102026')"
    one = RangeSlice(table_name="T", watermark_column="MO_KEY", lo="102026", hi="102026", scope_values=("102026",))
    assert iceberg_filter(one, schema) == EqualTo("MO_KEY", "102026")
    snap = RangeSlice(table_name="T", watermark_column="", lo="*", hi="*", scope_all=True)
    assert iceberg_filter(snap, schema) == AlwaysTrue() and starrocks_predicate(snap, schema) == "1=1"


def test_plan_targets_marks_source_sets_and_refuses_unreadable_jobs():
    from orchestration.assets._iceberg_publish import plan_targets
    from orchestration.assets._iceberg_publish_verify import PublishRefused
    from orchestration.assets._range_replace import RangeSlice

    s = RangeSlice(table_name="BILLING_X", watermark_column="MO_KEY", lo="1", hi="1", scope_values=("1",),
                   source_set={"kind": "periodic"})
    r = RangeSlice(table_name="OTHER", watermark_column="NGAY", lo="1", hi="2")
    hocon = json.dumps({"sink": [
        {"plugin_name": "Iceberg", "namespace": "ns", "table": "BILLING_X", "data_save_mode": "APPEND_DATA"},
        {"plugin_name": "Iceberg", "namespace": "ns", "table": "BILLING_X", "data_save_mode": "APPEND_DATA"},
        {"plugin_name": "Iceberg", "namespace": "ns", "table": "OTHER", "data_save_mode": "APPEND_DATA"},
    ]})
    plan = plan_targets(hocon, [], [s, r])
    assert plan[("ns", "BILLING_X")] == ("source_set", s) and plan[("ns", "OTHER")] == ("range", r)
    with pytest.raises(PublishRefused):
        plan_targets("env { }", [], [s])
    assert plan_targets("env { }", [], [r]) == {}


def test_fingerprint_sql_reads_one_version_both_ways():
    from orchestration.assets._iceberg_source_set import fingerprint_sql

    sql = fingerprint_sql("ns", "T", "wap_x", [("A", "string"), ("B", "binary")], "`MO_KEY` = '102026'")
    assert "COALESCE(hex(`B`), '~')" in sql and "COALESCE(CAST(`A` AS VARCHAR), '~')" in sql
    assert "xx_hash3_64(" in sql and "murmur_hash3_32(" in sql
    assert sql.endswith("FROM `ns`.`T` FOR VERSION AS OF 'wap_x' WHERE `MO_KEY` = '102026'")
    assert "FOR VERSION AS OF 42 " in fingerprint_sql("ns", "T", 42, [("A", "string")], "1=1")


def _codegen_inputs():
    pipe = SimpleNamespace(name="CCBS_MONTHLY_TONGHOP", parallelism=4, batch_size=10000, sync_mode="incremental",
                           partition_column=None, sink_database="raw_daily", mapping_rules=None)
    conn = SimpleNamespace(db_type="oracle", host="h", port=1521, database_name="db", username="u",
                           max_pool_size=10, extra={"source_sessions_per_user": "unlimited"}, slug="ccbs")
    table = SimpleNamespace(source_schema=None, source_table="CCS_*.DANHBA_DDS_{MMYYYY}",
                            sink_table="BILLING_CCS_ALL_DANHBA_DDS_TONGHOP", sync_mode="full_load",
                            field_mappings=[], where_filter=None, watermark_column=None, sink_version=1,
                            partition_column=None, reader_parallelism=None, partition_splits=None,
                            partition_lower_bound=None, partition_upper_bound=None, partition_values=None,
                            numeric_profile=None, ordinal=0, source_set={"kind": "snapshot"},
                            _source_set_readers=['SELECT 1 AS "A" FROM dual', 'SELECT 2 AS "A" FROM dual'])
    cols = {("", table.source_table): [{"name": "A", "data_type": "NUMBER(1,0)"}]}
    return pipe, conn, table, cols


def test_codegen_appends_every_reader_to_the_iceberg_target():
    from app.services.codegen import seatunnel_generator as gen

    pipe, conn, table, cols = _codegen_inputs()
    hocon = json.loads(gen.generate_seatunnel_hocon_for_tables(pipe, conn, [table],
                                                               columns_by_table=cols))
    assert [s["result_table_name"] for s in hocon["source"]] == ["src_t0_p0", "src_t0_p1"]
    # NUMBER(1) read as DECIMAL, never narrowed to BOOLEAN.
    assert all(s["decimal_type_narrowing"] is False for s in hocon["source"])
    assert len(hocon["sink"]) == 2
    # A snapshot set still appends: its branch was emptied by the publish.
    assert {k["data_save_mode"] for k in hocon["sink"]} == {"APPEND_DATA"}
    assert {k["table"] for k in hocon["sink"]} == {"BILLING_CCS_ALL_DANHBA_DDS_TONGHOP"}


def test_iceberg_target_columns_map_to_contract_families(monkeypatch):
    from pyiceberg.schema import Schema
    from pyiceberg.types import DecimalType, LongType, NestedField, StringType, TimestampType

    from app.services.source_set import planner

    schema = Schema(
        NestedField(1, "MA_TINH", StringType(), required=False),
        NestedField(2, "SO_TIEN", DecimalType(38, 18), required=False),
        NestedField(3, "ID", LongType(), required=True),
        NestedField(4, "NGAY", TimestampType(), required=False),
    )

    class _Catalog:
        def load_table(self, ident):
            assert ident == ("raw_daily", "T")
            return SimpleNamespace(schema=lambda: schema)

    monkeypatch.setattr("app.integrations.iceberg_client.get_iceberg_catalog", lambda: _Catalog())
    monkeypatch.setattr("app.services.source_set.lake_namespace", lambda: "raw_daily")
    cols = planner._iceberg_target_columns("T")
    by = {c.name: c for c in cols}
    assert (by["MA_TINH"].data_type, by["MA_TINH"].char_length) == ("varchar", None)
    assert (by["SO_TIEN"].data_type, by["SO_TIEN"].precision, by["SO_TIEN"].scale) == ("decimal", 38, 18)
    assert by["ID"].data_type == "bigint" and by["ID"].nullable is False
    assert by["NGAY"].data_type == "datetime"


def test_a_rerun_in_the_same_month_never_finalises():
    one = per.record_publish(None, {"202609": {"changed": True, "rows": 5}}, today=date(2026, 10, 22), run_id="a")
    same_day = per.record_publish(one, {"202609": {"changed": False, "rows": 5}}, today=date(2026, 10, 22), run_id="b")
    assert same_day["periods"]["202609"]["status"] == "provisional"
    due = {d.period: d for d in per.due_periods(_danhba(first_period="202609"), same_day, date(2026, 11, 2))}
    assert due["202609"].compare is True and due["202610"].reason == "new"
    next_month = per.record_publish(same_day, {"202609": {"changed": False, "rows": 5}}, today=date(2026, 11, 2), run_id="c")
    assert next_month["periods"]["202609"]["status"] == "final"


def test_edit_members_takes_in_and_leaves_out():
    from app.services.source_set.config import edit_members

    raw = _danhba(include=["HNI", "HCM", "VNP"], expected_empty=["VNP"]).model_dump()
    assert "expected_empty" not in raw
    out = edit_members(raw, exclude=["vnp", "KHD"])
    assert out["include"] == ["HNI", "HCM"] and out["exclude"] == ["KHD", "VNP"]
    back = edit_members(out, add=["KHD"])
    assert back["include"] == ["HNI", "HCM", "KHD"] and back["exclude"] == ["VNP"]
    with pytest.raises(ValueError):
        edit_members(raw, remove=["HNI", "HCM", "VNP"])  # a prefix set needs members


@pytest.mark.asyncio
async def test_a_certified_first_load_records_the_verified_counts(db_session, admin_user):
    """22/10/2026: HOADON's first load read 7,135,933 rows over four readers and
    its table run said 1,784,813 read / written; the flags took that for a lost read."""
    from app.models.connection import Connection
    from app.models.pipeline import Pipeline
    from app.models.pipeline_run import PipelineRun
    from app.models.pipeline_table import PipelineTableRun
    from orchestration.assets._iceberg_source_set import correct_table_run_rows

    conn = Connection(name="ss-rows", slug="ss-rows", db_type="oracle", host="h", port=1,
                      database_name="d", username="u", roles=["source"])
    db_session.add(conn)
    await db_session.flush()
    pipe = Pipeline(name="ss-rows", source_connection_id=conn.id, source_table="T", sink_table="T",
                    status="active", created_by=admin_user.id, pipeline_type="batch")
    db_session.add(pipe)
    await db_session.flush()
    runs = []
    for number in (1, 2):
        run = PipelineRun(pipeline_id=pipe.id, run_number=number, status="success",
                          triggered_by="manual", rows_read=1784813, rows_written=1784813)
        db_session.add(run)
        await db_session.flush()
        db_session.add(PipelineTableRun(run_id=run.id, sink_table="HOADON_TONGHOP", source_table="T",
                                        ordinal=0, status="success", rows_read=1784813, rows_written=1784813))
        runs.append(run)
    await db_session.commit()

    await correct_table_run_rows(str(runs[0].id), "hoadon_tonghop", 7135933, source_rows=7135933)
    await correct_table_run_rows(str(runs[1].id), "HOADON_TONGHOP", 7135933)

    from sqlalchemy import text

    rows = (await db_session.execute(text(
        "SELECT r.run_number, r.rows_read, r.rows_written, tr.rows_read, tr.rows_written "
        "FROM pipeline_runs r JOIN pipeline_table_runs tr ON tr.run_id = r.id "
        "WHERE r.pipeline_id = :p ORDER BY r.run_number"), {"p": pipe.id})).all()
    assert [tuple(r) for r in rows] == [
        (1, 7135933, 7135933, 7135933, 7135933),
        # No source count to stand on: the read count is left as SeaTunnel gave it.
        (2, 1784813, 7135933, 1784813, 7135933),
    ]
