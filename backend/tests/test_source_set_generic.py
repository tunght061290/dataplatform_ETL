"""Source sets beyond one customer's Oracle province copies (2026-12-03).

The feature was built for ``CCS_<PROVINCE>.DANHBA_<MMYYYY>`` on Oracle:
members were a schema prefix, periods months, a snapshot was taken once a
month. These pin what makes it general: ``{member}`` anywhere in the schema
or table name, yearly and daily periods, PostgreSQL / MySQL / SQL Server
sources, snapshots on every run, and old configurations reading the same.
"""
from __future__ import annotations

import importlib.util
from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

from app.services.source_set import contract as ct
from app.services.source_set import dialects as dl
from app.services.source_set import discovery as disc
from app.services.source_set import periods as per
from app.services.source_set.config import parse_config


def _sales(**over):
    cfg = {"kind": "snapshot", "schema": "public", "table": "sales_{member}",
           "member_column": "region", "include": ["hn", "hcm"]}
    cfg.update(over)
    return parse_config(cfg)


# ── configuration ────────────────────────────────────────────────────────

def test_member_can_sit_in_the_table_name():
    cfg = _sales()
    assert cfg.member_in == "table" and cfg.label == "public.sales_{member}"
    assert cfg.member_code("public", "sales_hn") == "hn"
    assert cfg.member_code("PUBLIC", "SALES_HN") == "HN"  # the dictionary's case
    assert cfg.member_code("other", "sales_hn") is None
    assert cfg.member_code("public", "salesxhn") is None
    assert cfg.source_name("hcm", None) == "public.sales_hcm"
    assert cfg.like_pattern("table", None, "!") == "sales!_%"


def test_member_pattern_with_text_after_it_and_a_period():
    cfg = parse_config({"kind": "periodic", "schema": "{member}_dwh", "table": "orders_{YYYYMM}",
                        "member_column": "branch", "period_column": "period", "include": ["hn"]})
    assert cfg.member_code("hn_dwh", "orders_202611", "202611") == "hn"
    assert cfg.member_code("hn_dwh_old", "orders_202611", "202611") is None
    assert cfg.like_pattern("schema", None) == "%\\_dwh"


@pytest.mark.parametrize("table, unit, period, name, value", [
    ("archive_{YYYY}", "year", "2025", "archive_2025", "2025"),
    ("orders_{YYYYMM}", "month", "202611", "orders_202611", "202611"),
    ("DANHBA_{MMYYYY}", "month", "202611", "DANHBA_112026", "112026"),
    ("evt_{YYYYMMDD}", "day", "20261202", "evt_20261202", "20261202"),
])
def test_periods_of_a_year_a_month_or_a_day(table, unit, period, name, value):
    cfg = parse_config({"kind": "periodic", "schema": "s", "table": table, "period_column": "p"})
    assert cfg.unit == unit and cfg.table_for(period) == name and cfg.period_value(period) == value


@pytest.mark.parametrize("raw, message", [
    ({"kind": "snapshot", "schema": "{member}", "table": "t_{member}", "member_column": "m", "include": ["a"]},
     "một chỗ"),
    ({"kind": "snapshot", "schemas": ["a", "b"], "table": "t_{member}", "member_column": "m"}, "cố định"),
    ({"kind": "periodic", "schema": "s", "table": "t_{YYYYMMDD}", "period_column": "p", "first_period": "202612"},
     "YYYYMMDD"),
    ({"kind": "periodic", "schema": "s", "table": "t_{YYYYMM}", "period_column": "p", "period_format": "YYYY"},
     "không khớp"),
    ({"kind": "snapshot", "schema": "s", "table": "t_{QQ}"}, "chỉ dùng"),
    ({"kind": "snapshot", "schema": "s-x", "table": "t"}, "chỉ gồm"),
])
def test_config_refuses(raw, message):
    with pytest.raises(ValueError, match=message):
        parse_config(raw)


def test_an_old_configuration_reads_as_it_loaded():
    old = {"version": 1, "kind": "snapshot", "schema_prefix": "CCS_", "table": "THUEBAO_LDS",
           "member_column": "MA_TINH", "include": ["HNI"], "expected_empty": ["HNI"], "trial_of": "X",
           "period_offset_months": -1, "window": "18:00-02:00"}
    cfg = parse_config(old)
    dumped = cfg.model_dump(exclude_none=True)
    assert dumped["schema"] == "CCS_{member}" and dumped["snapshot_every"] == "month"
    assert dumped["period_offset"] == -1
    assert not {"schema_prefix", "expected_empty", "trial_of", "period_offset_months"} & set(dumped)
    assert parse_config(dumped) == cfg


def test_a_new_set_runs_at_any_time_and_snapshots_every_run():
    cfg = _sales()
    assert cfg.window is None and all(cfg.inside_window(m) for m in (0, 600, 1439))
    assert cfg.snapshot_every == "run" and per.snapshot_due({"snapshot": {"last_loaded_on": "20261203"}},
                                                             date(2026, 12, 3), every="run")


def test_migration_125_rewrites_and_restores_stored_sets():
    path = Path(__file__).parents[1] / "alembic" / "versions" / "125_source_set_patterns.py"
    spec = importlib.util.spec_from_file_location("m125", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    old = {"kind": "periodic", "schema_prefix": "CCS_", "table": "DANHBA_{MMYYYY}", "member_column": "MA_TINH",
           "period_column": "MO_KEY", "period_format": "MMYYYY", "period_offset_months": -1,
           "include": ["HNI"], "expected_empty": [], "window": "18:00-02:00"}
    new = module._upgrade(old)
    assert new["schema"] == "CCS_{member}" and new["period_offset"] == -1 and "expected_empty" not in new
    assert parse_config(new).member_in == "schema"
    back = module._downgrade(new)
    assert back["schema_prefix"] == "CCS_" and back["period_offset_months"] == -1 and "schema" not in back


# ── periods ──────────────────────────────────────────────────────────────

def _daily(**over):
    cfg = {"kind": "periodic", "schema": "logs", "table": "evt_{YYYYMMDD}", "period_column": "day_key"}
    cfg.update(over)
    return parse_config(cfg)


def test_a_daily_set_loads_yesterday_and_confirms_it_the_next_day():
    cfg = _daily()
    due = per.due_periods(cfg, None, date(2026, 12, 3))
    assert [(d.period, d.reason) for d in due] == [("20261202", "new")]
    cycle = per.cycle_unit(cfg)
    state = per.record_publish(None, {"20261202": {"changed": True, "rows": 5}},
                               today=date(2026, 12, 3), run_id="a", cycle=cycle)
    assert per.due_periods(cfg, state, date(2026, 12, 3)) == []  # same day: nothing owed
    due = per.due_periods(cfg, state, date(2026, 12, 4))
    assert [(d.period, d.reason) for d in due] == [("20261203", "new"), ("20261202", "refresh")]
    state = per.record_publish(state, {"20261202": {"changed": False, "rows": 5}},
                               today=date(2026, 12, 4), run_id="b", cycle=cycle)
    assert state["periods"]["20261202"]["status"] == "final"


def test_a_daily_gap_is_owed_day_by_day_across_a_month_end():
    due = per.due_periods(_daily(first_period="20261129", max_periods_per_run=10), None, date(2026, 12, 2))
    assert [d.period for d in due] == ["20261201", "20261129", "20261130"]


def test_a_yearly_set_is_compared_again_each_month():
    cfg = parse_config({"kind": "periodic", "schema": "s", "table": "archive_{YYYY}", "period_column": "y"})
    assert [d.period for d in per.due_periods(cfg, None, date(2026, 1, 5))] == ["2025"]
    state = per.record_publish(None, {"2025": {"changed": True, "rows": 1}}, today=date(2026, 1, 5), run_id="a")
    assert per.due_periods(cfg, state, date(2026, 1, 20)) == []
    assert [(d.period, d.reason) for d in per.due_periods(cfg, state, date(2026, 2, 5))] == [("2025", "refresh")]


def test_a_state_written_before_the_change_is_still_read():
    state = {"periods": {"202610": {"status": "provisional", "loads": 1, "last_load_month": "202611"}},
             "snapshot": {"last_load_month": "202612"}}
    cfg = parse_config({"kind": "periodic", "schema_prefix": "CCS_", "table": "T_{MMYYYY}", "member_column": "M",
                        "period_column": "P", "include": ["A"], "first_period": "202610"})
    assert [d.period for d in per.due_periods(cfg, state, date(2026, 11, 20))] == []
    assert not per.snapshot_due(state, date(2026, 12, 3), every="month")
    assert per.snapshot_due(state, date(2026, 12, 3), every="day")
    after = per.record_publish(state, {"202610": {"changed": False, "rows": 1}}, today=date(2026, 12, 2), run_id="r")
    assert after["periods"]["202610"]["status"] == "final" and "last_load_month" not in after["periods"]["202610"]


def test_snapshot_every_day_or_month():
    state = per.record_publish(None, {}, today=date(2026, 12, 3), run_id="r", snapshot_rows=5)
    assert not per.snapshot_due(state, date(2026, 12, 3), every="day")
    assert per.snapshot_due(state, date(2026, 12, 4), every="day")
    assert not per.snapshot_due(state, date(2026, 12, 31), every="month")
    assert per.snapshot_due(state, date(2027, 1, 1), every="month")


# ── dictionaries and dialects ────────────────────────────────────────────

def test_dictionary_types_map_to_the_contract_vocabulary():
    pg = dl.postgres_column
    assert pg("a", "integer", nullable=True, column_id=1)["precision"] == 10
    assert pg("a", "numeric", nullable=True, column_id=1)["precision"] is None
    assert pg("a", "numeric(12,2)", nullable=True, column_id=1)["scale"] == 2
    assert pg("a", "character varying(50)", nullable=True, column_id=1)["base_type"] == "VARCHAR2"
    assert pg("a", "character varying", nullable=True, column_id=1)["base_type"] == "CLOB"
    assert pg("a", "timestamp with time zone", nullable=True, column_id=1)["base_type"] == "TIMESTAMP(6) WITH TIME ZONE"
    assert pg("a", "jsonb", nullable=True, column_id=1)["base_type"] == "CLOB"
    assert pg("a", "boolean", nullable=True, column_id=1)["base_type"] == "BOOLEAN"
    my = dl.mysql_column("a", "int", "int", length=None, precision=10, scale=0, nullable=True, column_id=1)
    assert (my["base_type"], my["precision"]) == ("NUMBER", 10)
    assert dl.mysql_column("a", "datetime", "datetime(6)", length=None, precision=None, scale=None,
                           nullable=True, column_id=1)["base_type"] == "TIMESTAMP(6)"
    ms = dl.sqlserver_column("a", "nvarchar", length=3000, precision=None, scale=None, nullable=True, column_id=1)
    assert ms["base_type"] == "NCLOB"  # longer than an NVARCHAR2 may hold: never cut
    assert dl.sqlserver_column("a", "bit", length=None, precision=None, scale=None,
                               nullable=True, column_id=1)["base_type"] == "BOOLEAN"


@pytest.mark.parametrize("name, canonical, rendered", [
    ("postgresql", "NUMBER(18,2)", "numeric(18,2)"),
    ("postgresql", "VARCHAR2(50)", "varchar(50)"),
    ("postgresql", "CLOB", "text"),
    ("postgresql", "TIMESTAMP(6) WITH TIME ZONE", "timestamptz"),
    ("mysql", "NUMBER(18,2)", "DECIMAL(18,2)"),
    ("mysql", "VARCHAR2(50)", "CHAR(50)"),
    ("mysql", "TIMESTAMP(6)", "DATETIME(6)"),
    ("sqlserver", "VARCHAR2(5000)", "nvarchar(max)"),
    ("sqlserver", "BOOLEAN", "bit"),
    ("sqlserver", "TIMESTAMP(7)", "datetime2(7)"),
])
def test_dialects_spell_the_contract_types(name, canonical, rendered):
    assert dl.for_db(name).render(canonical) == rendered


def test_an_unsupported_source_is_refused_by_name():
    with pytest.raises(ValueError, match="Oracle, PostgreSQL, MySQL và SQL Server"):
        dl.for_db("db2")


def test_dictionary_predicates_follow_the_pattern():
    cfg = _sales()
    values: list = []

    def bind(v):
        values.append(v)
        return "%s"

    where = disc._predicates(cfg, [None], owner_col="n.nspname", table_col="c.relname", bind=bind,
                             fold=lambda t, value=False: t.lower() if value else f"LOWER({t})", escape="!")
    assert where == "LOWER(n.nspname) IN (%s) AND (LOWER(c.relname) LIKE %s ESCAPE '!')"
    assert values == ["public", "sales!_%"]


# ── contract and readers on PostgreSQL / MySQL / SQL Server ──────────────

def _pg_members():
    pg = dl.postgres_column
    hn = [pg("id", "integer", nullable=False, column_id=1), pg("amount", "numeric(12,2)", nullable=True, column_id=2),
          pg("note", "character varying(40)", nullable=True, column_id=3),
          pg("created", "timestamp without time zone", nullable=True, column_id=4)]
    hcm = [pg("id", "bigint", nullable=False, column_id=1), pg("amount", "numeric", nullable=True, column_id=2),
           pg("note", "text", nullable=True, column_id=3), pg("paid", "boolean", nullable=True, column_id=4)]
    return {"public.sales_hn": hn, "public.sales_hcm": hcm}


def test_postgres_members_union_by_name_and_cast_every_column():
    d = dl.for_db("postgresql")
    cfg = _sales()
    c = ct.build_contract(cfg, _pg_members(), None, d)
    assert c.names == ["region", "id", "amount", "note", "created", "paid"]
    by = {col.name: col for col in c.columns}
    assert by["id"].sql_type == "NUMBER(19,0)" and by["note"].sql_type == "CLOB"
    assert by["amount"].decimal == (38, 18) and by["amount"].checked  # unconstrained numeric
    assert by["paid"].snapshot["data_type"] == "boolean"
    sql = ct.member_select(cfg, c, owner="public", table="sales_hcm", code="hcm", period=None,
                           member_columns=_pg_members()["public.sales_hcm"], table_ordinal=0, dialect=d)
    assert sql.startswith('SELECT CAST(\'hcm\' AS varchar(30)) AS "region", CAST(src."id" AS numeric(19,0)) AS "id"')
    assert "SOURCE_SET_OVERFLOW public.sales_hcm.amount DECIMAL(38,18) ' || CAST(src.\"amount\" AS text)" in sql
    assert 'CAST(NULL AS timestamp) AS "created"' in sql and 'CAST(src."paid" AS boolean) AS "paid"' in sql
    assert sql.endswith('FROM "public"."sales_hcm" src')
    other = ct.member_select(cfg, c, owner="public", table="sales_hn", code="hn", period=None,
                             member_columns=_pg_members()["public.sales_hn"], table_ordinal=0, dialect=d)
    assert 'CAST(src."amount" AS numeric(38,18)) AS "amount"' in other  # numeric(12,2) fits: no check
    assert other.count(" AS \"") == sql.count(" AS \"") == len(c.columns)


def test_mysql_refuses_a_narrowing_it_could_not_check():
    d = dl.for_db("mysql")
    cfg = _sales()
    members = {"public.sales_hn": [dl.mysql_column("amount", "decimal", "decimal(20,4)", length=None,
                                                    precision=20, scale=4, nullable=True, column_id=1)]}
    target = [ct.TargetColumn("region", "varchar", "string"),
              ct.TargetColumn("amount", "decimal", "decimal(18,2)", precision=18, scale=2)]
    with pytest.raises(ct.ContractBlocked, match="MySQL không báo lỗi"):
        ct.build_contract(cfg, members, target, d)
    c = ct.build_contract(cfg, members, None, d)  # a new target takes the widest declared type
    sql = ct.member_select(cfg, c, owner="shop", table="sales_hn", code="hn", period=None,
                           member_columns=members["public.sales_hn"], table_ordinal=0, dialect=d)
    assert sql == ("SELECT CAST('hn' AS CHAR(30)) AS `region`, CAST(src.`amount` AS DECIMAL(20,4)) AS `amount` "
                   "FROM `shop`.`sales_hn` src")


def test_sql_server_reads_with_its_own_quoting_and_checked_cast():
    d = dl.for_db("sqlserver")
    cfg = _sales()
    members = {"dbo.sales_hn": [dl.sqlserver_column("amount", "float", length=None, precision=53, scale=None,
                                                     nullable=True, column_id=1),
                                dl.sqlserver_column("at", "datetime", length=None, precision=None, scale=None,
                                                    nullable=True, column_id=2)]}
    target = [ct.TargetColumn("region", "varchar", "string"),
              ct.TargetColumn("amount", "decimal", "decimal(18,2)", precision=18, scale=2),
              ct.TargetColumn("at", "varchar", "string")]
    c = ct.build_contract(cfg, members, target, d)
    sql = ct.member_select(cfg, c, owner="dbo", table="sales_hn", code="hn", period=None,
                           member_columns=members["dbo.sales_hn"], table_ordinal=0, dialect=d)
    assert "CAST(N'hn' AS nvarchar(30)) AS [region]" in sql
    assert "THEN CAST(N'SOURCE_SET_OVERFLOW dbo.sales_hn.amount DECIMAL(18,2) ' + CONVERT(nvarchar(64), src.[amount]) AS int)" in sql
    assert "CAST(CONVERT(nvarchar(30), src.[at], 120) AS nvarchar(40)) AS [at]" in sql
    assert sql.endswith("FROM [dbo].[sales_hn] src")


def test_a_db_link_belongs_to_oracle_only():
    from app.core.exceptions import ValidationException
    from app.services.pipeline_service import _check_source_set_tables

    table = SimpleNamespace(source_set={"kind": "snapshot", "schema": "s", "table": "t", "db_link": "X"})
    with pytest.raises(ValidationException, match="Db link chỉ dùng với nguồn Oracle"):
        _check_source_set_tables(SimpleNamespace(db_type="postgresql"), [table])
    assert _check_source_set_tables(SimpleNamespace(db_type="oracle"), [table])
    with pytest.raises(ValidationException, match="hỗ trợ nguồn Oracle"):
        _check_source_set_tables(SimpleNamespace(db_type="mongodb"), [table])


# ── planner on a PostgreSQL source ───────────────────────────────────────

@pytest.mark.asyncio
async def test_planner_counts_members_the_statistics_call_empty_and_only_warns(monkeypatch):
    from app.services.source_set import planner

    members = _pg_members()
    found = [
        disc.MemberObject(owner="public", table=k.split(".")[1], period=None, code=k.split("_")[-1],
                          object_type="TABLE", status="VALID", created=None, last_ddl=None,
                          num_rows=0 if k.endswith("hn") else 500, columns=v)
        for k, v in members.items()
    ]
    counted: list = []
    monkeypatch.setattr(disc, "source_params", lambda conn: {"db_type": conn.db_type})
    monkeypatch.setattr(disc, "discover_sync", lambda params, cfg, periods: disc.Discovery(
        source_now=datetime(2026, 12, 3, 9, 0), found=found, elapsed_ms=1))

    def count(params, cfg, ms):
        counted.extend(m.table for m in ms)
        return {(m.owner, m.table): 0 for m in ms}

    monkeypatch.setattr(disc, "count_members_sync", count)

    async def no_target(name):
        return None

    table = SimpleNamespace(sink_table="SALES_ALL", source_set=_sales().model_dump(), source_set_state=None,
                            ordinal=0, id="t1", source_schema=None, source_table="x")
    plan, skip = await planner.plan_table(table, SimpleNamespace(db_type="postgresql"),
                                          now=datetime(2026, 12, 3, 9, 0), triggered_by="schedule",
                                          session_budget=4, target_columns=no_target)
    assert skip is None and counted == ["sales_hn"]
    assert any("không có dòng nào: public.sales_hn" in w for w in plan.warnings)
    sl = plan.slice("SALES_ALL", "2026-12-03")
    assert sl["scope"] == {"all": True} and sl["source_set"]["exact"] == ["hn"]
    assert all(sql.startswith("SELECT CAST('h") for sql in plan.readers)
    assert '"public"."sales_hn"' in " ".join(plan.readers)


def test_codegen_leaves_the_oracle_only_reader_option_out_for_other_sources():
    import json

    from app.services.codegen import seatunnel_generator as gen
    from tests.test_source_set import _codegen_inputs

    pipe, conn, table, cols = _codegen_inputs()
    conn.db_type, conn.port, conn.database_name = "postgresql", 5432, "shop"
    table._source_set_readers = ['SELECT 1 AS "a"', 'SELECT 2 AS "a"']
    hocon = json.loads(gen.generate_seatunnel_hocon_for_tables(pipe, conn, [table], columns_by_table=cols))
    assert [s["result_table_name"] for s in hocon["source"]] == ["src_t0_p0", "src_t0_p1"]
    assert all("decimal_type_narrowing" not in s for s in hocon["source"])
    assert all("postgresql" in s["url"] for s in hocon["source"])
