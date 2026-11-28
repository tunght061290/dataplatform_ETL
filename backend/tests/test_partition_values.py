"""Discrete partition-key domains (`pipeline_tables.partition_values`).

The feature exists because SeaTunnel's range splitter rewrites the operator
query as ``SELECT * FROM (<query>) WHERE col BETWEEN ? AND ?``.  A heavy view
cannot push that wrapper predicate into its UNION branches, so every slice
materializes the whole view and the run times out.  These tests pin the two
properties that make the alternative safe:

* the predicate is emitted INSIDE the source query, and ``partition_column``
  stays unset so SeaTunnel never adds its wrapper;
* one table fans out into several readers/writers on the same target, and the
  reader budget still counts every one of them.
"""
from __future__ import annotations

import json
import sqlite3
from collections import Counter
from types import SimpleNamespace
from uuid import uuid4

import pytest

from app.core.exceptions import ValidationException
from app.models.connection import Connection
from app.models.pipeline import Pipeline
from app.models.pipeline_table import PipelineTable
from app.services.codegen import partition_values as pv
from app.services.codegen.seatunnel_generator import (
    generate_seatunnel_hocon_for_tables,
    generate_seatunnel_waves,
)


def _oracle_conn(max_pool_size: int = 16) -> Connection:
    return Connection(
        name="bss",
        slug="bss",
        db_type="oracle",
        host="ora-host",
        port=1521,
        database_name="PDB_BSS",
        username="dpuser",
        encrypted_password=b"x",
        password_iv=b"x",
        ssl_enabled=False,
        conn_timeout=10,
        max_pool_size=max_pool_size,
        roles=["source"],
        last_test_status="untested",
    )


def _pipe(parallelism: int = 8) -> Pipeline:
    return Pipeline(
        name="bss_views",
        description=None,
        source_connection_id=uuid4(),
        source_schema="QLSC",
        source_table="V_CEM_BRCD_NET",
        sink_database="coe_gold_zone",
        sink_schema=None,
        sink_table="BSS_QLSC_V_CEM_BRCD_NET",
        sync_mode="full_load",
        watermark_column=None,
        field_mappings=[],
        where_filter=None,
        batch_size=5000,
        partition_column=None,
        parallelism=parallelism,
        error_handling="abort_job",
        schedule_type="manual",
        cron_expression=None,
        retry_count=0,
        retry_interval_minutes=5,
        status="draft",
        version=1,
    )


def _table(**overrides) -> PipelineTable:
    base = dict(
        source_schema="QLSC",
        source_table="V_CEM_BRCD_NET",
        sink_table="BSS_QLSC_V_CEM_BRCD_NET",
        field_mappings=[],
        where_filter=None,
        partition_column="PHANVUNG_ID",
        sync_mode="full_load",
        delete_handling="none",
        ordinal=0,
    )
    base.update(overrides)
    return PipelineTable(**base)


def _render(table: PipelineTable, values: list[str], *, parallelism: int = 8) -> dict:
    hocon = generate_seatunnel_hocon_for_tables(
        _pipe(parallelism),
        _oracle_conn(),
        [table],
        use_iceberg=False, columns_by_table=_cols(False),
        partition_values_by_table={("QLSC", "V_CEM_BRCD_NET"): values},
    )
    return json.loads(hocon)


# ─── Declaration parsing ─────────────────────────────────────────────────
def test_range_shorthand_expands_in_order() -> None:
    assert pv.parse_literal_values("1-5") == ["1", "2", "3", "4", "5"]
    assert pv.parse_literal_values("1,2,10-12") == ["1", "2", "10", "11", "12"]


def test_duplicate_values_collapse() -> None:
    assert pv.parse_literal_values("3,1,3,1-2") == ["3", "1", "2"]


@pytest.mark.parametrize(
    "raw",
    [
        "1); DROP TABLE t--",
        "1,'a'",
        "5-1",
        "",
        " , ",
    ],
)
def test_malformed_literal_domain_is_rejected(raw: str) -> None:
    with pytest.raises(ValidationException):
        pv.parse_literal_values(raw)


def test_discovery_query_must_be_a_single_select() -> None:
    assert pv.validate_discovery_query("SELECT ma_tinh FROM css.tinh")
    for bad in (
        "DELETE FROM css.tinh",
        "SELECT 1 FROM dual; DROP TABLE t",
        "SELECT 1 FROM dual -- comment",
        "UPDATE css.tinh SET x = 1",
    ):
        with pytest.raises(ValidationException):
            pv.validate_discovery_query(bad)


def test_normalize_declaration_routes_both_forms() -> None:
    assert pv.normalize_declaration("  1-3 ") == "1-3"
    assert pv.normalize_declaration("select id from t") == "select id from t"
    assert pv.normalize_declaration("   ") is None


# ─── Predicate + bucketing ───────────────────────────────────────────────
def test_single_value_bucket_uses_equality() -> None:
    """`=` is the shape the source optimizer plans best, so prefer it."""
    assert pv.build_predicate("PHANVUNG_ID", ["7"]) == "PHANVUNG_ID = 7"


def test_multi_value_bucket_uses_in_list() -> None:
    assert (
        pv.build_predicate("PHANVUNG_ID", ["1", "9"]) == "PHANVUNG_ID IN (1, 9)"
    )


def test_non_numeric_domain_is_quoted() -> None:
    assert pv.build_predicate("MA_TINH", ["HN", "HCM"]) == (
        "MA_TINH IN ('HN', 'HCM')"
    )


def test_injection_attempts_never_reach_sql() -> None:
    with pytest.raises(ValidationException):
        pv.build_predicate("COL", ["1) OR 1=1--"])
    with pytest.raises(ValidationException):
        pv.build_predicate("COL; DROP TABLE t", ["1"])


def test_buckets_deal_round_robin_and_stay_non_empty() -> None:
    buckets = pv.bucket_values([str(v) for v in range(1, 10)], 4)
    assert buckets == [["1", "5", "9"], ["2", "6"], ["3", "7"], ["4", "8"]]
    # Fewer values than readers must not produce empty readers.
    assert pv.bucket_values(["1", "2"], 8) == [["1"], ["2"]]


# ─── Codegen ─────────────────────────────────────────────────────────────
def test_discrete_domain_fans_out_without_the_split_wrapper() -> None:
    cfg = _render(_table(), [str(v) for v in range(1, 72)], parallelism=8)

    assert len(cfg["source"]) == 8
    for source in cfg["source"]:
        # The wrapper `SELECT * FROM (...) WHERE col BETWEEN ?` only appears
        # when partition_column is set. Its absence is the whole point.
        assert "partition_column" not in source
        assert source["parallelism"] == 1
        assert "PHANVUNG_ID IN (" in source["query"]
        assert source["query"].startswith("SELECT")


def test_every_reader_writes_to_the_same_physical_target() -> None:
    cfg = _render(_table(), ["1", "2", "3"], parallelism=3)

    assert len(cfg["sink"]) == 3
    assert {sink["table"] for sink in cfg["sink"]} == {
        "BSS_QLSC_V_CEM_BRCD_NET"
    }
    # Each sink drains exactly one reader.
    assert sorted(sink["source_table_name"] for sink in cfg["sink"]) == sorted(
        source["result_table_name"] for source in cfg["source"]
    )


def test_iceberg_full_load_discrete_domain_fans_out_with_append_writers() -> None:
    """Lake readers keep WHERE pushdown without racing DROP_DATA writers."""
    table = _table(reader_parallelism=3)
    cfg = json.loads(generate_seatunnel_hocon_for_tables(
        _pipe(),
        _oracle_conn(),
        [table],
        use_iceberg=True,
        columns_by_table=_cols(False),
        partition_values_by_table={
            ("QLSC", "V_CEM_BRCD_NET"): ["1", "2", "3"]
        },
    ))

    assert len(cfg["source"]) == 3
    assert len(cfg["sink"]) == 3
    assert all(sink["data_save_mode"] == "APPEND_DATA" for sink in cfg["sink"])
    assert {sink["table"] for sink in cfg["sink"]} == {
        "BSS_QLSC_V_CEM_BRCD_NET"
    }
    assert all("PHANVUNG_ID = " in source["query"] for source in cfg["source"])
    assert all("partition_column" not in source for source in cfg["source"])


def test_iceberg_single_discrete_reader_keeps_drop_data() -> None:
    table = _table(reader_parallelism=1)
    cfg = json.loads(generate_seatunnel_hocon_for_tables(
        _pipe(), _oracle_conn(), [table], use_iceberg=True,
        columns_by_table=_cols(False),
        partition_values_by_table={("QLSC", "V_CEM_BRCD_NET"): ["1"]},
    ))

    assert len(cfg["source"]) == len(cfg["sink"]) == 1
    assert "PHANVUNG_ID = 1" in cfg["source"][0]["query"]
    assert cfg["sink"][0]["data_save_mode"] == "DROP_DATA"


def test_equality_union_keeps_rows_duplicates_nulls_and_reader_budget() -> None:
    """Execute generated queries: IN and equality branches have bag semantics.

    A province's duplicate rows must survive; numeric aliases in the declared
    domain must not cause that province to be ingested twice.
    """
    conn = _oracle_conn()
    conn.extra = {"batch_discrete_query_mode": "equality_union"}
    table = _table(where_filter="TYPE = 1", reader_parallelism=3)
    cols = {("QLSC", "V_CEM_BRCD_NET"): [
        {"name": "PHANVUNG_ID", "data_type": "INTEGER", "nullable": True},
        {"name": "TYPE", "data_type": "INTEGER", "nullable": False},
    ]}
    cfg = json.loads(generate_seatunnel_hocon_for_tables(
        _pipe(), conn, [table], use_iceberg=False, columns_by_table=cols,
        partition_values_by_table={("QLSC", "V_CEM_BRCD_NET"): ["1", "01", "1.0", "2", "3", "4"]},
    ))
    assert len(cfg["source"]) == len(cfg["sink"]) == 3
    assert all(s["parallelism"] == 1 and "partition_column" not in s for s in cfg["source"])
    assert any(" UNION ALL " in s["query"] for s in cfg["source"])
    assert all(" IN (" not in s["query"] for s in cfg["source"])
    with sqlite3.connect(":memory:") as db:
        db.execute("ATTACH DATABASE ':memory:' AS QLSC")
        db.execute("CREATE TABLE QLSC.V_CEM_BRCD_NET (PHANVUNG_ID INTEGER, TYPE INTEGER)")
        db.executemany("INSERT INTO QLSC.V_CEM_BRCD_NET VALUES (?, ?)",
                       [(1, 1), (1, 1), (2, 1), (3, 1), (4, 1), (None, 1), (1, 2)])
        expected = Counter(db.execute("SELECT * FROM QLSC.V_CEM_BRCD_NET WHERE TYPE = 1"))
        actual = Counter(row for s in cfg["source"] for row in db.execute(s["query"]))
    assert actual == expected


def test_equality_union_keeps_incremental_filter_on_every_branch() -> None:
    conn = _oracle_conn()
    conn.extra = {"batch_discrete_query_mode": "equality_union"}
    table = _table(sync_mode="incremental", watermark_column="ID", where_filter="TYPE = 1")
    cfg = json.loads(generate_seatunnel_hocon_for_tables(
        _pipe(1), conn, [table], use_iceberg=False,
        partition_values_by_table={("QLSC", "V_CEM_BRCD_NET"): ["1", "2", "3"]},
    ))
    branches = cfg["source"][0]["query"].split(" UNION ALL ")
    assert len(branches) == 4  # three values plus the unknown-nullability branch
    assert all("TYPE = 1" in q and "${LAST_WATERMARK__BSS_QLSC_V_CEM_BRCD_NET}" in q for q in branches)


def test_combined_pipeline_isolates_heavy_view_without_extra_readers() -> None:
    conn = _oracle_conn()
    conn.extra = {"batch_discrete_query_mode": "equality_union",
                  "batch_isolate_discrete_tables": True}
    light = [_table(source_table=f"LIGHT_{i}", sink_table=f"LIGHT_{i}",
                    partition_column=None, reader_parallelism=1, ordinal=i)
             for i in range(2)]
    heavy = _table(reader_parallelism=8, ordinal=2)
    waves = [json.loads(w) for w in generate_seatunnel_waves(
        _pipe(1), conn, [*light, heavy], use_iceberg=False,
        columns_by_table=_cols(True),
        partition_values_by_table={("QLSC", "V_CEM_BRCD_NET"): [str(v) for v in range(1, 68)]},
    )]
    assert len(waves) == 2
    assert {s["table"] for s in waves[0]["sink"]} == {"LIGHT_0", "LIGHT_1"}
    assert {s["table"] for s in waves[1]["sink"]} == {heavy.sink_table}
    assert sum(s["parallelism"] for s in waves[0]["source"]) == 2
    assert sum(s["parallelism"] for s in waves[1]["source"]) == 8


def test_domain_smaller_than_reader_budget_uses_equality_predicates() -> None:
    cfg = _render(_table(), ["1", "2"], parallelism=8)

    assert len(cfg["source"]) == 2
    assert sorted(
        source["query"].rsplit("WHERE ", 1)[-1] for source in cfg["source"]
    ) == ["PHANVUNG_ID = 1", "PHANVUNG_ID = 2"]


def test_existing_filters_are_kept_alongside_the_partition_predicate() -> None:
    cfg = _render(_table(where_filter="STATUS = 1"), ["4"], parallelism=1)

    query = cfg["source"][0]["query"]
    assert "(STATUS = 1) AND PHANVUNG_ID = 4" in query


def test_incremental_watermark_survives_the_fan_out() -> None:
    table = _table(
        sync_mode="incremental",
        watermark_column="NGAY_CAPNHAT",
    )
    cfg = _render(table, ["1", "2"], parallelism=2)

    for source in cfg["source"]:
        assert "${LAST_WATERMARK__BSS_QLSC_V_CEM_BRCD_NET}" in source["query"]
        assert "PHANVUNG_ID = " in source["query"]


def test_fan_out_readers_count_against_the_source_session_budget() -> None:
    """Eight readers on a four-session connection must fail before submit."""
    with pytest.raises(ValidationException, match="JDBC sessions"):
        generate_seatunnel_hocon_for_tables(
            _pipe(8),
            _oracle_conn(max_pool_size=4),
            [_table()],
            use_iceberg=False,
            partition_values_by_table={
                ("QLSC", "V_CEM_BRCD_NET"): [str(v) for v in range(1, 72)]
            },
        )


def test_table_without_a_domain_keeps_the_legacy_single_reader() -> None:
    cfg = generate_seatunnel_hocon_for_tables(
        _pipe(8), _oracle_conn(), [_table(partition_column=None)],
        use_iceberg=False,
    )
    config = json.loads(cfg)
    assert len(config["source"]) == 1
    assert len(config["sink"]) == 1


# ─── Resolution ──────────────────────────────────────────────────────────
@pytest.mark.asyncio
async def test_literal_domain_resolves_without_touching_the_source() -> None:
    table = _table(partition_values="3,1,2")
    resolved = await pv.resolve_partition_values(_oracle_conn(), [table])
    # Sorted numerically so the same config renders identical HOCON.
    assert resolved[("QLSC", "V_CEM_BRCD_NET")] == ["1", "2", "3"]


@pytest.mark.asyncio
async def test_domain_without_a_partition_column_is_rejected() -> None:
    table = _table(partition_column=None, partition_values="1-5")
    with pytest.raises(ValidationException, match="cột phân vùng"):
        await pv.resolve_partition_values(_oracle_conn(), [table])


@pytest.mark.asyncio
async def test_table_without_a_declaration_is_absent_from_the_result() -> None:
    assert await pv.resolve_partition_values(_oracle_conn(), [_table()]) == {}


@pytest.mark.asyncio
async def test_discovery_query_needs_an_oracle_source() -> None:
    table = _table(partition_values="SELECT ma_tinh FROM css.tinh")
    mysql = SimpleNamespace(db_type="mysql")
    with pytest.raises(ValidationException, match="Oracle"):
        await pv.resolve_partition_values(mysql, [table])


@pytest.mark.asyncio
async def test_discovery_query_result_is_deduped_and_ordered(monkeypatch) -> None:
    monkeypatch.setattr(
        pv, "_fetch_discovery_sync", lambda params, sql: ["10", "2", "10", "1"]
    )
    monkeypatch.setattr(
        pv, "conn_params_from_connection", lambda conn: {}, raising=False
    )
    monkeypatch.setattr(
        "app.services.codegen.numeric_profile.conn_params_from_connection",
        lambda conn: {},
    )
    table = _table(partition_values="SELECT ma_tinh FROM css.tinh")
    resolved = await pv.resolve_partition_values(_oracle_conn(), [table])
    assert resolved[("QLSC", "V_CEM_BRCD_NET")] == ["1", "2", "10"]


@pytest.mark.asyncio
async def test_empty_discovery_result_fails_loudly(monkeypatch) -> None:
    """Silently falling back to one reader is the timeout we are avoiding."""
    monkeypatch.setattr(pv, "_fetch_discovery_sync", lambda params, sql: [])
    monkeypatch.setattr(
        "app.services.codegen.numeric_profile.conn_params_from_connection",
        lambda conn: {},
    )
    table = _table(partition_values="SELECT ma_tinh FROM css.tinh")
    with pytest.raises(ValidationException, match="không trả về giá trị"):
        await pv.resolve_partition_values(_oracle_conn(), [table])


# ─── Nullable partition key ──────────────────────────────────────────────
def _cols(nullable: bool) -> dict:
    return {
        ("QLSC", "V_CEM_BRCD_NET"): [
            {"name": "PHANVUNG_ID", "data_type": "NUMBER(3,0)",
             "nullable": nullable, "is_indexed": True},
        ]
    }


def _render_with_cols(values: list[str], cols: dict, parallelism: int) -> dict:
    return json.loads(
        generate_seatunnel_hocon_for_tables(
            _pipe(parallelism), _oracle_conn(), [_table()],
            use_iceberg=False, columns_by_table=cols,
            partition_values_by_table={("QLSC", "V_CEM_BRCD_NET"): values},
        )
    )


def test_nullable_key_gets_its_own_reader() -> None:
    """`IN` is false for NULL, so those rows need collecting explicitly."""
    cfg = _render_with_cols(["1", "2", "3", "4"], _cols(True), 4)

    predicates = [s["query"].rsplit("WHERE ", 1)[-1] for s in cfg["source"]]
    assert "PHANVUNG_ID IS NULL" in predicates
    # The NULL reader comes out of the same budget, never on top of it.
    assert len(cfg["source"]) == 4
    assert len(cfg["sink"]) == 4


def test_null_reader_covers_every_declared_value() -> None:
    cfg = _render_with_cols(["1", "2", "3", "4"], _cols(True), 4)
    matched = " ".join(
        s["query"] for s in cfg["source"] if "IS NULL" not in s["query"]
    )
    for value in ("1", "2", "3", "4"):
        assert value in matched


def test_non_nullable_key_spends_no_reader_on_nulls() -> None:
    cfg = _render_with_cols(["1", "2", "3", "4"], _cols(False), 4)

    assert len(cfg["source"]) == 4
    assert all("IS NULL" not in s["query"] for s in cfg["source"])


def test_uncrawled_table_covers_unknown_nullability() -> None:
    """Unknown is not evidence of NOT NULL; preserve NULL within the budget."""
    cfg = _render_with_cols(["1", "2"], {}, 2)

    assert len(cfg["source"]) == 2
    assert any("IS NULL" in s["query"] for s in cfg["source"])


# ─── Nullable key on the RANGE split path ────────────────────────────────
def _range_cols(nullable: bool) -> dict:
    return {
        ("QLSC", "V_CEM_BRCD_NET"): [
            {"name": "ID", "data_type": "NUMBER(10,0)", "nullable": nullable,
             "is_primary_key": not nullable, "is_indexed": True},
        ]
    }


def _render_range(cols: dict, readers: int) -> dict:
    table = _table(partition_column="ID", reader_parallelism=readers)
    conn = _oracle_conn()
    conn.extra = {"batch_allow_bound_discovery": True}
    return json.loads(
        generate_seatunnel_hocon_for_tables(
            _pipe(readers), conn, [table],
            use_iceberg=False, columns_by_table=cols,
        )
    )


def test_range_split_on_nullable_key_adds_a_null_reader() -> None:
    """SeaTunnel emits BETWEEN, which is false for NULL — collect those rows."""
    cfg = _render_range(_range_cols(True), 4)

    split = [s for s in cfg["source"] if s.get("partition_column")]
    nulls = [s for s in cfg["source"] if "ID IS NULL" in s["query"]]
    assert len(split) == 1 and len(nulls) == 1
    # The companion reader is funded from the budget, not added on top of it.
    assert split[0]["parallelism"] == 3
    assert sum(s["parallelism"] for s in cfg["source"]) == 4


def test_null_companion_writes_to_the_same_target() -> None:
    cfg = _render_range(_range_cols(True), 4)

    assert len(cfg["sink"]) == 2
    assert {s["table"] for s in cfg["sink"]} == {"BSS_QLSC_V_CEM_BRCD_NET"}


def test_range_split_on_not_null_key_is_unchanged() -> None:
    cfg = _render_range(_range_cols(False), 4)

    assert len(cfg["source"]) == 1
    assert cfg["source"][0]["parallelism"] == 4
    assert cfg["source"][0]["partition_column"] == "ID"


# ─── Cost-aware packing ──────────────────────────────────────────────────
def _makespan(groups: list[list[str]], costs: dict) -> float:
    return max(sum(float(costs.get(v, 0)) for v in g) for g in groups)


# Shape of the real measurement: most values cheap, a couple very expensive.
_LIVE_COSTS = {str(v): 12.0 for v in range(1, 15)}
_LIVE_COSTS.update({"3": 352.0, "10": 319.0, "5": 165.0, "12": 150.0})


def test_costs_pack_the_two_heavy_values_apart() -> None:
    """The live failure: provinces 21 and 28 landed on one reader.

    Their positions differed by exactly the bucket count, so dealing aliased
    them onto the same reader and that one bucket set the makespan.
    """
    values = [str(v) for v in range(1, 15)]

    dealt = pv.bucket_values(values, 7)
    packed = pv.bucket_values(values, 7, _LIVE_COSTS)

    assert any("3" in g and "10" in g for g in dealt), "fixture must collide"
    assert not any("3" in g and "10" in g for g in packed)


def test_packing_lowers_the_makespan() -> None:
    values = [str(v) for v in range(1, 15)]

    dealt = _makespan(pv.bucket_values(values, 7), _LIVE_COSTS)
    packed = _makespan(pv.bucket_values(values, 7, _LIVE_COSTS), _LIVE_COSTS)

    assert packed < dealt
    # Nothing can beat the single most expensive value: that is the floor.
    assert packed == 352.0


def test_every_value_is_still_read_exactly_once() -> None:
    values = [str(v) for v in range(1, 21)]
    costs = {"7": 500.0, "9": 10.0}

    packed = pv.bucket_values(values, 6, costs)
    flat = [v for g in packed for v in g]
    assert sorted(flat, key=int) == sorted(values, key=int)
    assert len(flat) == len(set(flat))


def test_unmeasured_values_are_not_treated_as_free() -> None:
    """Otherwise every unknown value piles onto the same reader."""
    values = [str(v) for v in range(1, 11)]
    costs = {"1": 100.0, "2": 100.0}

    packed = pv.bucket_values(values, 5, costs)
    unknown_per_bucket = [
        sum(1 for v in g if v not in costs) for g in packed
    ]
    assert max(unknown_per_bucket) <= 2


def test_no_costs_keeps_round_robin() -> None:
    values = [str(v) for v in range(1, 10)]

    assert pv.bucket_values(values, 4, None) == pv.bucket_values(values, 4)
    assert pv.bucket_values(values, 4, {}) == pv.bucket_values(values, 4)


def test_unusable_cost_entries_are_ignored() -> None:
    values = ["1", "2", "3", "4"]

    for junk in ({"1": "abc"}, {"1": 0}, {"1": -5}, {"1": None}):
        assert pv.bucket_values(values, 2, junk) == pv.bucket_values(values, 2)


def test_packing_never_produces_more_buckets_than_readers() -> None:
    values = [str(v) for v in range(1, 68)]
    costs = {str(v): float(v) for v in range(1, 68)}

    assert len(pv.bucket_values(values, 7, costs)) == 7
    assert len(pv.bucket_values(values, 100, costs)) == 67


def test_readers_that_cannot_shorten_the_run_are_not_spent() -> None:
    """One dominant value caps the run, so extra readers only cost sessions.

    Measured on TINHCUOC.TUYENTHU, where province 21 holds 61% of the table:
    eight readers finish no sooner than two, and Oracle's SESSIONS_PER_USER
    is a hard ceiling that a wasted reader eats into.
    """
    costs = {"21": 13_610_087.0}
    costs.update({str(v): 130_000.0 for v in range(1, 65) if v != 21})
    values = sorted(costs, key=float)

    packed = pv.bucket_values(values, 8, costs)

    assert len(packed) == 2
    assert set().union(*packed) == set(values)


def test_an_even_spread_still_uses_every_reader() -> None:
    """Trimming must only fire on skew, never on a well-balanced key."""
    costs = {str(v): 1000.0 for v in range(1, 65)}
    assert len(pv.bucket_values(sorted(costs, key=float), 8, costs)) == 8
