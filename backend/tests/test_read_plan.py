"""Read-strategy planning: which column, which shape, and why.

The cases here are the ones that were getting decided wrongly in production,
so each test names the failure it prevents rather than the branch it covers.
"""
from types import SimpleNamespace

import pytest

from app.services.codegen import read_plan as rp
from app.services.codegen.seatunnel_generator import (
    pick_split_strategy,
    plan_table_read,
)


def _int_col(name, **kw):
    col = {
        "name": name,
        "data_type": "NUMBER(10,0)",
        "nullable": False,
        "is_primary_key": False,
        "is_indexed": True,
        "index_health": "verified",
    }
    col.update(kw)
    return col


def _table(**kw):
    base = {
        "sync_mode": "full_load",
        "watermark_column": None,
        "numeric_profile": None,
        "field_mappings": [],
    }
    base.update(kw)
    return SimpleNamespace(**base)


def _plan(columns, **kw):
    params = {
        "columns": columns,
        "row_count": 50_000_000,
        "reader_budget": 8,
        "sync_mode": "full_load",
        "is_integer": lambda c: "NUMBER(10,0)" in (c.get("data_type") or ""),
    }
    params.update(kw)
    return rp.plan_read(**params)


# ── the bug this module exists to fix ───────────────────────────────────────

def test_widest_domain_wins_over_catalog_order():
    """A 63-value province code must not beat a subscriber id to the split.

    Both columns are indexed non-null integers, so the predecessor returned
    whichever the catalog happened to list first and a range split over 63
    values left eight readers fighting over the same few provinces.
    """
    plan = _plan([
        _int_col("PHANVUNG_ID", num_distinct=63),
        _int_col("THUEBAO_ID", num_distinct=48_000_000),
    ])
    assert plan.strategy == "range"
    assert plan.key == "THUEBAO_ID"
    # Near one distinct value per row, so equal bands of key really do hold
    # equal numbers of rows — the split is even by construction, not by hope.
    assert plan.reason == rp.REASON_UNIQUE_KEY
    assert plan.confidence == "certain"


def test_a_narrow_column_is_never_fanned_out_on_cardinality_alone():
    """63 distinct values says nothing about how the rows sit across them.

    On TINHCUOC.TUYENTHU one of those 63 provinces holds 61% of the table, so
    a fan-out built from the count alone leaves seven readers idle. Only the
    declared physical layout knows the weights, so without it the planner
    stays on one reader rather than guessing.
    """
    plan = _plan([_int_col("PHANVUNG_ID", num_distinct=63)])
    assert plan.strategy == "single"
    assert plan.reason == rp.REASON_LOW_CARDINALITY_KEY


def test_list_partitioned_table_reads_its_domain_from_the_dictionary():
    """A LIST partition has an exact domain, so nothing needs to be guessed."""
    plan = _plan(
        [_int_col("PHANVUNG_ID", is_partition_key=True, num_distinct=63)],
        partition_strategy="LIST",
        partition_count=63,
    )
    assert plan.strategy == "discrete"
    assert plan.domain == rp.AUTO_SEGMENTS_DOMAIN
    assert plan.reason == rp.REASON_NATIVE_LIST_PARTITION


def test_monthly_incremental_of_a_partitioned_table_still_fans_out():
    """The cursor rule must not strand a province-partitioned monthly load.

    One billing period is every province at once — tens of millions of rows —
    so treating `incremental` as "always one reader" serialized exactly the
    tables that most needed the parallelism.
    """
    plan = _plan(
        [
            _int_col("PHANVUNG_ID", is_partition_key=True, num_distinct=63),
            _int_col("KY_CUOC", num_distinct=40),
        ],
        sync_mode="incremental",
        watermark_column="KY_CUOC",
        partition_strategy="LIST",
        partition_count=63,
    )
    assert plan.strategy == "discrete"
    assert plan.key == "PHANVUNG_ID"


# ── guardrails that must not regress ────────────────────────────────────────

def test_composite_partition_key_is_never_flattened_into_an_in_list():
    """Two key columns cannot be expressed as one IN list without losing rows."""
    plan = _plan(
        [
            _int_col("PHANVUNG_ID", is_partition_key=True, num_distinct=63),
            _int_col("KY_CUOC", is_partition_key=True, num_distinct=40),
        ],
        partition_strategy="LIST",
        partition_count=63,
    )
    assert plan.domain != rp.AUTO_SEGMENTS_DOMAIN


def test_range_partitioned_table_does_not_claim_a_list_domain():
    plan = _plan(
        [_int_col("DAY_KEY", is_partition_key=True, num_distinct=900)],
        partition_strategy="RANGE",
        partition_count=900,
    )
    assert plan.domain is None


def test_missing_statistics_keep_the_historical_preference():
    """An un-analyzed table must behave exactly as it did before ranking."""
    plan = _plan([
        _int_col("SOME_IDX"),
        _int_col("ORDER_ID", is_primary_key=True),
    ])
    assert plan.strategy == "range"
    assert plan.key == "ORDER_ID"
    assert plan.reason == rp.REASON_UNKNOWN_CARDINALITY


def test_small_table_stays_on_one_reader():
    plan = _plan([_int_col("ID", is_primary_key=True, num_distinct=400_000)],
                 row_count=400_000)
    assert plan.strategy == "single"
    assert plan.reason == rp.REASON_SMALL_TABLE


def test_plain_incremental_keeps_the_cursor_path():
    plan = _plan(
        [_int_col("UPDATED_AT", num_distinct=9_000_000)],
        sync_mode="incremental",
        watermark_column="UPDATED_AT",
    )
    assert plan.strategy == "single"
    assert plan.reason == rp.REASON_INCREMENTAL_CURSOR


def test_operator_choice_outranks_every_inference():
    plan = _plan(
        [_int_col("PHANVUNG_ID", num_distinct=63)],
        user_key="PHANVUNG_ID",
        user_domain="1-63",
    )
    assert (plan.strategy, plan.chosen_by) == ("discrete", "user")
    assert plan.reason == rp.REASON_USER_OVERRIDE


def test_nullable_index_is_still_not_an_automatic_split_key():
    plan = _plan([_int_col("IDYEUCAU", nullable=True, num_distinct=8_000_000)])
    assert plan.strategy == "single"
    assert plan.reason == rp.REASON_NO_SAFE_KEY


def test_unusable_index_is_not_trusted_for_a_split():
    plan = _plan([
        _int_col("STALE_ID", index_health="unusable", num_distinct=9_000_000),
    ])
    assert plan.strategy == "single"


# ── the renderer's three-tuple contract ─────────────────────────────────────

def test_renderer_never_silently_switches_a_running_table_to_fan_out():
    """A suggestion is not an action.

    `discrete` means "offer this in the wizard". Applying it mid-run would
    change the reader shape of a live pipeline without the operator's domain
    declaration, so the renderer keeps the range split it already had.
    """
    strategy, key, readers = pick_split_strategy(
        _table(),
        [_int_col("PHANVUNG_ID", num_distinct=63)],
        None,
        row_count_est=50_000_000,
        sync_mode="full_load",
        db_type="oracle",
        reader_limit=8,
    )
    assert (strategy, key) == ("column", "PHANVUNG_ID")
    assert readers > 1


def test_plan_table_read_respects_projected_columns():
    """A column the pipeline does not select cannot be the split key."""
    plan = plan_table_read(
        _table(field_mappings=[{"source": "KHACHHANG_ID"}]),
        [
            _int_col("KHACHHANG_ID", num_distinct=5_000_000),
            # Wider, and would win on cardinality alone — but the pipeline
            # does not read it, so it cannot carry the split.
            _int_col("THUEBAO_ID", num_distinct=48_000_000),
        ],
        row_count_est=50_000_000,
        reader_budget=8,
    )
    assert plan.key == "KHACHHANG_ID"


@pytest.mark.parametrize("budget", [1, 0, None])
def test_a_single_reader_budget_is_honoured(budget):
    plan = _plan([_int_col("ID", is_primary_key=True, num_distinct=10 ** 7)],
                 reader_budget=budget)
    assert plan.strategy == "single"


def test_a_wide_but_repeating_key_is_offered_only_as_an_estimate():
    """Wide is not the same as even.

    18.9M subscriber ids across 4.3 billion rows averages ~228 rows each, but
    nothing guarantees they are spread that way. It still beats one reader, so
    it ships — labelled a guess rather than presented as fact.
    """
    plan = _plan(
        [_int_col("THUEBAO_ID", num_distinct=18_895_778)],
        row_count=4_305_451_919,
    )
    assert plan.strategy == "range"
    assert plan.reason == rp.REASON_HIGH_CARDINALITY_KEY
    assert plan.confidence == "estimated"


def test_a_declared_partition_layout_is_reported_as_certain():
    plan = _plan(
        [_int_col("PHANVUNG_ID", is_partition_key=True, num_distinct=63)],
        partition_strategy="LIST",
        partition_count=63,
    )
    assert plan.confidence == "certain"


def test_no_statistics_is_reported_as_unknown_not_as_a_fact():
    plan = _plan([_int_col("ORDER_ID", is_primary_key=True)])
    assert plan.confidence == "unknown"
