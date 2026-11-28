"""Tests for app.services.mapping_rules pure functions (D-038 Phase 3.7b)."""
from app.services.mapping_rules import apply_mapping_rules, preview_mapping


# ---------- apply_mapping_rules ----------------------------------------------

def test_empty_rules_returns_source_unchanged():
    assert apply_mapping_rules("orders", []) == "orders"
    assert apply_mapping_rules("orders", None) == "orders"


def test_strip_prefix_match():
    assert apply_mapping_rules("tbl_orders", [{"kind": "strip_prefix", "value": "tbl_"}]) == "orders"


def test_strip_prefix_no_match_unchanged():
    assert apply_mapping_rules("orders", [{"kind": "strip_prefix", "value": "tbl_"}]) == "orders"


def test_strip_prefix_empty_value_unchanged():
    assert apply_mapping_rules("orders", [{"kind": "strip_prefix", "value": ""}]) == "orders"


def test_add_suffix():
    assert apply_mapping_rules("orders", [{"kind": "add_suffix", "value": "_raw"}]) == "orders_raw"


def test_lowercase():
    assert apply_mapping_rules("ORDERS_X", [{"kind": "lowercase"}]) == "orders_x"


def test_replace_regex_basic():
    rules = [{"kind": "replace_regex", "pattern": r"^old_", "replacement": "new_"}]
    assert apply_mapping_rules("old_orders", rules) == "new_orders"


def test_replace_regex_invalid_pattern_ignored():
    # Unbalanced bracket: must not crash, must return source unchanged
    rules = [{"kind": "replace_regex", "pattern": "[unclosed", "replacement": ""}]
    assert apply_mapping_rules("orders", rules) == "orders"


def test_chained_rules_order_matters():
    rules = [
        {"kind": "strip_prefix", "value": "tbl_"},
        {"kind": "lowercase"},
        {"kind": "add_suffix", "value": "_raw"},
    ]
    assert apply_mapping_rules("tbl_Orders", rules) == "orders_raw"


def test_unknown_kind_ignored():
    rules = [{"kind": "no_such_rule", "value": "x"}, {"kind": "add_suffix", "value": "_y"}]
    assert apply_mapping_rules("orders", rules) == "orders_y"


def test_malformed_rule_ignored():
    rules: list = ["not a dict", None, {"kind": "lowercase"}]
    assert apply_mapping_rules("ORDERS", rules) == "orders"


def test_multiple_strip_prefix_each_applies_if_matches():
    # strip_prefix is applied in order — first strips, second checks new prefix
    rules = [
        {"kind": "strip_prefix", "value": "raw_"},
        {"kind": "strip_prefix", "value": "tbl_"},
    ]
    assert apply_mapping_rules("raw_tbl_orders", rules) == "orders"


def test_empty_source_returns_empty():
    assert apply_mapping_rules("", [{"kind": "lowercase"}]) == ""


# ---------- preview_mapping --------------------------------------------------

def test_preview_returns_pairs_in_order():
    out = preview_mapping(["a_orders", "a_users"], [{"kind": "strip_prefix", "value": "a_"}])
    assert out == [
        {"source": "a_orders", "sink": "orders"},
        {"source": "a_users", "sink": "users"},
    ]


def test_preview_respects_max_rows():
    sources = [f"t{i}" for i in range(20)]
    out = preview_mapping(sources, [], max_rows=5)
    assert len(out) == 5
    assert out[0] == {"source": "t0", "sink": "t0"}


def test_preview_skips_invalid_entries():
    sources = ["a", "", None, "b"]  # type: ignore[list-item]
    out = preview_mapping(sources, [])  # type: ignore[arg-type]
    assert out == [{"source": "a", "sink": "a"}, {"source": "b", "sink": "b"}]
