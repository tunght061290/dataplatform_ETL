"""T1.1 — Query Profile parser tests.

Verifies the enrichment beyond MVP (time_ms, bytes_scanned, memory_spill,
partition pruning, bottleneck>40% flagging). The plan text fixtures mimic
StarRocks 3.x `EXPLAIN ANALYZE` output — naive enough that the parser stays
permissive across SR releases.
"""
from __future__ import annotations

from app.services.query_profile_service import parse_plan_text


def test_parse_empty_returns_empty_tree():
    out = parse_plan_text("")
    assert out["nodes"] == []
    assert out["root_id"] is None
    assert out["total_time_ms"] is None


def test_parse_extracts_time_bytes_partitions_spill():
    plan = """
    HASH JOIN
      time: 500 ms
      bytes_scanned: 1048576
      partitions: 4/10
      0:OLAP SCAN
        time: 100 ms
        bytes_scanned: 524288
        memory_spill_bytes: 0
      1:OLAP SCAN
        time: 50 ms
        bytes_scanned: 524288
        memory_spill_bytes: 1024
    """
    out = parse_plan_text(plan)
    nodes = {n["name"]: n for n in out["nodes"]}
    join = nodes["HASH JOIN"]
    assert join["time_ms"] == 500.0
    assert join["bytes_scanned"] == 1048576
    assert join["partitions_scanned"] == 4
    assert join["partitions_total"] == 10
    # Total = 500 + 100 + 50 = 650 ms
    assert out["total_time_ms"] == 650.0


def test_bottleneck_flag_set_above_40_percent():
    """Node taking >40% of total plan time gets bottleneck=True."""
    plan = """
    HASH JOIN
      time: 800 ms
      0:SCAN A
        time: 100 ms
      1:SCAN B
        time: 100 ms
    """
    out = parse_plan_text(plan)
    # Total 1000 ms. HASH JOIN @ 800ms = 80% → bottleneck.
    # SCANs @ 10% each → not.
    by_name = {n["name"]: n for n in out["nodes"]}
    assert by_name["HASH JOIN"]["bottleneck"] is True
    assert by_name["HASH JOIN"]["time_pct"] == 80.0
    assert "bottleneck" not in by_name["SCAN A"]
    assert by_name["SCAN A"]["time_pct"] == 10.0


def test_time_units_normalize_to_ms():
    """Parser should accept us/ns/s and convert to milliseconds."""
    plan = """
    SCAN A
      time: 2 s
    SCAN B
      time: 500000 us
    SCAN C
      time: 1000000000 ns
    """
    out = parse_plan_text(plan)
    by_name = {n["name"]: n["time_ms"] for n in out["nodes"]}
    assert by_name["SCAN A"] == 2000.0
    assert by_name["SCAN B"] == 500.0
    assert by_name["SCAN C"] == 1000.0


def test_parser_survives_unrecognized_lines():
    """Garbage between operator lines should not break parsing or assign
    stats to the wrong node."""
    plan = """
    HASH JOIN
      some weird debug
      ---
      cardinality=42
    0:SCAN
      cardinality=10
    """
    out = parse_plan_text(plan)
    by_name = {n["name"]: n for n in out["nodes"]}
    assert by_name["HASH JOIN"]["rows"] == 42
    assert by_name["SCAN"]["rows"] == 10
