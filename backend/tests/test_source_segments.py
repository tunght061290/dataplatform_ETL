"""Physical segments: decoding them, packing them, and turning them into SQL.

Numbers in these tests come from TINHCUOC on the live BSS source, so a
regression here is measurable rather than theoretical.
"""
import pytest

from app.services.codegen import source_segments as ss


def seg(*pairs, rows=None, label="s"):
    return ss.Segment(keys=tuple(pairs), rows=rows, label=label)


# ── predicates ──────────────────────────────────────────────────────────────

def test_mixed_depth_groups_are_parenthesised_at_both_levels():
    """`existing AND a OR b` binds as `(existing AND a) OR b`.

    This predicate is AND-ed into a larger WHERE, so an unbracketed OR does
    not fail — it reads a different set of rows and the run still reports
    success. Caught on the first real BSS plan.
    """
    predicate = ss.predicate_for([
        seg(("PHANVUNG_ID", "3"), rows=10, label="a"),
        seg(("PHANVUNG_ID", "21"), ("KYHOADON", "20200101"), rows=10, label="b"),
    ])
    assert predicate.startswith("(") and predicate.endswith(")")
    assert " OR (" in predicate
    inner = predicate[1:-1]
    for part in inner.split(" OR "):
        assert part.startswith("(") and part.endswith(")")


def test_segments_sharing_a_parent_collapse_into_one_in_list():
    predicate = ss.predicate_for([
        seg(("PHANVUNG_ID", "21"), ("KYHOADON", "20200201"), label="b"),
        seg(("PHANVUNG_ID", "21"), ("KYHOADON", "20200101"), label="a"),
    ])
    assert predicate == "(PHANVUNG_ID = 21 AND KYHOADON IN (20200101, 20200201))"


def test_single_value_uses_equality_not_a_one_element_in():
    assert ss.predicate_for([seg(("PHANVUNG_ID", "21"))]) == "(PHANVUNG_ID = 21)"


def test_text_values_are_quoted_and_escaped():
    predicate = ss.predicate_for([seg(("REGION", "mi'en"))])
    assert predicate == "(REGION = 'mi''en')"


def test_a_column_name_that_is_not_an_identifier_is_refused():
    with pytest.raises(ValueError):
        ss.predicate_for([seg(("PHANVUNG_ID; DROP TABLE T --", "1"))])


# ── decoding bounds ─────────────────────────────────────────────────────────

@pytest.mark.parametrize("raw,expected", [
    ("21", "21"),
    ("'202401'", "'202401'"),
    (" 20200101 ", "20200101"),
    ("21.0", "21.0"),
])
def test_list_bounds_decode_to_canonical_literals(raw, expected):
    assert ss._decode_list_value(raw) == expected


@pytest.mark.parametrize("raw", ["DEFAULT", "MAXVALUE", "NULL", "", None])
def test_open_ended_bounds_are_rejected(raw):
    """A DEFAULT partition has no finite bound, so no IN list can cover it.

    Treating it as a value would build a fan-out that silently skips every row
    that fell through to the default.
    """
    assert ss._decode_list_value(raw) is None


# ── packing ─────────────────────────────────────────────────────────────────

def test_heavy_partition_split_by_month_beats_splitting_by_province():
    """The measured TUYENTHU case: province 21 is 61% of the table.

    As whole provinces the run cannot beat 13.6M rows. Cut into the monthly
    subpartitions Oracle already maintains, the slowest reader drops to under
    3M — the difference between a fan-out that helps and one that does not.
    """
    others = [seg(("PHANVUNG_ID", str(p)), rows=136_000, label=f"p{p}")
              for p in range(1, 65) if p != 21]
    months = [seg(("PHANVUNG_ID", "21"), ("KYHOADON", f"2020{m:02d}01"),
                  rows=158_000, label=f"h{m}") for m in range(1, 87)]

    by_province = ss.pack(
        others + [seg(("PHANVUNG_ID", "21"), rows=13_610_000, label="p21")], 8,
    )
    by_month = ss.pack(others + months, 8)

    worst_province = max(sum(s.weight for s in g) for g in by_province)
    worst_month = max(sum(s.weight for s in g) for g in by_month)
    assert worst_province > 13_000_000
    assert worst_month < 3_500_000


def test_readers_that_cannot_shorten_the_run_are_dropped():
    """One indivisible segment caps the makespan; extra readers only cost
    sessions, and SESSIONS_PER_USER is a hard ceiling on the source."""
    segments = [seg(("P", "21"), rows=13_610_087, label="p21")] + [
        seg(("P", str(p)), rows=130_000, label=f"p{p}") for p in range(1, 65)
    ]
    assert len(ss.pack(segments, 8)) == 2


def test_an_even_spread_uses_every_reader():
    segments = [seg(("P", str(p)), rows=1000, label=f"p{p}") for p in range(1, 65)]
    assert len(ss.pack(segments, 8)) == 8


def test_unmeasured_segments_are_not_treated_as_free():
    """Otherwise every un-analyzed partition lands on the same reader."""
    segments = [seg(("P", "1"), rows=100, label="a"), seg(("P", "2"), rows=100, label="b")]
    segments += [seg(("P", str(p)), rows=None, label=f"u{p}") for p in range(3, 13)]
    packed = ss.pack(segments, 5)
    unknown_per_group = [sum(1 for s in g if s.rows is None) for g in packed]
    assert max(unknown_per_group) <= 3


def test_packing_covers_every_segment_exactly_once():
    segments = [seg(("P", str(p)), rows=p * 100, label=f"p{p}") for p in range(1, 40)]
    packed = ss.pack(segments, 7)
    labels = [s.label for g in packed for s in g]
    assert sorted(labels) == sorted(s.label for s in segments)
    assert len(labels) == len(set(labels))


def test_no_segments_means_no_groups():
    assert ss.pack([], 8) == []


# ── source support ──────────────────────────────────────────────────────────

def test_known_sources_are_registered():
    assert ss.supports("oracle")
    assert not ss.supports("postgresql")
    assert not ss.supports("mysql")
    assert not ss.supports("singlestore")
