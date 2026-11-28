"""A range reload of a filtered table deletes `window AND filter`, never more.

Before: the lake's staging-branch delete removed the whole window, while the
run re-read only `window AND where_filter` from the source — every row of the
window outside the filter (loaded earlier under another filter, or by another
pipeline into the same target) was lost on publish. The filter now travels in
the plan and is translated into the delete filter (PyIceberg) and the count
predicate (StarRocks) exactly, NULLs included: SQL keeps a row only when its
WHERE is TRUE, so a NULL compared to anything is not read and must not be
deleted.
"""
from __future__ import annotations

import pyarrow as pa
import pytest
from pyiceberg.expressions.visitors import bind, expression_evaluator
from pyiceberg.io.pyarrow import expression_to_pyarrow, schema_to_pyarrow
from pyiceberg.schema import Schema
from pyiceberg.types import DecimalType, LongType, NestedField, StringType

from orchestration.assets import _iceberg_range as ir
from orchestration.assets._range_replace import RangeReplaceError, parse_plan
from app.services.pipeline_run_service import _range_scope_filter

SCHEMA = Schema(
    NestedField(1, "DAY_KEY", LongType(), required=False),
    NestedField(2, "REGION", StringType(), required=False),
    NestedField(3, "SUB_PART_KEY", LongType(), required=False),
    NestedField(4, "AMOUNT", DecimalType(18, 2), required=False),
)

ROWS = [
    {"DAY_KEY": 20261108, "REGION": "HN", "SUB_PART_KEY": 1, "AMOUNT": None},
    {"DAY_KEY": 20261108, "REGION": "HCM", "SUB_PART_KEY": 2, "AMOUNT": None},
    {"DAY_KEY": 20261108, "REGION": None, "SUB_PART_KEY": 3, "AMOUNT": None},
    {"DAY_KEY": 20261108, "REGION": "DN", "SUB_PART_KEY": None, "AMOUNT": None},
    {"DAY_KEY": 20261107, "REGION": "HN", "SUB_PART_KEY": 1, "AMOUNT": None},
]


def _slice(scope_filter: str = "", lo="20261108", hi="20261108"):
    plan = {"slices": [{
        "table_name": "BI_T", "watermark_column": "DAY_KEY", "lo": lo, "hi": hi,
        "scope_filter": scope_filter,
    }]}
    import json
    return parse_plan(json.dumps(plan))[0]


def _deleted_by_rows(expr) -> list[int]:
    """Indices of ROWS the expression selects, by PyIceberg's row evaluator."""
    from pyiceberg.typedef import Record

    evaluate = expression_evaluator(SCHEMA, expr, case_sensitive=False)
    out = []
    for i, r in enumerate(ROWS):
        rec = Record(r["DAY_KEY"], r["REGION"], r["SUB_PART_KEY"], r["AMOUNT"])
        if evaluate(rec):
            out.append(i)
    return out


def _deleted_by_arrow(expr) -> list[int]:
    """Indices of ROWS the expression selects, by the PyArrow filter a delete applies."""
    table = pa.Table.from_pylist(
        [{**r, "AMOUNT": None} for r in ROWS], schema=schema_to_pyarrow(SCHEMA)
    ).append_column("_i", pa.array(range(len(ROWS))))
    bound = bind(SCHEMA, expr, case_sensitive=False)
    return table.filter(expression_to_pyarrow(bound))["_i"].to_pylist()


@pytest.mark.parametrize("evaluator", [_deleted_by_rows, _deleted_by_arrow])
@pytest.mark.parametrize("where,expected", [
    ("", [0, 1, 2, 3]),                                   # no filter: the whole day
    ("REGION = 'HN'", [0]),
    ("REGION <> 'HN'", [1, 3]),                           # NULL region not read → kept
    ("NOT (REGION = 'HN')", [1, 3]),
    ("REGION IN ('HN', 'DN')", [0, 3]),
    ("REGION NOT IN ('HN')", [1, 3]),
    ("SUB_PART_KEY BETWEEN 1 AND 2", [0, 1]),
    ("NOT (SUB_PART_KEY BETWEEN 1 AND 2)", [2]),          # NULL key is neither
    ("SUB_PART_KEY IS NULL", [3]),
    ("SUB_PART_KEY IS NOT NULL AND REGION <> 'HCM'", [0]),
    ("1 < SUB_PART_KEY", [1, 2]),                         # literal on the left
    ("SUB_PART_KEY >= -1 AND SUB_PART_KEY <= 2", [0, 1]),
])
def test_delete_selects_exactly_what_the_filtered_read_reloads(evaluator, where, expected):
    expr = ir.iceberg_filter(_slice(where), SCHEMA)
    assert evaluator(expr) == expected


def test_starrocks_count_predicate_covers_the_same_rows():
    pred = ir.starrocks_predicate(_slice("REGION <> 'HN' AND SUB_PART_KEY IN (1, 2)"), SCHEMA)
    assert pred == (
        "(`DAY_KEY` = 20261108) AND ((`REGION` <> 'HN') AND (`SUB_PART_KEY` IN (1, 2)))"
    )


def test_column_names_resolve_case_insensitively_to_the_target():
    pred = ir.starrocks_predicate(_slice("region = 'HN'"), SCHEMA)
    assert pred.endswith("(`REGION` = 'HN')")


@pytest.mark.parametrize("where", [
    "NOT_A_COLUMN = 1",                 # target lacks the column
    "AMOUNT = 1.234",                   # more decimals than the column holds
    "SUB_PART_KEY = 'x'",               # not a number
])
def test_a_filter_that_cannot_be_spelled_exactly_is_refused(where):
    with pytest.raises(ir.RangeTypeError):
        ir.iceberg_filter(_slice(where), SCHEMA)


def test_the_plan_refuses_a_filter_outside_the_allowed_grammar():
    with pytest.raises(RangeReplaceError):
        _slice("REGION = 'HN' OR 1 = 1")


class _Table:
    def __init__(self, where_filter, field_mappings=None):
        self.where_filter = where_filter
        self.field_mappings = field_mappings or []
        self.sink_table = "BI_T"


def test_plan_filter_follows_renamed_columns_to_the_target():
    t = _Table("REGION_CODE = 'HN' AND PART > 3",
               [{"source": "REGION_CODE", "sink": "REGION"}, {"source": "PART", "sink": "PART"}])
    assert _range_scope_filter(t) == "REGION = 'HN' AND PART > 3"


def test_a_table_without_filter_has_no_scope():
    assert _range_scope_filter(_Table("")) is None
    assert _range_scope_filter(_Table(None)) is None


@pytest.mark.parametrize("where", [
    "", "REGION = 'HN'", "REGION <> 'HN'", "NOT (REGION = 'HN')", "REGION NOT IN ('HN')",
    "NOT (SUB_PART_KEY BETWEEN 1 AND 2)", "SUB_PART_KEY IS NULL",
    "SUB_PART_KEY IS NOT NULL AND REGION <> 'HCM'",
])
def test_rows_the_delete_keeps_are_exactly_the_rest(where):
    """The bounded delete keeps rows through PyIceberg's complementary filter;
    together with the delete it must partition the file, nothing lost twice."""
    from pyiceberg.io.pyarrow import _expression_to_complementary_pyarrow

    expr = ir.iceberg_filter(_slice(where), SCHEMA)
    table = pa.Table.from_pylist(
        [{**r, "AMOUNT": None} for r in ROWS], schema=schema_to_pyarrow(SCHEMA)
    ).append_column("_i", pa.array(range(len(ROWS))))
    bound = bind(SCHEMA, expr, case_sensitive=False)
    kept = set(table.filter(_expression_to_complementary_pyarrow(bound, SCHEMA))["_i"].to_pylist())
    deleted = set(_deleted_by_arrow(expr))
    assert kept.isdisjoint(deleted)
    assert kept | deleted == set(range(len(ROWS)))
