"""One period, source and target side by side: rows and per-column measures.

A measure is computed the same way on both sides, so a value one engine
cannot hold does not read as a difference:

* text — non-empty after TRIM (Oracle stores '' as NULL; a whitespace-only
  value compares equal to '' in SingleStore);
* date — on or after 1000-01-01 on both sides (an Oracle year 0007 becomes
  NULL in SingleStore and stays 0007 in Iceberg);
* number — non-null, plus the sum when the target keeps the value exactly
  (an integer or decimal column, not a column the business accepted rounded,
  not a bare NUMBER narrowed below the standard scale). Sums are compared to
  within 0.0001.

Columns of other types (LOB, RAW, LONG) and columns the target lacks are not
measured; the latter are listed.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from typing import Any, Optional

TEXT_SOURCE = {"VARCHAR2", "NVARCHAR2", "CHAR", "NCHAR", "VARCHAR"}
DATE_SOURCE_PREFIX = ("DATE", "TIMESTAMP")
NUMBER_SOURCE = {"NUMBER", "INTEGER", "FLOAT", "BINARY_FLOAT", "BINARY_DOUBLE"}
EXACT_TARGET = {"decimal", "int", "bigint", "smallint", "tinyint", "mediumint", "integer"}
TEXT_TARGET = {"varchar", "char", "text", "longtext", "mediumtext", "tinytext", "string"}
STANDARD_SCALE = 18
SUM_TOLERANCE = Decimal("0.0001")
_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$#]{0,127}$")


@dataclass(frozen=True)
class SourceColumn:
    name: str
    data_type: str
    precision: Optional[int]
    scale: Optional[int]


@dataclass(frozen=True)
class TargetColumn:
    name: str
    data_type: str
    scale: Optional[int]


@dataclass
class Plan:
    columns: list[str]
    sums: list[str]
    missing_in_target: list[str]
    skipped_types: list[str]
    source_sql: str = ""
    target_sql: str = ""
    labels: list[tuple[str, str]] = field(default_factory=list)  # (column, measure) per value after rows


def _ident_ok(name: str) -> bool:
    return bool(_NAME_RE.match(name or ""))


def _rounded_columns(numeric_profile: Optional[dict]) -> set[str]:
    cols = (numeric_profile or {}).get("columns") or {}
    return {str(k).upper() for k, v in cols.items() if isinstance(v, dict) and v.get("rounding_accepted")}


def _sum_exact(src: SourceColumn, tgt: TargetColumn, rounded: set[str]) -> bool:
    if src.name.upper() in rounded or tgt.data_type not in EXACT_TARGET:
        return False
    if src.data_type not in {"NUMBER", "INTEGER"}:
        return False
    target_scale = int(tgt.scale or 0)
    if src.precision is None and src.scale is None:
        # Bare NUMBER: exact only once the target holds the standard scale.
        return target_scale >= STANDARD_SCALE
    return target_scale >= int(src.scale or 0)


def build_plan(
    source_cols: list[SourceColumn],
    target_cols: list[TargetColumn],
    *,
    source_table: str,
    target_table: str,
    where_source: str,
    where_target: str,
    numeric_profile: Optional[dict] = None,
    with_sums: bool = True,
    skip: tuple[str, ...] = (),
) -> Plan:
    """Two single-row queries measuring the same columns the same way."""
    targets = {c.name.upper(): c for c in target_cols}
    rounded = _rounded_columns(numeric_profile)
    skip_upper = {s.upper() for s in skip}
    plan = Plan(columns=[], sums=[], missing_in_target=[], skipped_types=[])
    src_exprs, tgt_exprs = ["COUNT(*)"], ["COUNT(*)"]
    for col in source_cols:
        name = col.name
        if name.upper() in skip_upper:
            continue
        dtype = col.data_type.upper()
        measurable = dtype in TEXT_SOURCE or dtype in NUMBER_SOURCE or dtype.startswith(DATE_SOURCE_PREFIX)
        if not _ident_ok(name) or not measurable:
            plan.skipped_types.append(name)
            continue
        tgt = targets.get(name.upper())
        if tgt is None:
            plan.missing_in_target.append(name)
            continue
        q_src, q_tgt = f'"{name}"', f"`{tgt.name}`"
        if dtype in TEXT_SOURCE:
            src_exprs.append(f"COUNT(CASE WHEN TRIM({q_src}) IS NOT NULL THEN 1 END)")
            if tgt.data_type in TEXT_TARGET:
                tgt_exprs.append(f"SUM(CASE WHEN TRIM({q_tgt}) <> '' THEN 1 ELSE 0 END)")
            else:
                tgt_exprs.append(f"COUNT({q_tgt})")
        elif dtype.startswith(DATE_SOURCE_PREFIX):
            src_exprs.append(f"COUNT(CASE WHEN {q_src} >= DATE '1000-01-01' THEN 1 END)")
            # Same bound on the target: SingleStore turns year 0007 into NULL, Iceberg keeps it.
            tgt_exprs.append(f"COUNT(CASE WHEN {q_tgt} >= '1000-01-01' THEN 1 END)")
        else:
            src_exprs.append(f"COUNT({q_src})")
            tgt_exprs.append(f"COUNT({q_tgt})")
        plan.columns.append(name)
        plan.labels.append((name, "count"))
    if with_sums:
        for col in source_cols:
            if col.name not in plan.columns:
                continue
            tgt = targets[col.name.upper()]
            if col.data_type.upper() in NUMBER_SOURCE and _sum_exact(col, tgt, rounded):
                src_exprs.append(f"""TO_CHAR(SUM("{col.name}"), 'TM9')""")
                tgt_exprs.append(f"CAST(SUM(`{tgt.name}`) AS CHAR)")
                plan.sums.append(col.name)
                plan.labels.append((col.name, "sum"))
    plan.source_sql = f"SELECT {', '.join(src_exprs)} FROM {source_table} WHERE {where_source}"
    plan.target_sql = f"SELECT {', '.join(tgt_exprs)} FROM {target_table} WHERE {where_target}"
    return plan


def _as_decimal(value: Any) -> Optional[Decimal]:
    if value is None or value == "":
        return None
    try:
        return Decimal(str(value).strip())
    except (InvalidOperation, ValueError):
        return None


def compare(plan: Plan, source_row: list, target_row: list) -> dict[str, Any]:
    """Rows and the measures that differ."""
    rows_src, rows_tgt = int(source_row[0] or 0), int(target_row[0] or 0)
    diff: list[dict[str, Any]] = []
    for (column, measure), a, b in zip(plan.labels, source_row[1:], target_row[1:]):
        if measure == "count":
            if int(a or 0) != int(b or 0):
                diff.append({"column": column, "measure": measure, "source": int(a or 0), "target": int(b or 0)})
        else:
            da, db = _as_decimal(a), _as_decimal(b)
            same = (da is None and db is None) or (
                da is not None and db is not None and abs(da - db) <= SUM_TOLERANCE
            )
            if not same:
                diff.append({"column": column, "measure": measure, "source": str(a), "target": str(b)})
    return {"rows_source": rows_src, "rows_target": rows_tgt, "diff": diff,
            "match": rows_src == rows_tgt and not diff}
