"""Decide how one table is read in parallel, and say why.

The batch reader has three shapes and they are not interchangeable:

``single``
    One query, one connection. Correct for everything; slow for a large table.

``range``
    SeaTunnel's ``FixedChunkSplitter`` wraps the operator query and hands each
    reader ``key BETWEEN ? AND ?``. Cheap and exact, but it assumes the key is
    spread evenly: the job finishes when the fattest chunk finishes, so a key
    with 63 distinct values cut into 8 ranges is 8 readers doing wildly
    different amounts of work.

``discrete``
    N separate queries, each carrying its own ``key IN (...)`` inside the
    query body rather than around it. This is what a partitioned source wants
    — the predicate prunes partitions, and buckets can be packed by measured
    cost instead of by arithmetic.

Picking between them is a data question, not a type question, which is why the
earlier rule set kept getting it wrong: it could see that a column was an
indexed integer but not how many distinct values it held, so it took the first
eligible column in catalog order. On a billing table that is as likely to be
``PHANVUNG_ID`` (63 provinces, heavily skewed) as the subscriber id.

Two facts fix that, both already in the optimizer's dictionary and neither
requiring a scan of the business table:

* ``num_distinct`` per column — separates a key that spreads readers from one
  that piles them up.
* the table's partition strategy — a LIST-partitioned table can have its exact
  domain read from the dictionary (``oracle:list``), so the fan-out needs no
  discovery query and stays correct as partitions are added.

Every decision returns the evidence that produced it. The wizard shows that
sentence to the operator, and an operator override is recorded as such, so a
later reader can tell a deliberate choice from a default.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Optional

# Below this a split costs more than it saves: MIN/MAX plus split coordination
# outweighs the parallel read. Airbyte/Fivetran sit near the same threshold and
# Spark's own guidance starts at 1M; 500K is the looser end of that band.
MIN_ROWS_TO_SPLIT = 500_000

# A discrete domain is a partition key — province, region, billing cycle. Above
# this it is an identifier and belongs in a range split; the generated HOCON
# would also be unreadable. Mirrors partition_values.MAX_PARTITION_VALUES.
MAX_DISCRETE_VALUES = 512

# A range split needs enough distinct values that each reader gets its own
# band. At fewer than this many values per reader the chunks collapse onto
# the same few keys and the readers serialize behind each other.
MIN_DISTINCT_PER_READER = 10

# Mirrors partition_values.AUTO_SEGMENTS_DOMAIN. Declared here too so the
# planner stays free of codegen imports.
AUTO_SEGMENTS_DOMAIN = "auto:segments"


@dataclass(frozen=True)
class ReadPlan:
    """How one table will be read, plus the evidence for it."""

    strategy: str                      # 'single' | 'range' | 'discrete'
    key: Optional[str] = None          # split column, None for 'single'
    readers: int = 1
    domain: Optional[str] = None       # discrete only: 'auto:segments' or literals
    reason: str = ""                   # stable code, translated in the UI
    chosen_by: str = "auto"            # 'auto' | 'user'
    # How much the plan is worth trusting, which the operator sees:
    #   certain   — the source declared it (partitions) or the key is unique,
    #               so the split is even by construction
    #   estimated — the key is plausible but its spread is unproven
    #   unknown   — no statistics; kept deliberately conservative
    confidence: str = "estimated"
    evidence: dict[str, Any] = field(default_factory=dict)

    def describe(self) -> str:
        """One line for logs. The UI builds its own from `reason`."""
        if self.strategy == "single":
            return f"1 luồng ({self.reason})"
        if self.strategy == "range":
            return f"{self.readers} luồng, chia dải theo {self.key} ({self.reason})"
        return f"{self.readers} luồng, chia rời rạc theo {self.key} ({self.reason})"


# ── reason codes ────────────────────────────────────────────────────────────
# Stable identifiers, not prose: the UI translates them and tests assert on
# them. Changing a string here changes a user-visible label.
REASON_USER_OVERRIDE = "user_override"
REASON_SMALL_TABLE = "small_table"
REASON_SINGLE_READER_BUDGET = "single_reader_budget"
REASON_NATIVE_LIST_PARTITION = "native_list_partition"
REASON_WATERMARK_PARTITION_PRUNE = "watermark_partition_prune"
REASON_INCREMENTAL_CURSOR = "incremental_cursor"
REASON_HIGH_CARDINALITY_KEY = "high_cardinality_key"
REASON_UNIQUE_KEY = "unique_key"
REASON_LOW_CARDINALITY_KEY = "low_cardinality_key"
REASON_NO_SAFE_KEY = "no_safe_key"
REASON_UNKNOWN_CARDINALITY = "unknown_cardinality"


def _distinct_count(col: dict) -> Optional[int]:
    """`num_distinct` as a positive int, or None when never collected.

    None and 0 mean different things. A table whose statistics have never been
    gathered reports nothing; treating that as zero would rule out every key.
    """
    raw = col.get("num_distinct")
    if raw is None:
        return None
    try:
        value = int(raw)
    except (TypeError, ValueError):
        return None
    return value if value > 0 else None


def _column_by_name(columns: list[dict], name: Optional[str]) -> Optional[dict]:
    if not name:
        return None
    wanted = str(name).strip().strip('"').casefold()
    for col in columns:
        if str(col.get("name") or "").strip().casefold() == wanted:
            return col
    return None


def _is_nullable(col: dict) -> bool:
    return col.get("nullable") is not False


def _usable_index(col: dict) -> bool:
    """Indexed, and the index is known to be usable.

    'unknown' health is not optimism: a split on an index we cannot vouch for
    turns MIN/MAX into a full scan per reader.
    """
    return bool(col.get("is_indexed")) and col.get("index_health") not in {
        "unusable",
        "unknown",
    }


def plan_read(
    *,
    columns: list[dict] | None,
    row_count: int,
    reader_budget: int,
    sync_mode: str,
    watermark_column: Optional[str] = None,
    partition_strategy: Optional[str] = None,
    partition_count: int = 0,
    is_integer: Any = None,
    user_key: Optional[str] = None,
    user_domain: Optional[str] = None,
    db_type: str = "",
) -> ReadPlan:
    """Choose a read strategy for one table.

    ``is_integer(col)`` decides whether a column survives the generated CAST as
    a whole number, which is what SeaTunnel's splitter requires. It is injected
    rather than reimplemented so this module stays free of codegen details.

    Missing signals narrow the plan rather than widening it: an un-analyzed
    table falls back to the same conservative single reader it gets today.
    """
    cols = list(columns or [])
    budget = max(1, int(reader_budget or 1))
    integer_ok = is_integer if callable(is_integer) else (lambda _c: False)

    # Rule 0 — an operator decision outranks every inference below, including
    # the eligibility checks. Caller still validates the column exists.
    if user_key:
        strategy = "discrete" if user_domain else "range"
        return ReadPlan(
            strategy=strategy,
            key=user_key,
            readers=budget,
            domain=user_domain,
            reason=REASON_USER_OVERRIDE,
            chosen_by="user",
            confidence="certain",
        )

    if budget <= 1:
        return ReadPlan("single", reason=REASON_SINGLE_READER_BUDGET,
                        confidence="certain")

    if 0 < row_count < MIN_ROWS_TO_SPLIT:
        return ReadPlan(
            "single",
            reason=REASON_SMALL_TABLE,
            confidence="certain",
            evidence={"row_count": row_count, "threshold": MIN_ROWS_TO_SPLIT},
        )

    incremental = sync_mode == "incremental" and bool(watermark_column)

    # Rule 1 — a LIST-partitioned source is the one case where the answer is
    # not a guess: the dictionary holds the exact domain. Worth taking ahead of
    # the cursor rule, because a monthly incremental of a province-partitioned
    # table still reads every province and would otherwise run single-file.
    list_key = _native_list_key(cols, partition_strategy, partition_count, integer_ok)
    if list_key is not None:
        return ReadPlan(
            strategy="discrete",
            key=list_key.get("name"),
            readers=budget,
            # Not a value list: the run re-reads the declared layout each time,
            # so a province or billing period added after this pipeline was
            # configured is picked up without anyone editing it — and a
            # partition heavy enough to hold up the run gets opened to its
            # subpartitions instead of being read by one reader.
            domain=AUTO_SEGMENTS_DOMAIN,
            reason=REASON_NATIVE_LIST_PARTITION,
            confidence="certain",
            evidence={
                "partition_strategy": partition_strategy,
                "partition_count": partition_count,
            },
        )

    if incremental:
        # A watermark that is itself the partition key prunes at the source, so
        # range chunks cost one partition each rather than one full scan each.
        wm_col = _column_by_name(cols, watermark_column)
        if wm_col and wm_col.get("is_partition_key") and integer_ok(wm_col):
            return ReadPlan(
                strategy="range",
                key=wm_col.get("name"),
                readers=budget,
                reason=REASON_WATERMARK_PARTITION_PRUNE,
                confidence="certain",
                evidence={"watermark": wm_col.get("name")},
            )
        # Otherwise the cursor already is the access path: WHERE wm > last
        # ORDER BY wm walks a B-tree in O(rows-since-last-run). Splitting adds
        # MIN/MAX work and N sessions for no throughput.
        return ReadPlan(
            "single",
            reason=REASON_INCREMENTAL_CURSOR,
            confidence="certain",
            evidence={"watermark": watermark_column},
        )

    return _plan_full_load(cols, budget, integer_ok, row_count)


def _native_list_key(
    cols: list[dict],
    partition_strategy: Optional[str],
    partition_count: int,
    integer_ok,
) -> Optional[dict]:
    """The LIST partition key, when the dictionary can serve its whole domain.

    Requires exactly one partition key column: a composite domain cannot be
    expressed as a flat IN list, and reading only the first column of one would
    silently drop rows. `oracle:list` re-validates all of this at run time; the
    checks here exist so the planner never proposes something that will be
    rejected later.
    """
    if str(partition_strategy or "").upper() != "LIST":
        return None
    if not 0 < int(partition_count or 0) <= MAX_DISCRETE_VALUES:
        return None
    keys = [c for c in cols if c.get("is_partition_key")]
    if len(keys) != 1:
        return None
    key = keys[0]
    return key if integer_ok(key) else None


def _plan_full_load(
    cols: list[dict], budget: int, integer_ok, row_count: int,
) -> ReadPlan:
    """Rank every eligible key by how evenly it would spread the readers.

    The predecessor returned the first indexed integer it met, so the outcome
    depended on catalog column order. Ranking on distinct values instead makes
    the choice a property of the data.
    """
    candidates: list[tuple[dict, Optional[int]]] = []
    for col in cols:
        if not integer_ok(col):
            continue
        if col.get("is_primary_key") and col.get("is_indexed") is not False:
            if col.get("index_health") in {"unusable", "unknown"}:
                continue
        elif _usable_index(col) and not _is_nullable(col):
            pass
        elif col.get("is_partition_key"):
            pass
        else:
            continue
        candidates.append((col, _distinct_count(col)))

    if not candidates:
        return ReadPlan("single", reason=REASON_NO_SAFE_KEY, confidence="certain")

    measured = [(c, n) for c, n in candidates if n is not None]

    if not measured:
        # No statistics anywhere. Keep the historical preference order — PK
        # first — rather than inventing a ranking out of nothing.
        best = _first_by_preference(candidates)
        return ReadPlan(
            strategy="range",
            key=best.get("name"),
            readers=budget,
            reason=REASON_UNKNOWN_CARDINALITY,
            confidence="unknown",
            evidence={"num_distinct": None},
        )

    # Widest domain first: it gives the range splitter the most room and is
    # the least likely to collapse readers onto one another.
    measured.sort(key=lambda item: (-(item[1] or 0), str(item[0].get("name") or "")))
    best_col, best_ndv = measured[0]

    # A range split cuts the key's span into equal arithmetic bands, so it is
    # only even if the rows are. One distinct value per row — a primary or
    # unique key — makes that true by construction. Anything else may hold
    # most of the table behind a single value (province 21 is 61% of
    # TINHCUOC.TUYENTHU), and a distinct-value count cannot tell the two
    # apart: it counts values, not the rows sitting under them.
    if _is_unique_key(best_col, best_ndv, row_count):
        return ReadPlan(
            strategy="range",
            key=best_col.get("name"),
            readers=budget,
            reason=REASON_UNIQUE_KEY,
            confidence="certain",
            evidence={"num_distinct": best_ndv, "readers": budget},
        )

    if best_ndv >= budget * MIN_DISTINCT_PER_READER:
        # Wide enough that every reader gets its own band, but the spread is
        # unproven. Still beats one reader, so it ships — labelled as a guess
        # rather than presented as fact.
        return ReadPlan(
            strategy="range",
            key=best_col.get("name"),
            readers=budget,
            reason=REASON_HIGH_CARDINALITY_KEY,
            confidence="estimated",
            evidence={"num_distinct": best_ndv, "readers": budget},
        )

    # Too few distinct values to cut into bands. A fan-out would need to know
    # how heavy each value is, and that is only knowable from declared
    # physical structure — never from cardinality alone, which says how many
    # values exist and nothing about how the rows sit across them.
    return ReadPlan(
        "single",
        reason=REASON_LOW_CARDINALITY_KEY,
        confidence="certain",
        evidence={"num_distinct": best_ndv, "readers": budget},
    )


def _is_unique_key(col: dict, ndv: int, row_count: int) -> bool:
    """One row per value, so equal bands of key hold equal numbers of rows.

    A declared primary key qualifies outright. Otherwise the statistics have
    to show it: distinct values within a few percent of the row count. The
    slack absorbs stale statistics without letting a merely-wide column
    through — province ids are 63 against 22 million rows and are nowhere
    near this line.
    """
    if col.get("is_primary_key"):
        return True
    return row_count > 0 and ndv >= row_count * 0.95


def _first_by_preference(candidates: list[tuple[dict, Optional[int]]]) -> dict:
    for col, _ in candidates:
        if col.get("is_primary_key"):
            return col
    for col, _ in candidates:
        if col.get("is_indexed"):
            return col
    return candidates[0][0]
