"""Split one pipeline's tables into waves that fit the source's session budget.

SeaTunnel Zeta starts every source vertex in a job at once, so a job needs one
concurrent session per table at minimum. When a source caps concurrent sessions
per account — Oracle's SESSIONS_PER_USER is 5 on one of ours — a twelve-table
pipeline simply cannot run: it dies with ORA-02391 after the targets have been
truncated.

The workaround until now was to hand-split the work into eight pipelines
chained by the event scheduler. That runs, but the operator maintains eight
things and the split has to be recomputed by hand whenever a table is added.

A wave is one SeaTunnel job. Waves run one after another inside a single
pipeline run, so the pipeline stays one object to schedule and watch while
never exceeding the budget. Since 25/09 a split pipeline puts one table in
each wave (`one_table_per_wave`); `pack_waves` is kept for callers that want
to fill the budget. A pipeline whose tables
already fit produces exactly one wave, which is byte-identical to what the
generator produced before this module existed.
"""
from __future__ import annotations

from typing import Any, Optional

import structlog

logger = structlog.get_logger()

# Sessions left unclaimed under a source's own hard ceiling. Planning a wave to
# the exact limit assumes the account has nothing else open, and the cost of
# being wrong is ORA-02391 after the targets are truncated — the run dies with
# the serving tables already emptied. Measured on the twelve-table TTS
# pipeline against a five-session profile: the five-reader wave loaded cleanly
# one day and died four seconds after submit the next, while every three-reader
# wave ran. One spare session buys that tolerance for one extra wave.
HARD_CEILING_HEADROOM = 1


def pack_waves(
    reader_plan: list[tuple[Any, int]],
    budget: int,
) -> list[list[Any]]:
    """Group ``(table, readers)`` pairs into waves of at most ``budget`` readers.

    First-fit-decreasing: place the widest table first, into the first wave with
    room. It is the standard bin-packing heuristic and, unlike dealing tables
    out in order, it keeps a single wide table from forcing an extra wave that
    a narrow one could have shared.

    A table needing more readers than the whole budget still gets its own wave
    rather than being dropped; the reader guard downstream is what refuses an
    impossible configuration, and it can say so with the real numbers.
    """
    if budget < 1:
        budget = 1
    ordered = sorted(
        enumerate(reader_plan),
        key=lambda item: (-item[1][1], item[0]),
    )
    waves: list[list[Any]] = []
    loads: list[int] = []
    for _, (table, readers) in ordered:
        width = max(1, int(readers))
        for index, load in enumerate(loads):
            if load + width <= budget:
                waves[index].append(table)
                loads[index] = load + width
                break
        else:
            waves.append([table])
            loads.append(width)
    return waves


def one_table_per_wave(tables: list[Any]) -> list[list[Any]]:
    """Each table its own wave, in the order the operator declared them.

    The default whenever a pipeline has to be split. Waves run one after
    another, so a table's wave holds the source only while that table is read,
    its failure ends only that table's load, and its publish happens as soon
    as it lands.
    """
    return [[table] for table in tables]


def restore_table_order(
    waves: list[list[Any]], original: list[Any],
) -> list[list[Any]]:
    """Sort each wave back into the operator's declared table order.

    Packing reorders tables by width; leaving that order in the generated HOCON
    would make `src_t0` mean a different table run to run and make two runs of
    the same config needlessly hard to diff.
    """
    position = {id(table): index for index, table in enumerate(original)}
    return [
        sorted(wave, key=lambda t: position.get(id(t), 0)) for wave in waves
    ]


def describe_waves(waves: list[list[Any]]) -> str:
    """One log line an operator can read without opening the HOCON."""
    parts = []
    for index, wave in enumerate(waves, start=1):
        names = ", ".join(str(getattr(t, "source_table", "?")) for t in wave)
        parts.append(f"đợt {index}: {names}")
    return " | ".join(parts)


def effective_session_budget(
    source_conn: Any,
    platform_ceiling: int,
    profile_limit: Optional[int],
) -> int:
    """The smallest ceiling that actually applies to this source.

    The source's own limit outranks anything configured locally: exceeding it
    raises ORA-02391 mid-run, after the targets are already truncated.
    """
    budget = min(
        max(1, int(getattr(source_conn, "max_pool_size", 1) or 1)),
        max(1, int(platform_ceiling)),
    )
    if profile_limit:
        budget = min(
            budget, max(1, int(profile_limit) - HARD_CEILING_HEADROOM)
        )
    return max(1, budget)
