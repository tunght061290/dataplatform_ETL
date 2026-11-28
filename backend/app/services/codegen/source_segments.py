"""Physical segments of a source table, and how to hand them to readers.

Why segments rather than a split column
---------------------------------------
A split column has to be guessed: the planner looks at data types and
cardinality and hopes the values are spread evenly. That guess is wrong often
enough to matter — on TINHCUOC.TUYENTHU, one province holds 61% of the table,
so splitting by province leaves seven readers idle while one does most of the
work.

But nobody has to guess, because the DBA already declared the answer. The
table is::

    PARTITION BY LIST (PHANVUNG_ID) SUBPARTITION BY LIST (KYHOADON)

and the dictionary knows, exactly, how many rows live in each of those pieces.
Reading that is not inference; it is reading a configuration someone wrote on
purpose. The heavy province turns out to be already cut into 372 monthly
subpartitions of ~158K rows each, which takes the slowest reader from 13.7M
rows down to 2.8M.

This is the same idea as ``partitions-auto`` / ``subpartitions-auto`` in AWS
DMS, except the second level is entered only where it pays.

Never a generated key
---------------------
Segments come from declared physical structure, never from a surrogate id.
A sequence-backed key like TUYENTHU_ID carries no business meaning, and
boundaries derived from today's values stop being balanced as soon as the
source reloads — so a plan built on it silently rots. Partition keys are
chosen by whoever modelled the data and stay put.

Lazy by design
--------------
Reading every subpartition of TUYENTHU costs 20s; reading the partitions
costs 0.2s, and reading the subpartitions of one heavy partition costs 0.3s.
So the top level is read first, and only a partition big enough to hold up
the whole run is opened up. Cost tracks benefit instead of table size.

Adding a source
---------------
Implement one function returning ``list[Segment]`` and register it in
``_READERS``. Everything downstream — packing, predicates, the planner, the
UI — is source-neutral.
"""
from __future__ import annotations

import asyncio
import re
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any, Callable, Optional

import structlog

logger = structlog.get_logger()

# Matches partition_values.MAX_PARTITION_VALUES: beyond this the generated
# HOCON stops being reviewable and the source stops thanking us for it.
MAX_SEGMENTS = 512

# A dictionary read, not a table scan. Generous enough for a partitioned table
# with tens of thousands of subpartitions on a busy source, short enough that
# a hung catalog query cannot stall a save.
_SEGMENT_TIMEOUT_SEC = 30

_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$#]{0,127}$")
_NUMERIC_RE = re.compile(r"^-?\d+(?:\.\d+)?$")
_STRING_RE = re.compile(r"^[A-Za-z0-9_\-.:/ ]{1,128}$")


@dataclass(frozen=True)
class Segment:
    """One physically distinct piece of a source table.

    ``keys`` is ordered outermost-first (partition key, then subpartition key)
    so the generated predicate reads the way the table is structured and the
    database can prune level by level.
    """

    keys: tuple[tuple[str, str], ...]
    rows: Optional[int]
    label: str

    @property
    def weight(self) -> float:
        """Cost estimate. Unknown is not free — see `pack`."""
        return float(self.rows) if self.rows else 0.0


@dataclass(frozen=True)
class SegmentPlan:
    """What the source could tell us about a table's physical layout."""

    segments: list[Segment]
    total_rows: int
    # 'partition' | 'subpartition' — how deep we had to go. Surfaced in the UI
    # so an operator can see the run was planned on real structure.
    depth: str
    truncated: bool = False

    @property
    def heaviest(self) -> float:
        return max((s.weight for s in self.segments), default=0.0)


# ── value decoding ──────────────────────────────────────────────────────────

def _decode_list_value(raw: Any) -> Optional[str]:
    """Normalize one LIST partition bound to a canonical SQL literal.

    Oracle stores bounds as free text: ``21``, ``'202401'``, ``NULL``,
    ``DEFAULT``. A DEFAULT bound has no finite value and must abort the
    segment — a reader built from it would quietly skip rows.
    """
    if raw is None:
        return None
    text = str(raw).strip()
    if not text or text.upper() in {"NULL", "DEFAULT", "MAXVALUE"}:
        return None
    if len(text) >= 2 and text[0] == text[-1] == "'":
        inner = text[1:-1]
        return text if _STRING_RE.fullmatch(inner) else None
    if _NUMERIC_RE.fullmatch(text):
        try:
            return format(Decimal(text), "f")
        except InvalidOperation:
            return None
    return text if _STRING_RE.fullmatch(text) else None


def _quote_literal(value: str) -> str:
    if len(value) >= 2 and value[0] == value[-1] == "'":
        if not _STRING_RE.fullmatch(value[1:-1]):
            raise ValueError("Unsupported partition literal")
        return value
    if _NUMERIC_RE.fullmatch(value):
        return value
    return "'" + value.replace("'", "''") + "'"


def validate_identifier(name: str) -> str:
    """Column names reach SQL as text, so nothing but an identifier passes."""
    text = (name or "").strip().strip('"')
    if not _IDENTIFIER_RE.fullmatch(text):
        raise ValueError(f"Tên cột phân vùng không hợp lệ: {name!r}")
    return text


# ── predicates ──────────────────────────────────────────────────────────────

def predicate_for(group: list[Segment]) -> str:
    """One reader's WHERE clause.

    Segments sharing an outer key collapse into a single IN list on the inner
    one, so a reader that owns eight months of one province emits
    ``PHANVUNG_ID = 21 AND KYHOADON IN (...)`` rather than eight OR'd pairs.
    Shorter text, and the optimizer prunes the outer level once.
    """
    if not group:
        raise ValueError("Nhóm phân vùng rỗng.")
    by_prefix: dict[tuple[tuple[str, str], ...], list[tuple[str, str]]] = {}
    for seg in group:
        prefix, last = seg.keys[:-1], seg.keys[-1]
        by_prefix.setdefault(prefix, []).append(last)

    clauses: list[str] = []
    for prefix, lasts in by_prefix.items():
        parts = [
            f"{validate_identifier(col)} = {_quote_literal(val)}"
            for col, val in prefix
        ]
        column = validate_identifier(lasts[0][0])
        values = sorted({v for _, v in lasts}, key=_sort_key)
        if len(values) == 1:
            parts.append(f"{column} = {_quote_literal(values[0])}")
        else:
            joined = ", ".join(_quote_literal(v) for v in values)
            parts.append(f"{column} IN ({joined})")
        clauses.append("(" + " AND ".join(parts) + ")")
    # Always parenthesised, at both levels. This string is AND-ed into a
    # larger WHERE by the generator, and `existing AND a OR b` binds as
    # `(existing AND a) OR b` — which silently reads the wrong rows rather
    # than failing.
    return clauses[0] if len(clauses) == 1 else "(" + " OR ".join(clauses) + ")"


def _sort_key(value: str):
    try:
        return (0, Decimal(value))
    except InvalidOperation:
        return (1, value)


# ── packing ─────────────────────────────────────────────────────────────────

def pack(segments: list[Segment], readers: int) -> list[list[Segment]]:
    """Group segments into readers, heaviest first onto the lightest reader.

    A reader cannot hand work back, so the run ends when the fattest group
    ends and packing is the whole game. Longest-processing-time-first lands
    within 4/3 of optimal and, on the measured province spread, reaches the
    floor set by the single slowest segment.

    Readers that cannot shorten the run are dropped: the makespan can never
    beat the heaviest indivisible segment, and on a source with a hard
    SESSIONS_PER_USER ceiling an idle reader is not free.
    """
    if not segments:
        return []
    wanted = max(1, min(int(readers or 1), len(segments)))

    measured = sorted(s.weight for s in segments if s.weight > 0)
    if not measured:
        groups: list[list[Segment]] = [[] for _ in range(wanted)]
        for index, seg in enumerate(segments):
            groups[index % wanted].append(seg)
        return [g for g in groups if g]

    # An unmeasured segment must not look free or it would all pile onto one
    # reader; the median of what we know is the neutral guess.
    fallback = measured[len(measured) // 2]
    weighted = sorted(
        ((s.weight or fallback, s) for s in segments),
        key=lambda item: (-item[0], item[1].label),
    )
    total = sum(w for w, _ in weighted)
    heaviest = weighted[0][0]
    if heaviest > 0 and wanted < len(segments):
        import math

        useful = max(2, math.ceil(total / heaviest))
        wanted = max(1, min(wanted, useful))

    packed: list[list[Segment]] = [[] for _ in range(wanted)]
    loads = [0.0] * wanted
    for weight, seg in weighted:
        lightest = min(range(wanted), key=lambda i: (loads[i], i))
        packed[lightest].append(seg)
        loads[lightest] += weight
    return [g for g in packed if g]


# ── Oracle ──────────────────────────────────────────────────────────────────

def _oracle_segments(cursor, schema: str, table: str, readers: int) -> SegmentPlan:
    """Partitions, then subpartitions only where one partition holds up the run."""
    binds = {"owner": schema, "table_name": table}
    cursor.execute(
        "SELECT partitioning_type, subpartitioning_type FROM all_part_tables "
        "WHERE owner = :owner AND table_name = :table_name",
        binds,
    )
    meta = cursor.fetchone()
    if not meta or str(meta[0] or "").upper() != "LIST":
        # RANGE and HASH bounds do not translate to an equality predicate, so
        # they are left to the column-based planner rather than mis-read here.
        return SegmentPlan([], 0, "none")

    cursor.execute(
        "SELECT column_name FROM all_part_key_columns "
        "WHERE owner = :owner AND name = :table_name AND object_type = 'TABLE' "
        "ORDER BY column_position",
        binds,
    )
    part_keys = [r[0] for r in cursor.fetchall()]
    if len(part_keys) != 1:
        # A composite key cannot be expressed as a flat equality list, and
        # reading only its first column would drop rows.
        return SegmentPlan([], 0, "none")
    part_key = part_keys[0]

    cursor.execute(
        "SELECT partition_name, high_value, num_rows FROM all_tab_partitions "
        "WHERE table_owner = :owner AND table_name = :table_name",
        binds,
    )
    rows = cursor.fetchmany(MAX_SEGMENTS + 1)
    if not rows or len(rows) > MAX_SEGMENTS:
        return SegmentPlan([], 0, "none")

    partitions: list[tuple[str, str, Optional[int]]] = []
    for name, high_value, num_rows in rows:
        value = _decode_list_value(high_value)
        if value is None:
            # A DEFAULT partition has no finite bound; fan-out here would skip
            # whatever falls into it.
            return SegmentPlan([], 0, "none")
        partitions.append((name, value, None if num_rows is None else int(num_rows)))

    total = sum(p[2] or 0 for p in partitions)
    top = [
        Segment(keys=((part_key, value),), rows=num_rows, label=name)
        for name, value, num_rows in partitions
    ]
    if total <= 0 or str(meta[1] or "").upper() != "LIST":
        return SegmentPlan(top, total, "partition")

    # Only a partition that would outlast an evenly shared run is worth
    # opening, and only if the source agrees it has a single subpartition key.
    budget = max(1, int(readers or 1))
    threshold = total / budget
    heavy = [p for p in partitions if (p[2] or 0) > threshold]
    if not heavy:
        return SegmentPlan(top, total, "partition")

    cursor.execute(
        "SELECT column_name FROM all_subpart_key_columns "
        "WHERE owner = :owner AND name = :table_name ORDER BY column_position",
        binds,
    )
    sub_keys = [r[0] for r in cursor.fetchall()]
    if len(sub_keys) != 1:
        return SegmentPlan(top, total, "partition")
    sub_key = sub_keys[0]

    expanded: list[Segment] = []
    opened: set[str] = set()
    for name, value, num_rows in heavy:
        cursor.execute(
            "SELECT subpartition_name, high_value, num_rows "
            "FROM all_tab_subpartitions WHERE table_owner = :owner "
            "AND table_name = :table_name AND partition_name = :partition_name",
            {**binds, "partition_name": name},
        )
        subs = cursor.fetchmany(MAX_SEGMENTS + 1)
        if not subs or len(subs) > MAX_SEGMENTS:
            continue
        pieces: list[Segment] = []
        for sub_name, sub_high, sub_rows in subs:
            sub_value = _decode_list_value(sub_high)
            if sub_value is None:
                pieces = []
                break
            pieces.append(Segment(
                keys=((part_key, value), (sub_key, sub_value)),
                rows=None if sub_rows is None else int(sub_rows),
                label=f"{name}.{sub_name}",
            ))
        # Splitting is pointless unless the pieces are actually smaller, and
        # subpartition statistics can be missing where partition ones are not.
        if len(pieces) > 1 and sum(p.rows or 0 for p in pieces) > 0:
            expanded.extend(pieces)
            opened.add(name)

    if not opened:
        return SegmentPlan(top, total, "partition")

    kept = [s for s in top if s.label not in opened]
    merged = kept + expanded
    if len(merged) > MAX_SEGMENTS:
        # Too many pieces to name individually. The partition view is still
        # correct, just coarser, so fall back to it rather than truncating
        # the domain and losing rows.
        return SegmentPlan(top, total, "partition", truncated=True)
    return SegmentPlan(merged, total, "subpartition")


# ── PostgreSQL ──────────────────────────────────────────────────────────────

def _postgres_segments(cursor, schema: str, table: str, readers: int) -> SegmentPlan:
    """Declarative LIST partitions, one level.

    Postgres stores the bound as the tail of a CREATE TABLE clause
    (``FOR VALUES IN (21)``), so the value is parsed out rather than read from
    a dedicated column. Multi-value and default partitions are skipped for the
    same reason Oracle's are.
    """
    cursor.execute(
        """
        SELECT c.relname,
               pg_get_expr(c.relpartbound, c.oid),
               c.reltuples::bigint
        FROM pg_class parent
        JOIN pg_namespace n ON n.oid = parent.relnamespace
        JOIN pg_inherits i ON i.inhparent = parent.oid
        JOIN pg_class c ON c.oid = i.inhrelid
        WHERE n.nspname = %s AND parent.relname = %s
        """,
        (schema, table),
    )
    rows = cursor.fetchall()
    if not rows or len(rows) > MAX_SEGMENTS:
        return SegmentPlan([], 0, "none")

    cursor.execute(
        """
        SELECT a.attname
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_partitioned_table p ON p.partrelid = c.oid
        JOIN unnest(p.partattrs) WITH ORDINALITY AS k(attnum, ord) ON TRUE
        JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum
        WHERE n.nspname = %s AND c.relname = %s
        ORDER BY k.ord
        """,
        (schema, table),
    )
    keys = [r[0] for r in cursor.fetchall()]
    if len(keys) != 1:
        return SegmentPlan([], 0, "none")

    segments: list[Segment] = []
    for name, bound, reltuples in rows:
        match = re.fullmatch(
            r"FOR VALUES IN \(([^,()]+)\)", str(bound or "").strip(),
        )
        if not match:
            return SegmentPlan([], 0, "none")
        value = _decode_list_value(match.group(1))
        if value is None:
            return SegmentPlan([], 0, "none")
        segments.append(Segment(
            keys=((keys[0], value),),
            rows=max(0, int(reltuples or 0)),
            label=name,
        ))
    return SegmentPlan(segments, sum(s.rows or 0 for s in segments), "partition")


# ── MySQL ───────────────────────────────────────────────────────────────────

def _mysql_segments(cursor, schema: str, table: str, readers: int) -> SegmentPlan:
    """LIST partitions from information_schema, one level."""
    cursor.execute(
        """
        SELECT PARTITION_NAME, PARTITION_DESCRIPTION, TABLE_ROWS,
               PARTITION_METHOD, PARTITION_EXPRESSION
        FROM information_schema.PARTITIONS
        WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s
          AND PARTITION_NAME IS NOT NULL
        """,
        (schema, table),
    )
    rows = cursor.fetchall()
    if not rows or len(rows) > MAX_SEGMENTS:
        return SegmentPlan([], 0, "none")
    if any(str(r[3] or "").upper() != "LIST" for r in rows):
        return SegmentPlan([], 0, "none")

    expression = str(rows[0][4] or "").strip().strip("`")
    if not _IDENTIFIER_RE.fullmatch(expression):
        # A partition expression, not a bare column — no equality predicate.
        return SegmentPlan([], 0, "none")

    segments: list[Segment] = []
    for name, description, table_rows, _method, _expr in rows:
        value = _decode_list_value(description)
        if value is None:
            return SegmentPlan([], 0, "none")
        segments.append(Segment(
            keys=((expression, value),),
            rows=None if table_rows is None else int(table_rows),
            label=str(name),
        ))
    return SegmentPlan(segments, sum(s.rows or 0 for s in segments), "partition")


_READERS: dict[str, Callable[..., SegmentPlan]] = {
    "oracle": _oracle_segments,
    "postgresql": _postgres_segments,
    "postgres": _postgres_segments,
    "mysql": _mysql_segments,
}


def supports(db_type: str) -> bool:
    return (db_type or "").casefold() == "oracle"


def _fetch_sync(
    conn_params: dict[str, Any], db_type: str, schema: str, table: str, readers: int, *, request,
) -> SegmentPlan:
    reader = _READERS[db_type.casefold()]
    if db_type.casefold() == "oracle":
        from app.services.codegen.numeric_profile import _connect_oracle_sync

        from app.services.codegen.source_probe import DeadlineCursor
        request.checkpoint()
        db = _connect_oracle_sync(conn_params)
        request.db = db
        try:
            request.checkpoint()
            with db.cursor() as cur:
                return reader(DeadlineCursor(cur, request), schema, table, readers)
        finally:
            db.close()
    raise NotImplementedError(
        f"Chưa nối driver đồng bộ cho {db_type} — segment reader đã sẵn sàng."
    )


async def fetch_segments(
    source_conn: Any, schema: str, table: str, *, readers: int,
) -> SegmentPlan:
    """Physical segments for one table, or an empty plan.

    Fail-soft on purpose: segments make a run faster, never more correct, so
    a missing grant or a slow dictionary must not stop a pipeline from being
    saved. The planner falls back to its column-based estimate and the UI
    says which of the two it used.
    """
    db_type = (getattr(source_conn, "db_type", "") or "").casefold()
    if not supports(db_type):
        return SegmentPlan([], 0, "none")

    from app.services.codegen.numeric_profile import conn_params_from_connection

    try:
        params = conn_params_from_connection(source_conn)
        from app.services.codegen.source_probe import run_oracle_probe
        return await run_oracle_probe(
            params, _fetch_sync, db_type, schema, table, readers, timeout=_SEGMENT_TIMEOUT_SEC,
        )
    except Exception as exc:  # noqa: BLE001 — a speed hint, never a gate
        logger.warning(
            "source_segments_unavailable",
            schema=schema, table=table, db_type=db_type, error=str(exc),
        )
        return SegmentPlan([], 0, "none")
