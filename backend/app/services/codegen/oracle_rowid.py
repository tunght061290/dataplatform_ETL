"""Physical ROWID slices for one Oracle full-load table (opt-in trial).

Why ROWID, and why the slices tile
----------------------------------
A full load ends when its slowest reader ends. Reading by partition makes one
large partition a single unit of work: on CSS.PHANGIAO_KH (03/11/2026) eight
readers finished after ~47 minutes and the reader holding P_HANOI alone ran
another 73. ROWID ranges cut such a segment without a business column.

Within one physical scope (table, partition or subpartition) the slices are
``ROWID < b1``, ``b1 <= ROWID < b2`` ... ``ROWID >= bk``: the first is open
below and the last open above, so together they cover the whole ROWID order of
that scope however the bounds were chosen. Bounds only decide how even the
slices are, never which rows are read. Bounds are block-aligned (row 0 of a
block) so no block is read by two readers.

What this does not promise
--------------------------
Every reader is one SQL statement, so Oracle gives each reader a consistent
snapshot — but readers start at slightly different moments. A transaction
committed between two reader starts can be seen by one reader and not the
other, and a row deleted and re-inserted can change ROWID. That is the same
statement-level consistency the partition readers had across partitions; here
it also applies inside a split partition. The run records it as
``consistency = "statement"``; exact reconciliation needs a quiet source.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Optional

from app.core.exceptions import ValidationException

_SCOPE_KINDS = {"table", "partition", "subpartition"}


def _quote(name: str) -> str:
    if not isinstance(name, str) or not name or "\x00" in name or len(name) > 128:
        raise ValidationException("Tên phân vùng Oracle không hợp lệ.")
    return '"' + name.replace('"', '""') + '"'


def _rowid_literal(value: str) -> str:
    # Extended ROWIDs are 18 base-64 characters; nothing else reaches SQL.
    if not isinstance(value, str) or len(value) != 18 or not all(
        c.isalnum() or c in "+/" for c in value
    ):
        raise ValidationException("Mốc ROWID không hợp lệ.")
    return f"CHARTOROWID('{value}')"


def scope_suffix(kind: str | None, name: str | None) -> str:
    """Partition-extended name: reads the physical piece whatever its bounds."""
    if kind in (None, "table"):
        return ""
    if kind == "partition":
        return f" PARTITION ({_quote(name or '')})"
    if kind == "subpartition":
        return f" SUBPARTITION ({_quote(name or '')})"
    raise ValidationException("Loại phạm vi vật lý không hợp lệ.")


@dataclass(frozen=True)
class PhysicalSlice:
    label: str
    rows: Optional[int]
    scope_kind: str = "table"
    scope_name: Optional[str] = None
    lower: Optional[str] = None   # inclusive
    upper: Optional[str] = None   # exclusive

    def __post_init__(self):
        if self.scope_kind not in _SCOPE_KINDS:
            raise ValidationException("Loại phạm vi vật lý không hợp lệ.")
        if self.scope_kind != "table" and not self.scope_name:
            raise ValidationException("Thiếu tên phân vùng cho phạm vi vật lý.")

    @property
    def weight(self) -> float:
        return float(self.rows) if self.rows else 0.0

    def to_dict(self) -> dict[str, Any]:
        return {"label": self.label, "rows": self.rows, "scope_kind": self.scope_kind,
                "scope_name": self.scope_name, "lower": self.lower, "upper": self.upper}

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "PhysicalSlice":
        return cls(label=str(raw["label"]), rows=raw.get("rows"), scope_kind=raw.get("scope_kind") or "table",
                   scope_name=raw.get("scope_name"), lower=raw.get("lower"), upper=raw.get("upper"))


def slice_predicate(piece: PhysicalSlice, alias: str = "src") -> str:
    """Lower bound inclusive, upper exclusive; open edges have no clause."""
    parts = []
    if piece.lower:
        parts.append(f"{alias}.ROWID >= {_rowid_literal(piece.lower)}")
    if piece.upper:
        parts.append(f"{alias}.ROWID < {_rowid_literal(piece.upper)}")
    return "(" + " AND ".join(parts) + ")" if parts else "(1 = 1)"


def _pack(slices: list[PhysicalSlice], readers: int) -> list[list[PhysicalSlice]]:
    """Heaviest slice onto the lightest reader (LPT).

    Unknown size (no statistics) counts as the median of the known ones; a
    known-empty slice counts as one row so it is spread like any other.
    """
    if not slices:
        return []
    wanted = max(1, min(int(readers or 1), len(slices)))
    known = sorted(float(s.rows) for s in slices if s.rows)
    fallback = known[len(known) // 2] if known else 1.0

    def cost(piece: PhysicalSlice) -> float:
        if piece.rows is None:
            return fallback
        return max(1.0, float(piece.rows))

    ordered = sorted(slices, key=lambda s: (-cost(s), s.label))
    groups: list[list[PhysicalSlice]] = [[] for _ in range(wanted)]
    loads = [0.0] * wanted
    for piece in ordered:
        i = min(range(wanted), key=lambda j: (loads[j], j))
        groups[i].append(piece)
        loads[i] += cost(piece)
    return [g for g in groups if g]


@dataclass
class OracleRowidPlan:
    schema: str
    table: str
    slices: list[PhysicalSlice]
    # scope label -> DATA_OBJECT_ID seen when the plan was made; re-checked before publish.
    topology: dict[str, Any] = field(default_factory=dict)
    # Reader ceiling the slices were cut for: the table's configured ceiling
    # within the source budget (pipeline_run_service._plan_oracle_rowid).
    reader_limit: int = 1
    sampling: dict[str, Any] = field(default_factory=dict)

    @property
    def chunk_count(self) -> int:
        return len(self.slices)

    def reader_groups(self, requested: int) -> list[list[PhysicalSlice]]:
        return _pack(self.slices, min(max(1, int(requested or 1)), max(1, int(self.reader_limit or 1))))

    def to_metadata(self, requested: int) -> dict[str, Any]:
        return {
            "schema": self.schema, "table": self.table,
            "reader_limit": self.reader_limit,
            "reader_count": len(self.reader_groups(requested)),
            "chunk_count": self.chunk_count,
            "topology": self.topology,
            "sampling": self.sampling,
            "slices": [s.to_dict() for s in self.slices],
        }

    @classmethod
    def from_metadata(cls, raw: dict[str, Any]) -> "OracleRowidPlan":
        return cls(schema=raw["schema"], table=raw["table"],
                   slices=[PhysicalSlice.from_dict(s) for s in raw.get("slices") or []],
                   topology=dict(raw.get("topology") or {}), reader_limit=int(raw.get("reader_limit") or 1),
                   sampling=dict(raw.get("sampling") or {}))


# ── planning ────────────────────────────────────────────────────────────────
#
# Budgets, not a fixed percentage: the sample is the only data this plan reads
# from the source, so it is bounded three ways and any miss falls back to the
# old route rather than reading more.
_PLAN_DEADLINE_SEC = 90            # whole planning, wall clock
_SAMPLE_BLOCKS_PER_SEGMENT = 150_000
_SAMPLE_BLOCKS_TOTAL = 300_000     # ~2.3 GB at 8 KB, ~1% of PHANGIAO_KH
_SAMPLE_PCT_MAX = 5.0
_SAMPLE_PCT_MIN = 0.05
_SAMPLE_SEED = 7                   # same layout -> same plan
# A segment heavier than half a reader's share holds up the run; it is cut
# into pieces of about 1/40 of a share. Measured 05/11 on P_HANOI: block
# samples cluster, so pieces vary up to ~4x; small pieces keep that harmless.
_CUT_SHARE = 0.5
_PIECES_PER_SHARE = 40
_MAX_SLICES = 512
# ROWID text = object(6) file(3) block(6) row(3), base 64. Grouping by the
# first 14 characters gives 64-block buckets; a bound is the first row of the
# first block of a bucket, so no block is split between two readers.
_BUCKET_CHARS = 14
_B64 = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
_B64_VALUE = {c: i for i, c in enumerate(_B64)}


def _rowid_order(text: str) -> int:
    """Numeric value of a ROWID prefix: string order is NOT ROWID order."""
    value = 0
    for ch in text:
        value = value * 64 + _B64_VALUE[ch]
    return value


def _bucket_bound(prefix: str) -> str:
    return prefix + "A" * (18 - len(prefix))


def _scope_key(kind: str, name: str | None) -> str:
    return "table" if kind == "table" else f"{kind}:{name}"


class _Deadline:
    def __init__(self, seconds: float):
        import time
        self._time = time
        self._end = time.monotonic() + seconds

    def remaining_ms(self) -> int:
        return int((self._end - self._time.monotonic()) * 1000)


def _execute(db, cursor, deadline: _Deadline, sql: str, binds: dict | None = None, *, cap_ms: int = 30_000):
    left = deadline.remaining_ms()
    if left < 1_000:
        raise TimeoutError("hết ngân sách thời gian lập kế hoạch ROWID")
    db.call_timeout = max(1_000, min(cap_ms, left))
    cursor.execute(sql, binds or {})
    return cursor.fetchall()


def _read_layout(db, cursor, deadline: _Deadline, owner: str, table: str) -> dict[str, Any] | None:
    """Heap table facts and its leaf segments, from ALL_* views only."""
    binds = {"o": owner, "t": table}
    kinds = _execute(db, cursor, deadline,
                     "SELECT object_type FROM all_objects WHERE owner = :o AND object_name = :t "
                     "AND subobject_name IS NULL", binds)
    if [k[0] for k in kinds] != ["TABLE"]:
        return None
    rows = _execute(db, cursor, deadline,
                    "SELECT iot_type, cluster_name, temporary, nested, row_movement, partitioned, "
                    "num_rows, blocks FROM all_tables WHERE owner = :o AND table_name = :t", binds)
    if len(rows) != 1:
        return None
    iot, cluster, temporary, nested, row_movement, partitioned, num_rows, blocks = rows[0]
    external = _execute(db, cursor, deadline,
                        "SELECT COUNT(*) FROM all_external_tables WHERE owner = :o AND table_name = :t", binds)
    if iot or cluster or temporary != "N" or nested != "NO" or row_movement != "DISABLED" or external[0][0]:
        return None
    leaves: list[tuple[str, str | None, int | None, int | None]] = []
    if partitioned == "YES":
        meta = _execute(db, cursor, deadline,
                        "SELECT subpartitioning_type FROM all_part_tables WHERE owner = :o AND table_name = :t", binds)
        if len(meta) != 1:
            return None
        if (meta[0][0] or "NONE") != "NONE":
            for name, n, b in _execute(db, cursor, deadline,
                                       "SELECT subpartition_name, num_rows, blocks FROM all_tab_subpartitions "
                                       "WHERE table_owner = :o AND table_name = :t", binds):
                leaves.append(("subpartition", name, n, b))
            object_type = "TABLE SUBPARTITION"
        else:
            for name, n, b in _execute(db, cursor, deadline,
                                       "SELECT partition_name, num_rows, blocks FROM all_tab_partitions "
                                       "WHERE table_owner = :o AND table_name = :t", binds):
                leaves.append(("partition", name, n, b))
            object_type = "TABLE PARTITION"
        objects = {
            name: objd for name, objd in _execute(
                db, cursor, deadline,
                "SELECT subobject_name, data_object_id FROM all_objects WHERE owner = :o "
                "AND object_name = :t AND object_type = :k",
                {**binds, "k": object_type})
        }
    else:
        leaves.append(("table", None, num_rows, blocks))
        objects = {None: v[0] for v in _execute(
            db, cursor, deadline,
            "SELECT data_object_id FROM all_objects WHERE owner = :o AND object_name = :t "
            "AND object_type = 'TABLE' AND subobject_name IS NULL", binds)}
    if not leaves or len(leaves) > _MAX_SLICES or len(objects) != len(leaves):
        return None
    scopes = {}
    for kind, name, _n, _b in leaves:
        objd = objects.get(name)
        if objd is None:
            return None
        scopes[_scope_key(kind, name)] = int(objd)
    return {"leaves": leaves, "scopes": scopes, "row_movement": row_movement}


def _cut_segment(db, cursor, deadline: _Deadline, owner: str, table: str, leaf, objd: int,
                 pieces: int, sample_blocks: int) -> tuple[list[PhysicalSlice], dict[str, Any]] | None:
    kind, name, rows, blocks = leaf
    pct = min(_SAMPLE_PCT_MAX, max(_SAMPLE_PCT_MIN, 100.0 * sample_blocks / max(1, int(blocks or 0))))
    source = '"' + owner.replace('"', '""') + '"."' + table.replace('"', '""') + '"' + scope_suffix(kind, name)
    sql = (f"SELECT SUBSTR(ROWIDTOCHAR(ROWID), 1, {_BUCKET_CHARS}), COUNT(*) FROM {source} "
           f"SAMPLE BLOCK ({pct:.6f}) SEED ({_SAMPLE_SEED}) GROUP BY SUBSTR(ROWIDTOCHAR(ROWID), 1, {_BUCKET_CHARS})")
    buckets = _execute(db, cursor, deadline, sql, cap_ms=120_000)
    info = {"scope": _scope_key(kind, name), "sample_pct": round(pct, 6), "buckets": len(buckets),
            "sampled_rows": sum(int(n) for _p, n in buckets)}
    if len(buckets) < 2:
        return None
    # Every sampled row must belong to this very segment.
    if any(_rowid_order(prefix[:6]) != objd for prefix, _n in buckets):
        return None
    ordered = sorted(((str(p), int(n)) for p, n in buckets), key=lambda item: _rowid_order(item[0]))
    total = sum(n for _p, n in ordered)
    wanted = max(2, min(pieces, len(ordered)))
    bounds: list[str] = []
    shares: list[int] = []
    running, last_cut = 0, 0
    for index, (prefix, count) in enumerate(ordered):
        if index > 0 and len(bounds) < wanted - 1 and running >= total * (len(bounds) + 1) / wanted:
            bounds.append(_bucket_bound(prefix))
            shares.append(running - last_cut)
            last_cut = running
        running += count
    shares.append(total - last_cut)
    if not bounds:
        return None
    est = int(rows) if rows else None
    edges = [None, *bounds, None]
    out = []
    for i in range(len(edges) - 1):
        piece_rows = round(est * shares[i] / total) if est else None
        out.append(PhysicalSlice(label=f"{_scope_key(kind, name)}#{i:03d}", rows=piece_rows,
                                 scope_kind=kind, scope_name=name, lower=edges[i], upper=edges[i + 1]))
    info["pieces"] = len(out)
    return out, info


def _plan_sync(source_conn, owner: str, table: str, readers: int) -> OracleRowidPlan | None:
    import time
    from app.services.codegen.numeric_profile import conn_params_from_connection, _connect_oracle_sync

    started = time.monotonic()
    deadline = _Deadline(_PLAN_DEADLINE_SEC)
    db = _connect_oracle_sync(conn_params_from_connection(source_conn))
    try:
        cursor = db.cursor()
        layout = _read_layout(db, cursor, deadline, owner, table)
        if layout is None:
            return None
        leaves = layout["leaves"]
        known = [int(n) for _k, _n, n, _b in leaves if n]
        if not known:
            return None
        median = sorted(known)[len(known) // 2]
        weight = {(_k, _n): (int(n) if n is not None else median) for _k, _n, n, _b in leaves}
        share = sum(weight.values()) / max(1, readers)
        heavy = sorted((leaf for leaf in leaves if weight[(leaf[0], leaf[1])] > share * _CUT_SHARE),
                       key=lambda leaf: -weight[(leaf[0], leaf[1])])
        if not heavy:
            return None
        piece_target = max(1.0, share / _PIECES_PER_SHARE)
        sample_left = _SAMPLE_BLOCKS_TOTAL
        cut: dict[str, list[PhysicalSlice]] = {}
        sampling = []
        for leaf in heavy:
            if sample_left <= 0 or deadline.remaining_ms() < 5_000:
                break
            key = _scope_key(leaf[0], leaf[1])
            budget = min(_SAMPLE_BLOCKS_PER_SEGMENT, sample_left)
            pieces = int(min(_MAX_SLICES // 2, max(2, round(weight[(leaf[0], leaf[1])] / piece_target))))
            try:
                result = _cut_segment(db, cursor, deadline, owner, table, leaf,
                                      layout["scopes"][key], pieces, budget)
            except TimeoutError:
                break
            blocks = int(leaf[3] or 0)
            sample_left -= min(budget, int(blocks * _SAMPLE_PCT_MAX / 100)) if blocks else budget
            if result is None:
                sampling.append({"scope": key, "kept_whole": True})
                continue
            cut[key], info = result
            sampling.append(info)
        if not cut:
            return None
        slices: list[PhysicalSlice] = []
        for kind, name, n, _b in leaves:
            key = _scope_key(kind, name)
            slices.extend(cut.get(key) or [PhysicalSlice(label=key, rows=n, scope_kind=kind, scope_name=name)])
        if len(slices) > _MAX_SLICES:
            return None
        return OracleRowidPlan(
            schema=owner, table=table, slices=slices,
            topology={"scopes": layout["scopes"], "row_movement": layout["row_movement"]},
            reader_limit=max(1, int(readers)),
            sampling={"segments": sampling, "seconds": round(time.monotonic() - started, 1),
                      "seed": _SAMPLE_SEED, "consistency": "statement"},
        )
    finally:
        try:
            db.close()
        except Exception:  # noqa: BLE001
            pass


async def plan_oracle_rowid(source_conn, table, *, readers: int) -> OracleRowidPlan | None:
    """A ROWID plan for one table, or None to keep the existing route unchanged."""
    import asyncio

    owner, name = table.source_schema or "", table.source_table
    if not owner or not name:
        return None
    try:
        return await asyncio.to_thread(_plan_sync, source_conn, owner, name, int(readers))
    except TimeoutError:
        return None


def _verify_sync(source_conn, plan: dict[str, Any]) -> None:
    from app.services.codegen.numeric_profile import conn_params_from_connection, _connect_oracle_sync

    expected = (plan.get("topology") or {}).get("scopes")
    if not isinstance(expected, dict) or not expected:
        raise ValidationException("Kế hoạch ROWID thiếu định danh vật lý để kiểm.")
    deadline = _Deadline(60)
    db = _connect_oracle_sync(conn_params_from_connection(source_conn))
    try:
        layout = _read_layout(db, db.cursor(), deadline, plan["schema"], plan["table"])
    finally:
        try:
            db.close()
        except Exception:  # noqa: BLE001
            pass
    if layout is None:
        raise ValidationException("Bảng nguồn không còn đủ điều kiện đọc theo ROWID (cấu trúc hoặc row movement đã đổi).")
    if layout["scopes"] != {k: int(v) for k, v in expected.items()}:
        changed = sorted(set(layout["scopes"].items()) ^ {(k, int(v)) for k, v in expected.items()})
        raise ValidationException(
            "Cấu trúc vật lý của bảng nguồn đổi trong lúc đọc (partition/DATA_OBJECT_ID): "
            + ", ".join(str(k) for k, _v in changed[:6])
        )


async def verify_oracle_rowid_topology(source_conn, plan: dict[str, Any]) -> None:
    """Same partitions, same DATA_OBJECT_IDs and still no row movement, or raise."""
    import asyncio

    await asyncio.to_thread(_verify_sync, source_conn, plan)
