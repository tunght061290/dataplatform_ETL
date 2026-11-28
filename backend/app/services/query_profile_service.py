"""T1.1 — Query Profile capture + retrieval.

Wraps StarRocks `EXPLAIN ANALYZE` to capture a textual execution plan + rough
operator-tree parse. JSON parse is best-effort — when it fails, the raw text is
still useful for the UI's "Raw" tab.

Operator tree shape (returned to frontend):
    {
        "nodes": [
            {"id": "0", "name": "HASH JOIN", "rows": 1000, "time_ms": 42, "children": ["1", "2"]},
            ...
        ],
        "root_id": "0"
    }

The parser is intentionally naive — line-based with indentation tracking. This
fits StarRocks 3.x EXPLAIN ANALYZE output and is good enough for the MVP visual
operator tree. A more rigorous parser can be added later if EXPLAIN format
changes or richer metrics are needed.
"""
from __future__ import annotations

import re
import uuid
from typing import Any, Optional

import structlog
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_starrocks_engine
from app.core.exceptions import AppException
from app.models.query_profile import QueryProfile

logger = structlog.get_logger(__name__)


class ProfileCaptureError(AppException):
    status_code = 500
    error_code = "profile_capture_failed"


# ─── Parser ──────────────────────────────────────────────────────────────


_NODE_LINE = re.compile(
    r"""
    ^(?P<indent>\s*)
    (?:\d+:)?\s*                       # optional 'N:' prefix
    (?P<name>[A-Z][A-Z_ \-]+?[A-Z])    # operator name (uppercase words)
    (?:\s*\((?P<detail>[^)]*)\))?       # optional "(detail)" suffix
    \s*$
    """,
    re.VERBOSE,
)
# [AUDIT 2026-07-14] StarRocks 4.x EXPLAIN ANALYZE dùng ANSI color escape codes
# + tree-drawing chars (│ ├── └──) + section headers "Fragment N". Parser cũ
# (chỉ khớp legacy 3.x indent-based) miss hết → FE hiện "Không parse được tree".
_ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")
_TREE_NODE_LINE = re.compile(
    r"""
    ^(?P<pre>[\s│├└─]*?)                                    # tree decorations before connector
    (?P<connector>└──|├──)
    \s*
    (?P<name>[A-Z][A-Z0-9_]*(?:\s+[A-Z][A-Z0-9_]*)*)        # OPERATOR_NAME (uppercase, maybe multi-word)
    (?:\s*\(id=(?P<id>\d+)\))?                              # optional (id=N)
    (?:\s*\[(?P<tag>[^\]]+)\])?                             # optional [TAG] like [GATHER]
    \s*$
    """,
    re.VERBOSE,
)
_FRAGMENT_LINE = re.compile(r"^Fragment\s+(?P<num>\d+)\s*$")
_TOTAL_TIME_LINE = re.compile(
    r"\bTotalTime\s*[:=]\s*(\d+(?:\.\d+)?)\s*(ns|us|ms|s)\b", re.IGNORECASE
)
_OUTPUT_ROWS_LINE = re.compile(r"\bOutputRows\s*[:=]\s*(\d+)", re.IGNORECASE)
_ROWS_LINE = re.compile(r"cardinality[:=]\s*(\d+)", re.IGNORECASE)
_TIME_LINE = re.compile(
    r"(?:operator\w*total\w*time|exec\w*time|time)\s*[:=]\s*"
    r"(\d+(?:\.\d+)?)\s*(ms|us|ns|s)\b",
    re.IGNORECASE,
)
# Numeric stats (StarRocks EXPLAIN ANALYZE conventions). Best-effort — any
# variant the parser doesn't recognize stays absent.
_BYTES_LINE = re.compile(
    r"(?:bytes[_\s]?scanned|scan[_\s]?bytes|read[_\s]?bytes|"
    r"actualReadBytes)\s*[:=]\s*(\d+)",
    re.IGNORECASE,
)
_SPILL_LINE = re.compile(
    r"(?:memory[_\s]?spill\w*|spill[_\s]?bytes|actual\w*Spill\w*)\s*[:=]\s*(\d+)",
    re.IGNORECASE,
)
# Partition pruning shows as "partitions: 5/10" or "scanned_partitions=5,
# total_partitions=10".
_PART_FRAC_LINE = re.compile(
    r"partitions?\s*[:=]\s*(\d+)\s*/\s*(\d+)", re.IGNORECASE,
)
_PART_SCANNED = re.compile(
    r"scanned[_\s]?partitions?\s*[:=]\s*(\d+)", re.IGNORECASE,
)
_PART_TOTAL = re.compile(
    r"total[_\s]?partitions?\s*[:=]\s*(\d+)", re.IGNORECASE,
)


def _to_ms(value: float, unit: str) -> float:
    u = unit.lower()
    if u == "ms":
        return value
    if u == "us":
        return value / 1000.0
    if u == "ns":
        return value / 1_000_000.0
    if u == "s":
        return value * 1000.0
    return value


def _extract_metrics(line: str, node: dict[str, Any]) -> None:
    """Attach best-effort metrics từ 1 dòng vào node hiện tại (nhiều pattern
    trên cùng dòng đều apply — vd `TotalTime: 1.4ms [CPUTime: 500us]`)."""
    if rm := _OUTPUT_ROWS_LINE.search(line):
        node.setdefault("rows", int(rm.group(1)))
    elif rm := _ROWS_LINE.search(line):
        node.setdefault("rows", int(rm.group(1)))
    if tm := _TOTAL_TIME_LINE.search(line):
        val = float(tm.group(1))
        unit = tm.group(2)
        node.setdefault("time_ms", _to_ms(val, unit))
        node.setdefault("time_label", f"{val} {unit}")
    elif tm := _TIME_LINE.search(line):
        val = float(tm.group(1))
        unit = tm.group(2)
        node.setdefault("time_ms", _to_ms(val, unit))
        node.setdefault("time_label", f"{val} {unit}")
    if bm := _BYTES_LINE.search(line):
        node.setdefault("bytes_scanned", int(bm.group(1)))
    if sm := _SPILL_LINE.search(line):
        node.setdefault("memory_spill_bytes", int(sm.group(1)))
    if pf := _PART_FRAC_LINE.search(line):
        node.setdefault("partitions_scanned", int(pf.group(1)))
        node.setdefault("partitions_total", int(pf.group(2)))
    else:
        if ps := _PART_SCANNED.search(line):
            node.setdefault("partitions_scanned", int(ps.group(1)))
        if pt := _PART_TOTAL.search(line):
            node.setdefault("partitions_total", int(pt.group(1)))


def parse_plan_text(text_plan: str) -> dict[str, Any]:
    """Best-effort parse of EXPLAIN ANALYZE text into operator tree.

    Hỗ trợ 2 format:
    - StarRocks 3.x: indent-based, dòng operator dạng `[N:] NAME (detail)`.
    - StarRocks 4.x: tree-drawing chars `└── ├──`, ANSI color escapes,
      section headers `Fragment N`, metrics `TotalTime` / `OutputRows`.

    Extracts per-node: rows, time_ms (+ time_label), bytes_scanned,
    memory_spill_bytes, partitions_scanned / partitions_total. Computes the
    plan-level total_time_ms (sum of per-node time_ms) and flags
    bottleneck=True when a node's time exceeds 40% of total.
    """
    # Strip ANSI color codes (SR 4.x). No-op cho legacy plans.
    plan = _ANSI_RE.sub("", text_plan or "")

    nodes: list[dict[str, Any]] = []
    stack: list[tuple[int, int]] = []  # (depth_col, node_index)

    for raw_line in plan.splitlines():
        # 1) Fragment header (SR 4.x) — treat as top-level pseudo-node, reset stack.
        fm = _FRAGMENT_LINE.match(raw_line.strip())
        if fm:
            node = {
                "id": str(len(nodes)),
                "name": f"Fragment {fm.group('num')}",
                "detail": None,
                "children": [],
            }
            nodes.append(node)
            stack = [(-1, len(nodes) - 1)]
            continue

        # 2) Tree-connector operator line (SR 4.x).
        tm = _TREE_NODE_LINE.match(raw_line)
        if tm:
            depth = tm.start("connector")
            node = {
                "id": str(len(nodes)),
                "name": tm.group("name").strip(),
                "detail": (tm.group("tag") or "").strip() or None,
                "children": [],
            }
            nodes.append(node)
            while stack and stack[-1][0] >= depth:
                stack.pop()
            if stack:
                nodes[stack[-1][1]]["children"].append(node["id"])
            stack.append((depth, len(nodes) - 1))
            continue

        # 3) Legacy indent-based operator line (SR 3.x).
        m = _NODE_LINE.match(raw_line)
        if m:
            indent = len(m.group("indent"))
            node = {
                "id": str(len(nodes)),
                "name": m.group("name").strip(),
                "detail": (m.group("detail") or "").strip() or None,
                "children": [],
            }
            nodes.append(node)
            while stack and stack[-1][0] >= indent:
                stack.pop()
            if stack:
                nodes[stack[-1][1]]["children"].append(node["id"])
            stack.append((indent, len(nodes) - 1))
            continue

        # 4) Metric / stat line — attach to last node.
        if nodes:
            _extract_metrics(raw_line, nodes[-1])

    # Bottleneck flagging — >40% of total. Use plan-level sum of leaf+inner
    # times; if EXPLAIN ANALYZE didn't surface times the field stays absent
    # and FE simply renders nothing special.
    total_ms = sum(float(n.get("time_ms") or 0.0) for n in nodes)
    if total_ms > 0:
        threshold = 0.4 * total_ms
        for n in nodes:
            t = float(n.get("time_ms") or 0.0)
            if t >= threshold:
                n["bottleneck"] = True
                n["time_pct"] = round(100.0 * t / total_ms, 1)
            elif t > 0:
                n["time_pct"] = round(100.0 * t / total_ms, 1)

    # [AUDIT 2026-07-14] SR 4.x xuất nhiều `Fragment N` là các subtree độc lập
    # trong plan (Fragment i thường feed Fragment j qua EXCHANGE/DATA_STREAM_SINK
    # cùng id). FE PlanGraph chỉ walk từ 1 root_id → nếu >1 Fragment mà ta
    # không dựng root chung thì các subtree ngoài Fragment 0 sẽ ẩn.
    # Chỉ synthesize khi thấy dấu hiệu SR 4.x (có Fragment N node) — tránh
    # phá test/plan legacy 3.x nơi top-level nhiều nodes là hợp lệ.
    has_fragments = any(n["name"].startswith("Fragment ") for n in nodes)
    top_level = [n for n in nodes if all(n["id"] not in x["children"] for x in nodes)]
    if has_fragments and len(top_level) > 1:
        synthetic = {
            "id": str(len(nodes)),
            "name": "Query Plan",
            "detail": None,
            "children": [n["id"] for n in top_level],
        }
        nodes.append(synthetic)
        root_id = synthetic["id"]
    else:
        root_id = nodes[0]["id"] if nodes else None
    return {
        "nodes": nodes,
        "root_id": root_id,
        "total_time_ms": total_ms if total_ms > 0 else None,
    }


# ─── Capture (call StarRocks EXPLAIN ANALYZE) ──────────────────────────


async def capture_profile(sql: str) -> tuple[str, dict[str, Any]]:
    """Run EXPLAIN ANALYZE on StarRocks and return (raw_text, parsed_tree).

    Important: EXPLAIN ANALYZE *executes* the query. Caller must enforce its
    own auth + auto-LIMIT before calling here. This is a low-level capture.
    """
    engine = get_starrocks_engine()
    if engine is None:
        raise ProfileCaptureError("STARROCKS_URL chưa configured")

    explain_sql = f"EXPLAIN ANALYZE {sql.rstrip(';')}"
    try:
        async with engine.connect() as conn:
            result = await conn.execute(text(explain_sql))
            rows = result.fetchall()
    except Exception as exc:
        logger.warning("explain_analyze_failed", error=str(exc))
        raise ProfileCaptureError(f"EXPLAIN ANALYZE failed: {exc}") from exc

    # StarRocks returns one row per line of the plan text.
    raw_text = "\n".join(str(r[0]) for r in rows if r[0] is not None)
    parsed = parse_plan_text(raw_text)
    return raw_text, parsed


# ─── Persist / fetch ───────────────────────────────────────────────────


async def save_profile(
    session: AsyncSession,
    *,
    query_id: uuid.UUID,
    plan_text: str,
    profile_json: dict[str, Any],
    bytes_scanned: Optional[int] = None,
    rows_in: Optional[int] = None,
    rows_out: Optional[int] = None,
) -> QueryProfile:
    """Upsert a profile row keyed by query_id. PK conflict → update in place."""
    existing = await session.get(QueryProfile, query_id)
    if existing is None:
        row = QueryProfile(
            query_id=query_id,
            plan_text=plan_text,
            profile_json=profile_json,
            bytes_scanned=bytes_scanned,
            rows_in=rows_in,
            rows_out=rows_out,
        )
        session.add(row)
    else:
        existing.plan_text = plan_text
        existing.profile_json = profile_json
        if bytes_scanned is not None:
            existing.bytes_scanned = bytes_scanned
        if rows_in is not None:
            existing.rows_in = rows_in
        if rows_out is not None:
            existing.rows_out = rows_out
        row = existing
    await session.flush()
    return row


async def get_profile(
    session: AsyncSession, query_id: uuid.UUID
) -> Optional[QueryProfile]:
    return await session.get(QueryProfile, query_id)
