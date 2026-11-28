"""Pipeline Wizard v2 mapping rules — D-038 Step 4 (Phase 3.7b).

Pure functions to transform source table names into sink table names
using a declarative rule list. Used in two paths:

1. Live preview during wizard Step 4 (>10 tables → global rules mode).
2. At pipeline persist time, when user clicks "Auto-Map All" in
   per-table grid mode, the backend can re-apply rules deterministically
   if FE only sends rules (legacy behavior keeps sending explicit
   `sink_table` per row — re-apply only when sink missing).

Supported rule kinds (apply in order):
    - {"kind": "strip_prefix",   "value": "tbl_"}
    - {"kind": "add_suffix",     "value": "_raw"}
    - {"kind": "lowercase"}
    - {"kind": "replace_regex",  "pattern": "^old_", "replacement": "new_"}

Unknown kinds and malformed entries are skipped silently (preview must
never throw). Invalid regex patterns are also ignored so a half-typed
rule does not break the live preview.
"""
from __future__ import annotations

import re
from typing import Any, Iterable


def apply_mapping_rules(source_table: str, rules: Iterable[dict[str, Any]] | None) -> str:
    """Apply rules to a single source_table name and return sink_table.

    Rules are applied in order. Empty/None rules → source_table unchanged.
    """
    if not source_table:
        return source_table
    result = source_table
    if not rules:
        return result
    for rule in rules:
        if not isinstance(rule, dict):
            continue
        kind = rule.get("kind")
        if kind == "strip_prefix":
            value = rule.get("value") or ""
            if value and result.startswith(value):
                result = result[len(value):]
        elif kind == "add_suffix":
            value = rule.get("value") or ""
            if value:
                result = result + value
        elif kind == "lowercase":
            result = result.lower()
        elif kind == "replace_regex":
            pattern = rule.get("pattern") or ""
            replacement = rule.get("replacement", "")
            if not pattern:
                continue
            try:
                result = re.sub(pattern, replacement, result)
            except re.error:
                # Invalid regex — skip to keep preview resilient.
                continue
        # Unknown kind → skip silently.
    return result


def preview_mapping(
    source_tables: Iterable[str],
    rules: Iterable[dict[str, Any]] | None,
    max_rows: int = 5,
) -> list[dict[str, str]]:
    """Return a bounded preview list of {source, sink} pairs.

    Order preserved. max_rows caps the result so the API stays predictable.
    """
    out: list[dict[str, str]] = []
    for src in source_tables:
        if len(out) >= max_rows:
            break
        if not isinstance(src, str) or not src:
            continue
        out.append({"source": src, "sink": apply_mapping_rules(src, rules)})
    return out
