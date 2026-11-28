"""Batch source-schema policy read from ``pipelines.mapping_rules.schema``.

15/10: the wizard no longer asks how to treat new source columns — every
pipeline configured on the lake and SingleStore had picked "add them", and
Databricks/Stitch make the same choice without asking. New columns are
therefore added unless a pipeline explicitly says ``auto_update_schema:
false`` (still honoured when set through the API). Before this, a pipeline
saved without a policy (API-created, HRM snapshot) silently fell back to
"pause on new column", the opposite of what the wizard showed.

Breaking changes (drop / type change / NOT NULL tightening) always pause;
``on_breaking_change='version'`` is kept only for legacy full-load configs.
"""
from __future__ import annotations

from typing import Any

DEFAULT_AUTO_UPDATE_SCHEMA = True
DEFAULT_ON_BREAKING_CHANGE = "pause"


def read_schema_policy(mapping_rules: Any) -> tuple[bool, str]:
    """Return ``(auto_update_schema, on_breaking_change)`` for a pipeline."""
    rules = mapping_rules if isinstance(mapping_rules, dict) else {}
    schema = rules.get("schema")
    schema = schema if isinstance(schema, dict) else {}
    auto = schema.get("auto_update_schema")
    auto_update = DEFAULT_AUTO_UPDATE_SCHEMA if auto is None else bool(auto)
    on_break = schema.get("on_breaking_change") or DEFAULT_ON_BREAKING_CHANGE
    if on_break not in ("pause", "version"):
        on_break = DEFAULT_ON_BREAKING_CHANGE
    return auto_update, on_break
