"""Platform ingest-metadata cols for batch Iceberg raw tables.

Implements FINAL_BATCH Section 65's contract: two audit cols surfaced on
every batched row so downstream verification + retry + late-arriving-fact
analysis can pin exactly which run wrote which rows.

Cols:
  _ingest_run_id  STRING  — deterministic per-run identifier
  _ingest_at      TIMESTAMP — SeaTunnel's local commit time

Wire-up is opt-in via `settings.BATCH_INGEST_METADATA_COLS_ENABLED` — see
config.py rationale block. Cost is one SeaTunnel Sql transform stage per
source table (`SELECT *, ... FROM <source>`) — negligible relative to
JDBC extract, Parquet encode, MinIO PUT. Adds two Iceberg cols on first
run (schema evolution or fresh CREATE); existing tables get the cols
back-filled with NULL for prior rows unless caller re-runs full load.
"""
from __future__ import annotations

from typing import Any

# Sentinel names — MUST match the Iceberg col names.  Downstream
# verification (Section 69) skips these in business fingerprints.
INGEST_RUN_ID_COL = "_ingest_run_id"
INGEST_AT_COL = "_ingest_at"


def metadata_col_names() -> tuple[str, str]:
    """Names of the two platform metadata cols.  Provided as a helper
    so tests + verification code don't hard-code the strings."""
    return INGEST_RUN_ID_COL, INGEST_AT_COL


def build_transform(
    *, source_table_name: str, result_table_name: str, run_id: str
) -> dict[str, Any]:
    """Return the SeaTunnel Sql-transform block that adds the two cols.

    `source_table_name` is the upstream (JDBC source) stream name;
    `result_table_name` is what the Iceberg sink downstream should read
    from.  Kept as a dict so the HOCON template renders it via the same
    `transforms` array loop as any future transforms.

    `run_id` is quoted verbatim into the SQL — callers MUST validate it
    upstream (UUID or `batch_r_<hex>`); this helper does not escape.
    """
    quoted_run_id = _sanitize_run_id(run_id)
    sql = (
        f"SELECT *, "
        f"'{quoted_run_id}' AS {INGEST_RUN_ID_COL}, "
        f"CURRENT_TIMESTAMP AS {INGEST_AT_COL} "
        f"FROM {source_table_name}"
    )
    return {
        "plugin_name": "Sql",
        "source_table_name": source_table_name,
        "result_table_name": result_table_name,
        "query": sql,
    }


def _sanitize_run_id(run_id: str) -> str:
    """Reject anything that could break out of the single-quoted SQL literal.

    Run IDs come from `uuid.uuid4().hex` or the Section 67.1 identifier
    `batch_r_<32 hex>_a_<n>` — both are hex + underscore + digits only.
    Guard against a caller passing raw user input.
    """
    if not run_id:
        raise ValueError("run_id must be non-empty")
    for ch in run_id:
        if not (ch.isalnum() or ch in "-_"):
            raise ValueError(
                f"run_id contains disallowed character {ch!r}; "
                "expected alphanumeric plus - _"
            )
    return run_id


def stage_names(base: str) -> tuple[str, str]:
    """Compute (source_stage, transform_stage) names for a table.

    Generator picks a stable `base` per table (e.g. `raw_0`); we return
    the source stage as-is and the transform stage suffixed `_enriched`
    so the HOCON DAG has stable + unique names across the pipeline.
    """
    return base, f"{base}_enriched"
