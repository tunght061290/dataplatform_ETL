"""Bookkeeping of one snapshot load: counts, per-file errors, progress events.

Kept apart from the loader so the event and result shapes — which the worker
task, the pipeline run row and the UI all read — stay identical to the SS
deployment's.
"""
from __future__ import annotations

from datetime import datetime
from typing import Any, Callable

from app.services.hrm_snapshot_contract import PreparedSnapshot, SnapshotTargetConfig


class LoadTracker:
    def __init__(
        self,
        prepared: PreparedSnapshot,
        target: SnapshotTargetConfig,
        progress_callback: Callable[[dict[str, Any]], None] | None,
    ) -> None:
        self.prepared = prepared
        self.target = target
        self.callback = progress_callback
        self.active = prepared.active_metadata
        self.partial = bool(prepared.selected_tables)
        self.source_counts: dict[str, int] = {}
        self.dq_by_table: dict[str, list[tuple[Any, ...]]] = {}
        self.file_errors: dict[str, dict[str, str]] = {}
        self.published: list[str] = []
        self.reconciliation: list[dict[str, Any]] = []
        self.target_total = 0

    @property
    def all_dq(self) -> list[tuple[Any, ...]]:
        return [row for table in self.published for row in self.dq_by_table.get(table, [])]

    def emit(
        self,
        stage: str,
        *,
        current_table: str | None = None,
        stage_completed: int = 0,
        rows_read: int | None = None,
        file_state: str | None = None,
        file_error: str | None = None,
        file_details: dict[str, Any] | None = None,
    ) -> None:
        if self.callback is None:
            return
        matched = sum(1 for item in self.reconciliation if item.get("matched"))
        written = sum(self.source_counts.get(table, 0) for table in self.published)
        event = {
            "stage": stage,
            "current_table": current_table,
            "stage_completed": stage_completed,
            "stage_total": len(self.active),
            "rows_read": int(rows_read) if rows_read is not None else sum(self.source_counts.values()),
            "rows_written": int(self.target_total or written),
            "rows_errored": len(self.all_dq),
            "total_tables": len(self.active),
            "tables_succeeded": matched,
            "tables_failed": len(self.file_errors),
            "file_state": file_state,
            "file_error": file_error,
            "file_details": file_details or {},
        }
        # Progress is observability only; it must never abort a valid load.
        try:
            self.callback(event)
        except Exception:  # noqa: BLE001
            pass

    def fail(self, table: str, stage: str, exc: Exception | str, *, state: str = "load_failed",
             index: int = 0) -> None:
        self.file_errors[table] = {"stage": stage, "state": state, "message": str(exc)[:4000]}
        self.emit(stage, current_table=table, stage_completed=index, file_state=state,
                  file_error=str(exc), file_details={"phase": stage})

    def result(self, *, status: str, reconciliation_status: str) -> dict[str, Any]:
        source_total = sum(self.source_counts.values())
        return {
            "status": status,
            "snapshot": self.prepared.snapshot_key,
            "window": self.prepared.window,
            "target_database": self.target.database,
            "raw_database": self.target.resolved_raw_database,
            "raw_table_name_mode": self.target.raw_table_name_mode,
            "source_code": self.target.source_code,
            "run_scope": "selected_files" if self.partial else "all_files",
            "selected_tables": list(self.active),
            "table_count": len(self.active),
            "column_count": self.prepared.active_column_count,
            "source_row_count": source_total,
            "target_row_count": self.target_total,
            "diff_count": source_total - self.target_total,
            "dq_error_count": len(self.all_dq),
            "reconciliation_status": reconciliation_status,
            "reconciliation_mismatch_count": sum(
                1 for item in self.reconciliation if not item.get("matched")
            ),
            "table_reconciliation": self.reconciliation,
            "table_rows": self.source_counts,
            "file_errors": self.file_errors,
            "completed_at": datetime.now().astimezone().isoformat(),
        }


def file_observations(
    prepared: PreparedSnapshot,
    row_counts: dict[str, int] | None = None,
    table_reconciliation: list[dict[str, Any]] | None = None,
    *,
    record_state: str = "validated",
    error_table: str | None = None,
    error: str | None = None,
    error_tables: dict[str, dict[str, str]] | None = None,
) -> list[dict[str, Any]]:
    """Per-file registry rows (unchanged from SS)."""
    recon_by_table = {str(item.get("table")): item for item in (table_reconciliation or [])}
    result = []
    for table, metadata in prepared.active_metadata.items():
        name = f"{table}.csv"
        state = prepared.file_states[name]
        recon = recon_by_table.get(table, {})
        file_state = record_state
        message = None
        if recon:
            file_state = "reconciled" if recon.get("matched") else "mismatch"
        table_error = next(
            (value for key, value in (error_tables or {}).items() if key.casefold() == table.casefold()),
            None,
        )
        if table_error:
            file_state = table_error.get("state", "load_failed")
            message = table_error.get("message", "Không thể nạp file")[:4000]
        elif error_table and table.casefold() == error_table.casefold():
            file_state = "mismatch" if "MISMATCH" in (error or "") else "load_failed"
            message = (error or "Không thể nạp file")[:4000]
        result.append({
            "source_table": table,
            "file_name": name,
            "size_bytes": state.size_bytes,
            "row_count": (row_counts or {}).get(table),
            "column_count": len(metadata),
            "state": file_state,
            "error_message": message,
            "details": recon,
        })
    return result
