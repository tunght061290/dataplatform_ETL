"""Direct snapshot-folder loader for the Iceberg lake.

Same contract as the SS loader (`load_snapshot`, `inspect_snapshot`,
`file_observations`, the result/progress shapes) so the worker task is shared;
the SingleStore staging tables are replaced by open Iceberg transactions
(`snapshot_iceberg`). Stages, as on SS:

1. **load** — each CSV is read once over SFTP into its Raw/Current/History
   transactions. A bad CSV is recorded and skipped; its siblings go on.
2. **publish** — the staged tables are committed, together with their DQ rows,
   so every Current table flips to the new snapshot at the end of the load.
3. **reconcile** — StarRocks counts Raw, Current and the History slice; all
   three must equal the CSV rows, or the snapshot is not reported successful.
"""
from __future__ import annotations

from datetime import datetime
from typing import Any, Callable

from app.services.snapshot_remote import SnapshotRemote, remote_join
from app.services.snapshot_contract import (  # noqa: F401 — re-exported
    DATA_SUFFIX,
    SnapshotSourceConfig,
    PreparedSnapshot,
    SnapshotCanceledError,
    SnapshotLoadError,
    SnapshotTargetConfig,
    raise_if_canceled,
)
from app.services.snapshot_iceberg import (
    StagedTable,
    count_rows,
    dq_fields,
    ensure_table,
    existing_current_tables,
    history_fields,
    raw_fields,
    read_rows,
    replace_rows,
    run_fields,
    stage_csv,
    typed_fields,
)
from app.services.snapshot_inspect import inspect_snapshot  # noqa: F401
from app.services.snapshot_progress import LoadTracker, file_observations  # noqa: F401


def _eq(column: str, value: Any):
    from pyiceberg.expressions import EqualTo
    return EqualTo(column, value)


def _and(*parts):
    from pyiceberg.expressions import And
    return And(*parts)


def _save_run(target: SnapshotTargetConfig, prepared: PreparedSnapshot, *, status: str,
              started: datetime, completed: datetime | None = None, source_count=None,
              target_count=None, dq_count=None, recon_status=None, recon_mismatch=None,
              error: str | None = None) -> None:
    row = (
        prepared.snapshot_key, prepared.window, status, prepared.table_count,
        prepared.column_count, source_count, target_count, dq_count, prepared.schema_hash,
        started, completed, error, recon_status, recon_mismatch,
    )
    replace_rows(target.database, target.run_table, run_fields(), [row],
                 _eq("SNAPSHOT_KEY", prepared.snapshot_key))


def _already_succeeded(target: SnapshotTargetConfig, prepared: PreparedSnapshot) -> dict | None:
    rows = read_rows(target.database, target.run_table, _eq("SNAPSHOT_KEY", prepared.snapshot_key))
    old = rows[0] if rows else None
    if not old or old.get("STATUS") != "success":
        return None
    source_total = int(old.get("SOURCE_ROW_COUNT") or 0)
    target_total = int(old.get("TARGET_ROW_COUNT") or 0)
    return {
        "status": "already_succeeded", "snapshot": prepared.snapshot_key,
        "target_database": target.database, "raw_database": target.resolved_raw_database,
        "raw_table_name_mode": target.raw_table_name_mode, "source_code": target.source_code,
        "run_scope": "all_files", "selected_tables": [], "table_count": prepared.table_count,
        "column_count": prepared.column_count, "source_row_count": source_total,
        "target_row_count": target_total, "diff_count": source_total - target_total,
        "dq_error_count": int(old.get("DQ_ERROR_COUNT") or 0),
        "reconciliation_status": old.get("RECON_STATUS") or (
            "MATCH" if source_total == target_total else "MISMATCH"),
        "reconciliation_mismatch_count": int(old.get("RECON_MISMATCH_COUNT") or 0),
    }


def _validate_table_set(target: SnapshotTargetConfig, metadata: dict[str, list]) -> None:
    """A source table that disappeared or was renamed is breaking drift."""
    expected = {target.current_table(table).casefold() for table in metadata}
    removed = sorted(existing_current_tables(target.database, target.current_prefix) - expected)
    if removed:
        raise RuntimeError(
            "Metadata đã bỏ/đổi tên bảng đang tồn tại; cần phê duyệt schema drift: "
            + ", ".join(removed[:20])
        )


def _stage_all(source: SnapshotSourceConfig, prepared: PreparedSnapshot,
               target: SnapshotTargetConfig, track: LoadTracker, cancel_check) -> dict:
    staged: dict[str, StagedTable] = {}
    track.emit("loading_raw")
    contract = source.contract
    with SnapshotRemote(host=source.host, port=source.port, username=source.username,
                   password=source.password, timeout=source.timeout,
                   expected_fingerprint=source.ssh_fingerprint) as remote:
        for index, (table, metadata) in enumerate(track.active.items(), 1):
            raise_if_canceled(cancel_check)
            source_file = f"{prepared.snapshot_key}/{table}.csv"
            base = sum(track.source_counts.values())
            try:
                unit = StagedTable(
                    ensure_table(target.resolved_raw_database, target.raw_table(table), raw_fields(metadata)),
                    ensure_table(target.database, target.current_table(table), typed_fields(metadata)),
                    (
                        ensure_table(target.database, target.history_table(table), history_fields(metadata))
                        if target.keep_history else None
                    ),
                    _and(_eq("DAY_KEY", prepared.snapshot_key[:8]), _eq("SOURCE_FILE", source_file)),
                )
                with remote.open_text(
                    remote_join(prepared.source_path, f"{table}{DATA_SUFFIX}"),
                    encoding=contract.encoding,
                ) as stream:
                    stage_csv(
                        stream, table=table, metadata=metadata, staged=unit,
                        delimiter=contract.delimiter, null_marker=contract.null_marker,
                        snapshot_key=prepared.snapshot_key,
                        current_name=target.current_table(table), source_file=source_file,
                        cancel_check=cancel_check,
                        on_progress=lambda rows, table=table, index=index, base=base: track.emit(
                            "loading_raw", current_table=table, stage_completed=index - 1,
                            rows_read=base + rows, file_state="loading",
                            file_details={"phase": "loading", "source_rows": rows}),
                    )
            except SnapshotCanceledError:
                raise
            except Exception as exc:  # one malformed CSV must not stop its siblings
                track.fail(table, "loading_raw", exc, index=index)
                continue
            staged[table] = unit
            track.source_counts[table] = unit.rows
            track.dq_by_table[table] = unit.dq
            track.emit("loading_typed", current_table=table, stage_completed=index,
                       file_state="loading",
                       file_details={"phase": "typed_loaded", "source_rows": unit.rows,
                                     "staged_rows": unit.rows, "dq_error_count": len(unit.dq)})
    return staged


def _publish_all(prepared, target, track: LoadTracker, staged: dict, cancel_check) -> None:
    track.emit("publishing")
    for index, (table, unit) in enumerate(staged.items(), 1):
        raise_if_canceled(cancel_check)
        try:
            unit.publish()
            replace_rows(target.database, target.dq_table, dq_fields(), unit.dq,
                         _and(_eq("SNAPSHOT_ID", prepared.snapshot_key),
                              _eq("TABLE_NAME", target.current_table(table))))
        except Exception as exc:  # noqa: BLE001
            track.fail(table, "publishing", exc, index=index)
            continue
        track.published.append(table)
        track.emit("publishing", current_table=table, stage_completed=index, file_state="loading",
                   file_details={"phase": "published", "source_rows": unit.rows,
                                 "current_rows": unit.rows, "dq_error_count": len(unit.dq)})


def _reconcile(prepared, target, track: LoadTracker) -> None:
    track.emit("reconciling")
    for index, table in enumerate(track.published, 1):
        expected = track.source_counts[table]
        try:
            raw = count_rows(target.resolved_raw_database, target.raw_table(table))
            current = count_rows(target.database, target.current_table(table))
            history = (
                count_rows(target.database, target.history_table(table),
                           "DAY_KEY=%s AND SOURCE_FILE=%s",
                           (prepared.snapshot_key[:8], f"{prepared.snapshot_key}/{table}.csv"))
                if target.keep_history else None
            )
        except Exception as exc:  # noqa: BLE001
            track.fail(table, "reconciling", exc, state="mismatch", index=index)
            continue
        matched = raw == current == expected and (history is None or history == expected)
        item = {"table": table, "source_rows": expected, "raw_rows": raw, "current_rows": current,
                "history_rows": history, "dq_error_count": len(track.dq_by_table.get(table, [])),
                "matched": matched}
        track.reconciliation.append(item)
        track.target_total += current
        if not matched:
            track.file_errors[table] = {
                "stage": "reconciling", "state": "mismatch",
                "message": f"Đối soát MISMATCH: source={expected}, raw={raw}, "
                           f"current={current}, history={history}",
            }
        track.emit("reconciling", current_table=table, stage_completed=index,
                   file_state="reconciled" if matched else "mismatch",
                   file_error=None if matched else track.file_errors[table]["message"],
                   file_details={**item, "phase": "reconciled"})


def recover_published_snapshot(
    prepared: PreparedSnapshot,
    target: SnapshotTargetConfig,
    lakehouse_url: str | None = None,
    *,
    count: Callable[..., int] | None = None,
    runs: Callable[..., list] | None = None,
) -> dict[str, Any]:
    """Per-table figures of a snapshot the run table already records as published.

    Same contract as the SingleStore loader's: a run that died after the
    snapshot's success was committed and before the platform stored each
    file's figures leaves a rerun with nothing to audit with. Each table's
    History slice of this snapshot holds exactly the rows that run published
    and reconciled; while the snapshot is still the newest one published, Raw
    and Current hold the same rows. The slices must add up to the recorded
    totals, or nothing is recovered. `lakehouse_url` is unused here (counts go
    through StarRocks).
    """
    count = count or count_rows
    successes = (runs or read_rows)(target.database, target.run_table, _eq("STATUS", "success"))
    run = next((r for r in successes if r.get("SNAPSHOT_KEY") == prepared.snapshot_key), None)
    if not run or run.get("RECON_STATUS") != "MATCH" or int(run.get("RECON_MISMATCH_COUNT") or 0) != 0:
        raise RuntimeError(
            f"Snapshot {prepared.snapshot_key} chưa được ghi nhận thành công và khớp; không khôi phục"
        )
    newest = max(str(r.get("SNAPSHOT_KEY")) for r in successes) == prepared.snapshot_key
    if not target.keep_history and not newest:
        raise RuntimeError(
            f"Snapshot {prepared.snapshot_key} không còn là bản mới nhất và pipeline không giữ "
            "lịch sử; không còn dữ liệu để khôi phục số liệu"
        )
    reconciliation: list[dict[str, Any]] = []
    for table in prepared.active_metadata:
        history = (
            count(target.database, target.history_table(table), "DAY_KEY=%s AND SOURCE_FILE=%s",
                  (prepared.snapshot_key[:8], f"{prepared.snapshot_key}/{table}.csv"))
            if target.keep_history
            else count(target.database, target.current_table(table))
        )
        raw = current = history
        if newest:
            raw = count(target.resolved_raw_database, target.raw_table(table))
            current = count(target.database, target.current_table(table))
        reconciliation.append({"table": table, "source_rows": history, "raw_rows": raw,
                               "current_rows": current, "history_rows": history,
                               "matched": raw == history and current == history, "recovered": True})
    total = sum(item["history_rows"] for item in reconciliation)
    if total != int(run.get("SOURCE_ROW_COUNT") or 0) or total != int(run.get("TARGET_ROW_COUNT") or 0):
        raise RuntimeError(
            f"Lát lịch sử của snapshot {prepared.snapshot_key} có {total} dòng, khác số đã ghi "
            f"(nguồn {run.get('SOURCE_ROW_COUNT')}, đích {run.get('TARGET_ROW_COUNT')}); không khôi phục"
        )
    return {
        "table_reconciliation": reconciliation,
        "table_rows": {item["table"]: item["source_rows"] for item in reconciliation},
        "reconciliation_mismatch_count": sum(1 for item in reconciliation if not item["matched"]),
        "recovered_from_target": True,
    }


def load_snapshot(
    source: SnapshotSourceConfig,
    prepared: PreparedSnapshot,
    target: SnapshotTargetConfig,
    lakehouse_url: str | None = None,
    *,
    force: bool = False,
    progress_callback: Callable[[dict[str, Any]], None] | None = None,
    cancel_check: Callable[[], bool] | None = None,
) -> dict[str, Any]:
    """Load one snapshot; ``lakehouse_url`` is unused (kept for the shared task)."""
    del lakehouse_url
    started = datetime.now()
    track = LoadTracker(prepared, target, progress_callback)
    stage = "connecting_target"
    raise_if_canceled(cancel_check)
    track.emit(stage)
    try:
        _validate_table_set(target, prepared.metadata)
        if not track.partial:
            previous = None if force else _already_succeeded(target, prepared)
            if previous:
                return previous
            _save_run(target, prepared, status="running", started=started)
        stage = "loading_raw"
        staged = _stage_all(source, prepared, target, track, cancel_check)
        stage = "publishing"
        _publish_all(prepared, target, track, staged, cancel_check)
        stage = "reconciling"
        _reconcile(prepared, target, track)
        if track.file_errors:
            mismatch = any(item["state"] == "mismatch" for item in track.file_errors.values())
            sample = next(iter(track.file_errors))
            summary = "; ".join(f"{t}: {e['message']}" for t, e in list(track.file_errors.items())[:3])
            if len(track.file_errors) > 3:
                summary += f"; và {len(track.file_errors) - 3} file khác"
            raise SnapshotLoadError(
                f"{len(track.file_errors)} file lỗi — {summary}", source_table=sample,
                stage=track.file_errors[sample]["stage"], file_errors=track.file_errors,
                partial_result=track.result(status="failed",
                                            reconciliation_status="MISMATCH" if mismatch else "PARTIAL"),
            )
        result = track.result(status="success", reconciliation_status="MATCH")
        track.emit("completed", stage_completed=len(track.active))
        if not track.partial:
            _save_run(target, prepared, status="success", started=started, completed=datetime.now(),
                      source_count=result["source_row_count"], target_count=result["target_row_count"],
                      dq_count=result["dq_error_count"], recon_status="MATCH", recon_mismatch=0)
        return result
    except SnapshotCanceledError as exc:
        exc.partial_result = track.result(status="canceled", reconciliation_status="NOT_COMPLETED")
        raise
    except Exception as exc:
        if isinstance(exc, SnapshotLoadError):
            error = exc
        else:
            track.file_errors.setdefault("*", {"stage": stage, "state": "load_failed",
                                               "message": str(exc)[:4000]})
            error = SnapshotLoadError(
                str(exc), source_table=None, stage=stage, file_errors=track.file_errors,
                partial_result=track.result(status="failed", reconciliation_status="NOT_COMPLETED"),
            )
        if not track.partial:
            failure = error.partial_result
            try:
                _save_run(target, prepared, status="failed", started=started, completed=datetime.now(),
                          source_count=failure.get("source_row_count"),
                          target_count=failure.get("target_row_count"),
                          dq_count=failure.get("dq_error_count"),
                          recon_status=failure.get("reconciliation_status"),
                          recon_mismatch=failure.get("reconciliation_mismatch_count"),
                          error=str(error)[:4000])
            except Exception:  # noqa: BLE001 — keep the real load error
                pass
        raise error from (None if error is exc else exc)
