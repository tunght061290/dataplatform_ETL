"""Stable, secret-free table contracts used by batch recovery and run history."""

from app.core.exceptions import ConflictException

TABLE_FIELDS = (
    "source_schema",
    "source_table",
    "sink_table",
    "sync_mode",
    "watermark_column",
    "watermark_initial",
    "where_filter",
    "field_mappings",
    "delete_handling",
    "watermark_value_kind",
    "partition_column",
    "partition_values",
    "partition_splits",
    "partition_lower_bound",
    "partition_upper_bound",
    "reader_parallelism",
    "numeric_profile",
    # A changed set (members, table name, period rule) is a different load.
    "source_set",
)


def table_contract(table):
    return {
        "id": str(table.id),
        **{key: getattr(table, key, None) for key in TABLE_FIELDS},
        "numeric_profile": {
            name: {k: value.get(k) for k in ("p", "s", "rounding_accepted")}
            for name, value in (getattr(table, "numeric_profile", None) or {}).get("columns", {}).items()
        } or None,
    }


def run_contract(pipe, tables):
    return {
        "version": pipe.version,
        "reader_budget": getattr(pipe, "parallelism", None),
        "source_connection_id": str(pipe.source_connection_id),
        "sink_database": pipe.sink_database,
        "sink_schema": pipe.sink_schema,
        "mapping_rules": getattr(pipe, "mapping_rules", None),
        "tables": [table_contract(table) for table in tables],
    }


def resolve_retry_tables(pipe, tables, parent, table_runs, only=None):
    """Never interpret a historical ordinal against today's configuration.

    ``only`` (pipeline table ids) narrows the retry to the tables the caller
    asked for; the others are neither retried nor checked, so a sibling that
    was repaired, removed or reconfigured since cannot widen or block it.
    """
    failed = [r for r in table_runs if r.status in {"failed", "skipped", "canceled"}]
    if not failed:
        raise ConflictException("Run này không có bảng chưa hoàn tất để chạy lại.")
    if only is not None:
        wanted = {str(i) for i in only}
        failed = [r for r in failed if str(r.pipeline_table_id) in wanted]
        if not failed:
            raise ConflictException(
                "Các bảng được yêu cầu chạy lại không còn ở trạng thái lỗi trong run gốc."
            )
    snapshot = (parent.run_metadata or {}).get("config_snapshot")
    current = {str(t.id): t for t in tables}
    original = {t["id"]: t for t in (snapshot or {}).get("tables", [])}
    if snapshot:
        from app.core.config import settings

        namespace_fields = ["source_connection_id", "sink_database"]
        # SingleStore uses the physical database, including snapshots from
        # before create/update agreed on the legacy `raw` schema alias.
        if settings.DATALAKE_DIALECT.lower() != "singlestore":
            namespace_fields.append("sink_schema")
        for key in namespace_fields:
            if str(snapshot.get(key)) != str(getattr(pipe, key)):
                raise ConflictException(
                    "Nguồn hoặc đích đã đổi sau run gốc. Hãy kiểm tra cấu hình và tạo lần chạy mới."
                )
        if "reader_budget" in snapshot and snapshot["reader_budget"] != getattr(pipe, "parallelism", None):
            raise ConflictException("Giới hạn đọc đã đổi sau run gốc. Hãy kiểm tra cấu hình và chạy mới.")
        if snapshot.get("mapping_rules") != getattr(pipe, "mapping_rules", None):
            raise ConflictException(
                "Quy tắc ánh xạ đã đổi sau run gốc. Hãy kiểm tra cấu hình và tạo lần chạy mới."
            )
    elif pipe.updated_at and parent.created_at and pipe.updated_at > parent.created_at:
        raise ConflictException(
            "Run cũ chưa lưu phiên bản cấu hình và pipeline đã được chỉnh sửa. Không thể xác minh phạm vi retry; hãy chọn bảng để chạy mới."
        )
    resolved = []
    for result in failed:
        identity = str(result.pipeline_table_id)
        table = current.get(identity)
        if table is None:
            raise ConflictException(
                f"Bảng {result.source_table} đã bị xóa hoặc thay thế sau run gốc. Không tự chuyển retry sang bảng khác."
            )
        if snapshot:
            old = original.get(identity)
            if old is None or any(
                old.get(k) != table_contract(table).get(k) for k in TABLE_FIELDS
                if k in old or k not in {"partition_splits", "partition_lower_bound", "partition_upper_bound", "reader_parallelism"}
            ):
                raise ConflictException(
                    f"Cách nạp hoặc phạm vi dữ liệu của bảng {result.source_table} đã thay đổi. Hãy kiểm tra cấu hình và chạy mới bảng này."
                )
        elif (result.source_schema, result.source_table) != (
            table.source_schema,
            table.source_table,
        ):
            raise ConflictException(
                "Danh tính bảng không khớp run gốc. Hãy tải lại pipeline."
            )
        resolved.append(table)
    return resolved



def requested_window(run, table):
    """The inclusive [lo, hi] a run was asked to load for `table`, or None.

    In order: the explicit range of a reload request; the window recorded at
    preparation; the table's dynamic slice re-cut for the run's date. Runs that
    finished before 01/10/2026 had `hi` overwritten with the target's MAX
    (`completed_at` without `committed_max`), so their recorded `hi` is not the
    request; the re-cut slice is accepted only if it starts where the run did.
    A `> MAX` cursor window (exclusive `lo`) has no fixed range: None.
    """
    from datetime import date
    from zoneinfo import ZoneInfo

    from app.core.config import settings
    from app.services.watermark_template import is_dynamic_watermark

    metadata = run.run_metadata or {}
    request = metadata.get("trigger_request") or {}
    for spec in request.get("backfill_tables") or []:
        if str(spec.get("table_id")) == str(table.id) and spec.get("backfill_from"):
            return str(spec["backfill_from"]), str(spec.get("backfill_to") or spec["backfill_from"])
    if request.get("backfill_from"):
        return str(request["backfill_from"]), str(request.get("backfill_to") or request["backfill_from"])
    window = (metadata.get("ingest_windows") or {}).get(table.sink_table) or {}
    if (
        window.get("mode") != "incremental"
        or window.get("lower_inclusive") is not True
        or window.get("lo") is None
        or window.get("watermark_column") not in (None, table.watermark_column)
    ):
        return None
    if window.get("hi") is not None and (
        "completed_at" not in window or "committed_max" in window
    ):
        return str(window["lo"]), str(window["hi"])
    expression = getattr(table, "watermark_initial", None) or ""
    if not is_dynamic_watermark(expression):
        return None
    from app.services.backfill_slices import slice_window

    try:
        run_date = (
            date.fromisoformat(metadata["run_date"])
            if metadata.get("run_date")
            else run.created_at.astimezone(ZoneInfo(settings.APP_TIMEZONE)).date()
        )
        lo, hi = slice_window(expression, run_date)
    except Exception:  # noqa: BLE001 — an unreadable legacy window replays nothing
        return None
    return (lo, hi) if lo == str(window["lo"]) else None


def _is_slice(pipe, table) -> bool:
    from app.services.watermark_template import is_dynamic_watermark

    return (
        (getattr(table, "sync_mode", None) or pipe.sync_mode) == "incremental"
        and bool(table.watermark_column)
        and is_dynamic_watermark(getattr(table, "watermark_initial", None) or "")
    )


def parent_window(pipe, parent, table):
    """The [lo, hi] `parent` was loading for `table`, or None for a cursor.

    A dynamic slice whose window the parent never recorded (it failed before
    preparation reached the table) is re-cut for the parent's own date. Retry
    refuses a table whose contract changed since the parent, so the expression
    is the one the parent ran with.
    """
    if (getattr(table, "sync_mode", None) or pipe.sync_mode) != "incremental":
        return None
    window = requested_window(parent, table)
    if window is not None or not _is_slice(pipe, table):
        return window
    from datetime import date
    from zoneinfo import ZoneInfo

    from app.core.config import settings
    from app.services.backfill_slices import slice_window

    metadata = parent.run_metadata or {}
    if (metadata.get("ingest_windows") or {}).get(table.sink_table):
        # Recorded but unreadable (a pre-01/10 window): not guessable.
        return None
    try:
        run_date = (
            date.fromisoformat(metadata["run_date"])
            if metadata.get("run_date")
            else parent.created_at.astimezone(ZoneInfo(settings.APP_TIMEZONE)).date()
        )
        return slice_window(table.watermark_initial, run_date)
    except Exception:  # noqa: BLE001 — refused by the caller as unknown
        return None


def unknown_slices(pipe, parent, tables):
    """Sliced tables whose parent slice cannot be told: retrying them would
    load whatever slice today resolves to instead of the one that failed."""
    return [t for t in tables if _is_slice(pipe, t) and parent_window(pipe, parent, t) is None]


def covers(outer, inner, kind) -> bool:
    """Whether the window `outer` includes every value of `inner`."""
    from app.services.backfill_slices import GRAIN, as_date

    if kind in GRAIN:
        try:
            return (
                as_date(outer[0], kind) <= as_date(inner[0], kind)
                and as_date(inner[1], kind) <= as_date(outer[1], kind)
            )
        except (TypeError, ValueError):
            pass
    values = [str(v) for v in (*outer, *inner)]
    shape = [tuple(i for i, c in enumerate(v) if not c.isdigit()) for v in values]
    if len({len(v) for v in values}) == 1 and len(set(shape)) == 1:
        # Fixed-width date-like text (20260927, 2026-09, 2026-09-27 00:00:00)
        # sorts as it reads, whatever the configured kind says.
        return values[0] <= values[2] and values[3] <= values[1]
    return tuple(values[:2]) == tuple(values[2:])


def retry_windows(pipe, parent, tables):
    """The range the parent run was loading, per retried table.

    A dynamic slice (`watermark_initial` Jinja) resolves from the day a run is
    prepared, so a retry left to resolve its own would load today's slice and
    never the one that failed; a backfill retried that way loaded the dynamic
    slice instead of the requested range. A `> MAX` cursor table resumes from
    its own committed cursor.
    """
    out = []
    for table in tables:
        window = parent_window(pipe, parent, table)
        if window is not None:
            out.append({
                "table_id": str(table.id),
                "backfill_from": window[0],
                "backfill_to": window[1],
            })
    return out
