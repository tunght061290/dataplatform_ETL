"""Dagster op `ingest_pipeline` — submit SeaTunnel job + poll status (M2-F).

run_config schema (do `pipeline_run_service.trigger()` build):
    ops:
      ingest_pipeline:
        config:
          pipeline_id: <uuid>
          pipeline_run_id: <uuid>
          seatunnel_config: <HOCON đã substitute password>
          sync_mode: full_load|incremental

Lifecycle:
1. Mark pipeline_runs.status='running' + started_at=now
2. SeaTunnel submit-job → seatunnel_job_id
3. Poll job-info mỗi `SEATUNNEL_POLL_INTERVAL_SEC` giây
4. Khi terminal (FINISHED/FAILED/CANCELED) → update status + rows_* + duration
5. Timeout `SEATUNNEL_JOB_TIMEOUT_SEC` → mark failed + raise

QUY TẮC:
- KHÔNG log seatunnel_config (chứa password plaintext sau substitute).
- DB update qua asyncpg trực tiếp (Dagster op không có FastAPI session scope).
- Op raise → Dagster mark step failed; trước khi raise đã update DB row failed.

Lưu ý: KHÔNG dùng `from __future__ import annotations` ở file này — Dagster
1.8 introspects `op` Config qua type hint runtime, future-annotations sẽ
biến `config: IngestPipelineConfig` thành string không resolve được.
"""
import asyncio
import contextlib
import functools
import json
import math
import re
import time
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Optional

import structlog
from dagster import Config, In, Nothing, OpExecutionContext, op

from app.core.config import settings
from app.integrations.seatunnel_client import (
    SeaTunnelClient,
    SeaTunnelClientError,
)
from app.integrations.iceberg_client import clear_full_load_fanout_targets
from orchestration.assets import _iceberg_publish as wap
from orchestration.assets import _numeric_guard_budget as _guard_budget
from orchestration.assets import _pipeline_run_db as db
from orchestration.assets import _source_session_gate as _gate
from orchestration.assets import _sync_flag
from orchestration.assets._singlestore_sink import (
    check_singlestore_atomic_publish_capacity,
    SingleStoreSchemaPreflightError,
    check_singlestore_pretruncate_health,
    prepare_singlestore_targets,
)
from orchestration.assets._schema_rebuild import (
    fail_pending_schema_rebuilds,
    promote_successful_schema_rebuilds,
)

log = structlog.get_logger(__name__)

# Status SeaTunnel coi như terminal
_TERMINAL_OK = {"FINISHED"}
_TERMINAL_FAIL = {"FAILED", "CANCELED"}
_TERMINAL = _TERMINAL_OK | _TERMINAL_FAIL

# Max length of error_message we store in pipeline_runs.error_message (the
# column is VARCHAR — keep stack traces from blowing it out). Detail logs are
# in Dagster's compute logs; this field is just the human-readable summary.
_ERR_MAX_LEN = 1500

_ORACLE_READ_TIMEOUT_RE = re.compile(
    r'"oracle\.(?:net\.READ_TIMEOUT|jdbc\.ReadTimeout)"\s*:\s*"(\d+)"'
)


def _effective_no_progress_timeout_sec(hocon: str) -> int:
    """Keep the worker watchdog longer than an intentional JDBC read wait.

    Oracle aggregate views may produce no row counters until their first fetch
    returns. A per-connection READ_TIMEOUT above the global no-progress limit
    would otherwise be impossible to use: the worker stops the job first.
    """
    configured = int(settings.SEATUNNEL_NO_PROGRESS_TIMEOUT_SEC)
    read_timeouts_ms = [
        int(value) for value in _ORACLE_READ_TIMEOUT_RE.findall(hocon or "")
    ]
    if not read_timeouts_ms:
        return configured
    read_wait_sec = math.ceil(max(read_timeouts_ms) / 1000)
    margin_sec = max(60, int(settings.SEATUNNEL_POLL_INTERVAL_SEC) * 2)
    return min(
        int(settings.SEATUNNEL_JOB_TIMEOUT_SEC),
        max(configured, read_wait_sec + margin_sec),
    )

# Pattern to pull out the sink table name from a JDBC INSERT statement that
# SeaTunnel echoes back inside the exception message. Best-effort: if no
# match, we just omit the table hint.
_INSERT_TABLE_RE = re.compile(
    r'INSERT\s+INTO\s+"([^"]+)"\."([^"]+)"\."([^"]+)"', re.IGNORECASE
)


def _summarize_seatunnel_error(err_text: str, status: str) -> str:
    """Prefer the database cause over JDBC's trailing SQL annotation."""
    from app.services.batch_failure import batch_error_message
    return batch_error_message(err_text) or f"SeaTunnel job {status}"


# Pattern → (label, hành động). Khi nhiều pattern khớp, pattern ĐẦU tiên thắng
# (đặt loại cụ thể trước loại chung). Để tránh false-positive, mỗi pattern
# phải đủ đặc trưng — vd "timeout" mỗi mình sẽ khớp luôn cả timeout sink HTTP
# vô tội (lineage emit), nên ta yêu cầu kèm signal kết nối DB.
_ERROR_HINTS: tuple[tuple[re.Pattern[str], str], ...] = (
    (
        re.compile(
            r"(?:Connection timed out|Socket read timed out|"
            r"ORA-03135|ORA-12170|Read timed out|"
            r"oracle\.net\.READ_TIMEOUT|"
            r"Communications link failure|connection has been closed)",
            re.IGNORECASE,
        ),
        "Kết nối JDBC hết thời gian chờ hoặc bị ngắt khi đọc/ghi dữ liệu. "
        "Đối chiếu stack lỗi để xác định nguồn hay đích; kiểm tra timeout "
        "thực tế trong cấu hình run, tải DB và execution plan của query. "
        "Với view tổng hợp, chia reader hoặc dùng IN-list vẫn có thể chạy "
        "chậm; cần đo từng predicate trước khi tăng concurrency/timeout.",
    ),
    (
        re.compile(r"ORA-00942|table or view does not exist", re.IGNORECASE),
        "Bảng/view không tồn tại trên Oracle (hoặc user không có quyền SELECT). "
        "Kiểm tra schema/tên + GRANT SELECT cho user pipeline.",
    ),
    (
        re.compile(r"ORA-01017|invalid username/password", re.IGNORECASE),
        "Sai username/password Oracle. "
        "Vào Connections → sửa credentials → Test connection.",
    ),
    (
        re.compile(r"ORA-12541|TNS:no listener|Connection refused", re.IGNORECASE),
        "Không kết nối được tới DB nguồn (listener tắt / sai host:port / "
        "firewall chặn). Test connection trong UI để xác nhận.",
    ),
    (
        re.compile(r"ORA-00936|missing expression|ORA-00904|invalid identifier",
                   re.IGNORECASE),
        "Query Oracle bị lỗi cú pháp (thường do where_filter sai hoặc "
        "watermark_column không tồn tại). Kiểm tra cấu hình bảng.",
    ),
    (
        re.compile(r"NoSuchTable|TABLE_NOT_FOUND", re.IGNORECASE),
        "Bảng đích Iceberg chưa được tạo (hoặc đã bị xoá ngoài kiểm soát). "
        "Chạy lại pipeline ở chế độ full_load để bootstrap.",
    ),
    (
        re.compile(r"OutOfMemoryError|java\.lang\.OutOfMemoryError",
                   re.IGNORECASE),
        "Worker hết RAM — bảng quá lớn cho fetch_size/parallelism hiện tại. "
        "Giảm batch_size hoặc tăng parallelism + partition_column.",
    ),
)


def _actionable_hint(err_text: str, root_line: str) -> str:
    """Trả gợi ý tiếng Việt cụ thể cho mỗi loại lỗi thường gặp. '' khi không
    nhận diện được — caller chỉ hiển thị nguyên văn lỗi gốc.

    Đọc CẢ stacktrace gốc lẫn root_line đã trích — vài lỗi (ORA-xxxxx) chỉ
    xuất hiện ở dòng giữa, không phải ở deepest Caused-by.
    """
    haystack = f"{root_line}\n{err_text}"
    for pat, hint in _ERROR_HINTS:
        if pat.search(haystack):
            return hint
    return ""


class BatchRunAlreadyActive(RuntimeError):
    pass


class RunCanceledByUser(RuntimeError):
    """The operator canceled the run; no further wave may be sent."""


class WaveNumericHealed(RuntimeError):
    """A checked column did not fit its type; the wave can be sent again.

    The read stopped on the first value that did not fit and nothing was
    published. The lake column that has to hold the value now has the
    measured type and ``patches`` re-type the checked expressions for the
    resend; the resend forks fresh WAP branches, so what the stopped read
    wrote is never published.
    """

    def __init__(self, message: str, patches: list[tuple], reset: Optional[dict] = None):
        super().__init__(message)
        self.patches = patches
        self.reset = reset or {}


class TableJobFailed(RuntimeError):
    """One table job of an independent run failed; its own tables are closed.

    Raised instead of finalizing the run: the other tables' jobs go on and
    the run is finalized by `_run_table_jobs` once every job has ended.
    """


class WaveRefusedBySource(RuntimeError):
    """The source refused this wave a session (ORA-02391 at connect).

    Raised instead of ending the run when the caller asked for it, so the
    wave can wait for the source and be sent again within the same run.
    """


async def _fence_stale_pipeline_jobs(
    context, client, cfg, job_name: str
) -> None:
    """Confirm obsolete writers are stopped BEFORE any target mutation.

    A duplicate delivery of this run is also unsafe: do not truncate and
    submit another writer while the original is still alive.
    """
    prefix = f"dp_pipeline_{cfg.pipeline_id[:8]}_"
    try:
        running = await client.list_running_jobs(strict=True)
        owned = [j for j in running if str(j.get("jobName") or "").startswith(prefix)]
        if any(
            str(j.get("jobName")) == job_name or str(j.get("jobName")).startswith(f"{job_name}_")
            for j in owned
        ):
            raise BatchRunAlreadyActive("Lần chạy này đã có job đang hoạt động; từ chối gửi trùng.")
        for job in owned:
            job_id = str(job.get("jobId") or "").strip()
            if not job_id:
                raise RuntimeError("Danh sách job thiếu định danh.")
            await client.stop_job_confirmed(job_id)
            context.log.warning(f"Đã xác nhận job cũ {job_id} dừng trước khi chuẩn bị dữ liệu đích.")
    except BatchRunAlreadyActive:
        raise
    except Exception as exc:
        raise RuntimeError(
            "BATCH_FENCE_UNCONFIRMED: Không xác nhận được job cũ đã dừng; "
            "chưa dọn dữ liệu hoặc gửi job mới."
        ) from exc


class IngestPipelineConfig(Config):
    pipeline_id: str
    pipeline_run_id: str
    seatunnel_config: str
    sync_mode: str = "full_load"
    # Exact physical table names selected by the API for this run.  None is
    # reserved for backward-compatible Dagster configs created before this
    # field existed; [] explicitly disables TRUNCATE for incremental/backfill.
    full_load_targets: Optional[list[str]] = None
    # ``namespace.table`` entries whose full-load is split into several JDBC
    # readers and Iceberg APPEND writers.  The worker clears each table once
    # before its wave; these must never use per-writer DROP_DATA.
    iceberg_full_load_fanout_targets: list[str] = []
    # Stable serving names retained while their `_vN` candidates load.
    atomic_publish_targets: list[str] = []
    # [2026-06-11 numeric fidelity] JSON guard plan cho slice lớn (full_load /
    # lần đầu) — trigger defer sang đây vì asset chạy async, full scan vài
    # phút OK. "" = không có gì cần guard. Chứa creds nguồn (như
    # seatunnel_config) → KHÔNG log.
    numeric_guard: str = ""
    # Worker-side, post-preflight cleanup for idempotent incremental APPEND.
    # JSON avoids a brittle nested Dagster config schema and contains no
    # credentials. Empty string means no bounded/tail cleanup is required.
    incremental_cleanup_plan: str = ""
    # One HOCON per wave. Zeta starts every source vertex at once, so a job
    # holds one session per table; where that exceeds what the source account
    # may hold, the tables are split across several jobs run back to back.
    # Empty keeps the historical single-job path using `seatunnel_config`.
    seatunnel_waves: list[str] = []
    # > 0: every wave is one table's own job, run side by side with at most
    # this many source readers at once, each published when it finishes
    # (`_run_table_jobs`). 0 keeps waves one after another.
    table_job_reader_budget: int = 0


def _configured_iceberg_fanout_targets(
    cfg: IngestPipelineConfig,
) -> list[tuple[str, str]]:
    targets: list[tuple[str, str]] = []
    for raw in cfg.iceberg_full_load_fanout_targets:
        namespace, separator, table = raw.partition(".")
        if not separator or not namespace or not table or "." in table:
            raise ValueError(f"Invalid Iceberg fan-out target: {raw!r}")
        targets.append((namespace, table))
    return sorted(set(targets))


def _iceberg_fanout_targets_for_hocon(
    cfg: IngestPipelineConfig, hocon: str
) -> list[tuple[str, str]]:
    """Select configured fan-out targets actually written by this wave."""
    configured = set(_configured_iceberg_fanout_targets(cfg))
    if not configured:
        return []
    document = json.loads(hocon)
    present = {
        (str(sink.get("namespace") or ""), str(sink.get("table") or ""))
        for sink in document.get("sink") or []
        if sink.get("plugin_name") == "Iceberg"
    }
    return sorted(configured & present)


def _iceberg_fanout_table_names(cfg: IngestPipelineConfig) -> list[str]:
    return [table for _namespace, table in _configured_iceberg_fanout_targets(cfg)]


async def _terminal_metric_snapshot(
    client: SeaTunnelClient,
    job_id: str,
    aggregate: dict[str, int],
    per_table: dict[str, dict[str, Any]],
) -> tuple[dict[str, int], dict[str, dict[str, Any]]]:
    """Best-effort final poll after STOP so cancel metrics are not stale."""
    try:
        info = await client.get_job_info(job_id)
    except SeaTunnelClientError:
        return aggregate, per_table
    if info.get("metrics"):
        aggregate = {**aggregate, **info["metrics"]}
    if info.get("table_metrics"):
        per_table = _merge_table_metrics(
            per_table, info["table_metrics"],
            terminal=info.get("status") in _TERMINAL_OK, job_id=job_id,
        )
    _log_unattributed_tables(job_id, info, per_table)
    return aggregate, per_table


def _log_unattributed_tables(
    job_id: str, info: dict[str, Any], per_table: dict[str, dict[str, Any]]
) -> None:
    """Record the raw counter paths when a table ends up without a source.

    Zeta discards a finished job's metrics within minutes, so by the time
    anyone investigates "why does this table say zero" the evidence is gone.
    Emitting the raw path lists here — only when something actually failed to
    attribute — leaves a trail without logging a payload every poll.
    """
    unattributed = sorted(
        str(item.get("sink_table"))
        for item in per_table.values()
        if not item.get("source_attributed")
    )
    if not unattributed:
        return
    raw_metrics = (info.get("raw") or {}).get("metrics") or {}
    source_paths = raw_metrics.get("TableSourceReceivedCount")
    sink_paths = raw_metrics.get("TableSinkWriteCount")
    log.warning(
        "seatunnel_metrics_unattributed",
        job_id=job_id,
        tables=unattributed,
        source_paths=sorted(source_paths) if isinstance(source_paths, dict) else None,
        sink_paths=sorted(sink_paths) if isinstance(sink_paths, dict) else None,
    )


def _merge_table_metrics(
    previous: dict[str, dict[str, Any]],
    current: dict[str, dict[str, Any]],
    *,
    terminal: bool = False,
    job_id: Optional[str] = None,
) -> dict[str, dict[str, Any]]:
    """Retain counters without losing an already measured source/sink pair.

    Zeta can remove a completed JDBC source before its physical sink counter.
    The extractor then fills ``rows_read`` from the sink for display and
    correctly marks it unattributed. Preserve the last *measured* pair
    separately: it is usable only after this same job FINISHED and the still
    attributed sink reports exactly the count measured with that source.
    """
    merged = {key: dict(value) for key, value in previous.items()}
    monotonic = {
        "rows_read", "rows_written", "rows_committed",
        "bytes_written", "bytes_committed",
    }
    for key, item in merged.items():
        if key not in current:
            item["missing_samples"] = int(item.get("missing_samples") or 0) + 1
    for key, value in current.items():
        item = merged.setdefault(key, {})
        incoming_pair = value.get("_last_trusted_counter_pair")
        incoming_pair = dict(incoming_pair) if isinstance(incoming_pair, dict) else None
        origin = str(job_id) if job_id is not None else value.get("_metric_job_id")
        if origin is None and incoming_pair is not None:
            origin = incoming_pair.get("job_id")
        prior_origin = item.get("_metric_job_id")
        prior_pair = item.get("_last_trusted_counter_pair")
        if prior_origin is None and isinstance(prior_pair, dict):
            prior_origin = prior_pair.get("job_id")
        # A retry of this same table is a different measurement. Its smaller
        # counters must never be maxed with a preceding job's completed load.
        if origin is not None and prior_origin != origin:
            item.clear()
        pair = item.get("_last_trusted_counter_pair")
        pair = dict(pair) if isinstance(pair, dict) else None
        if origin is not None and pair is not None and pair.get("job_id") != origin:
            pair = None
            item.pop("_last_trusted_counter_pair", None)
        item.pop("source_attribution_provenance", None)
        item["missing_samples"] = 0
        for field, raw in value.items():
            if field in monotonic:
                # Keep malformed counters malformed; coercing bool/float or
                # missing values here could manufacture valid terminal proof.
                prior = item.get(field)
                item[field] = (
                    max(prior, raw)
                    if type(prior) is int and prior >= 0
                    and type(raw) is int and raw >= 0 else raw
                )
            else:
                item[field] = raw
        item["_metric_job_id"] = origin
        # Do not let an omitted flag inherit attribution from an older poll.
        # In particular, rows_read can be a sink-derived display fallback.
        source = value.get("rows_read")
        sink = value.get("rows_written")
        item["source_attributed"] = value.get("source_attributed") is True and type(source) is int and source >= 0
        item["sink_attributed"] = value.get("sink_attributed") is True and type(sink) is int and sink >= 0
        if item["source_attributed"]:
            item["rows_read"] = source
        if item["sink_attributed"]:
            item["rows_written"] = sink
        measured = (
            item["source_attributed"] and item["sink_attributed"]
            and type(source) is int and source >= 0
            and type(sink) is int and sink >= 0
        )
        if measured:
            pair = {"source_count": source, "sink_count": sink,
                    "job_id": origin}
            item["_last_trusted_counter_pair"] = pair
        elif (
            terminal and not item["source_attributed"]
            and item["sink_attributed"] and pair is not None
            and type(sink) is int and sink >= 0
            and sink == pair["sink_count"] == item.get("rows_written")
            and origin is not None and pair.get("job_id") == origin
        ):
            # Restore the independently measured source, including a real
            # source/sink mismatch. Never turn the sink fallback into proof.
            item["rows_read"] = pair["source_count"]
            item["source_attributed"] = True
            item["source_attribution_provenance"] = "retained_pair_unchanged_terminal_sink"
    return merged


def _annotate_stable_table_completion(
    table_metrics: dict[str, dict[str, Any]],
    state: dict[str, tuple[int, int, int]],
    *,
    required_samples: int = 2,
) -> None:
    """Add a completion hint only after Zeta evicts the table pipeline.

    Some JDBC sinks publish ``TableSinkCommittedCount=0`` even after a very
    small writer has closed. QPS=0 alone is only a stall and must not publish
    a target. Require read==written and absence from the current per-table
    metrics map for multiple polls; Zeta removes completed short pipelines
    while the long sibling remains. DB-side validation still restricts this
    hint to catalog-confirmed full-load tables <=500K rows.
    """
    for key, metric in table_metrics.items():
        rows_read = int(metric.get("rows_read") or 0)
        rows_written = int(metric.get("rows_written") or 0)
        missing_samples = int(metric.get("missing_samples") or 0)
        eligible = (
            rows_read > 0
            and rows_read == rows_written
            and missing_samples >= required_samples
        )
        previous = state.get(key)
        if not eligible:
            state.pop(key, None)
            metric["stable_complete"] = False
            continue
        streak = missing_samples
        state[key] = (rows_read, rows_written, streak)
        metric["stable_complete"] = streak >= required_samples


# ─── Numeric fidelity guard (deferred từ trigger) ─────────────────────────


# How often a long pre-submit source query looks at whether its run was stopped,
# and how long a cancelled query may take to let go before the run stops anyway.
_STOP_POLL_SEC = 10
_CANCEL_GRACE_SEC = 30


async def _run_stopped(cfg: IngestPipelineConfig) -> Optional[str]:
    """'canceling' or 'closed' once the run must not go on, else None.

    A DB hiccup reads as "still going": stopping is only ever decided on an
    answer, never on the lack of one.
    """
    try:
        status = await db.run_still_open(cfg.pipeline_run_id)
    except Exception:  # noqa: BLE001
        return None
    if status is None:
        return "closed"
    return "canceling" if status == "canceling" else None


async def _raise_if_run_stopped(cfg: IngestPipelineConfig, step: str) -> None:
    stopped = await _run_stopped(cfg)
    if stopped:
        raise RunCanceledByUser(f"Run đã được dừng ({stopped}) trước bước {step}; không làm tiếp.")


# A source that drops the connection while SeaTunnel describes the query
# makes the submit fail with "Factory initialize failed" and no cause (08/10,
# BCSS.THIN: "No more data to read from socket"; the same submit went through
# five minutes later). No job exists yet and nothing was read or written, so
# sending it once more is safe.
_SUBMIT_RETRIES = 1
_SUBMIT_RETRY_PAUSE_SEC = 30


def _source_create_failed(message: str) -> bool:
    return "factory initialize failed" in (message or "").casefold()


async def _resolve_submit_hocon(cfg: IngestPipelineConfig, hocon: str) -> str:
    """Fill the job's credential placeholders in memory, just before submit.

    The run config Dagster stores holds only placeholders
    (app.services.pipeline_secrets); a job without any passes through.
    """
    from app.services.pipeline_secrets import (
        needs_resolution,
        resolve_sink_password,
        resolve_source_password,
        substitute_hocon_secrets,
    )

    if not needs_resolution(hocon):
        return hocon
    src_pwd = ""
    if "${SOURCE_PASSWORD}" in hocon:
        row = await db.load_source_connection_row(pipeline_id=cfg.pipeline_id)
        if row is None:
            raise RuntimeError(
                f"Không tìm thấy kết nối nguồn của pipeline {cfg.pipeline_id}"
            )
        src_pwd = resolve_source_password(
            db_type=str(row.get("db_type") or ""),
            encrypted_password=row.get("encrypted_password"),
            password_iv=row.get("password_iv"),
            extra=row.get("extra") or {},
        )
    sink_pwd = resolve_sink_password() if "${SINK_PASSWORD}" in hocon else ""
    return substitute_hocon_secrets(hocon, source_password=src_pwd, sink_password=sink_pwd)


async def _resolve_guard_conn_params(
    cfg: IngestPipelineConfig, conn_params: dict[str, Any],
) -> dict[str, Any]:
    """Attach the source password in memory to a numeric-guard connection.

    Plans carry ``connection_id`` and the address only; plans written before
    that (with a password) are used as they are.
    """
    if conn_params.get("password") is not None:
        return conn_params
    if not conn_params.get("connection_id") and not conn_params.get("host"):
        return conn_params
    row = await db.load_source_connection_row(
        pipeline_id=cfg.pipeline_id,
        connection_id=conn_params.get("connection_id") or None,
    )
    if row is None:
        return conn_params
    from app.core.security import decrypt_password

    resolved = dict(conn_params)
    for key, column in (("host", "host"), ("port", "port"),
                        ("service", "database_name"), ("user", "username")):
        if resolved.get(key) in (None, ""):
            resolved[key] = row.get(column)
    enc, iv = row.get("encrypted_password"), row.get("password_iv")
    if enc and iv:
        resolved["password"] = decrypt_password(bytes(enc), bytes(iv))
    return resolved


_SUBMIT_HEARTBEAT_INTERVAL_SEC = 30.0


async def _submit_job(
    context: OpExecutionContext,
    cfg: IngestPipelineConfig,
    client: SeaTunnelClient,
    hocon: str,
    job_name: str,
) -> str:
    """Submit a job; once more after a pause if SeaTunnel could not create its source.

    Keeps the run heartbeat fresh while waiting on a slow submit (e.g. SeaTunnel
    running `OracleCatalog.getTable()` across multiple partitions on a busy DB)
    so `orphan_run_sweeper` does not misclassify an in-flight submit as dead.
    """
    submit_hocon = await _resolve_submit_hocon(cfg, hocon)
    attempt = 0

    async def _pump_heartbeat() -> None:
        while True:
            await asyncio.sleep(_SUBMIT_HEARTBEAT_INTERVAL_SEC)
            try:
                await db.update_heartbeat(cfg.pipeline_run_id)
            except Exception:  # noqa: BLE001 — best-effort liveness tick
                pass

    while True:
        hb_task = asyncio.create_task(_pump_heartbeat())
        try:
            return await client.submit_job(submit_hocon, job_name=job_name)
        except SeaTunnelClientError as exc:
            attempt += 1
            if (
                attempt > _SUBMIT_RETRIES
                or not _source_create_failed(exc.message)
                or await db.is_cancel_requested(cfg.pipeline_run_id)
            ):
                raise
            context.log.warning(
                f"SeaTunnel không tạo được nguồn JDBC ({exc.message[:200]}); "
                f"chưa đọc hay ghi gì — gửi lại sau {_SUBMIT_RETRY_PAUSE_SEC}s"
            )
            waited = 0
            while waited < _SUBMIT_RETRY_PAUSE_SEC:
                await db.update_heartbeat(cfg.pipeline_run_id)
                step = min(15, _SUBMIT_RETRY_PAUSE_SEC - waited)
                await asyncio.sleep(step)
                waited += step
        finally:
            hb_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await hb_task


async def _cleanup_unconfirmed_submit(
    context: OpExecutionContext,
    cfg: IngestPipelineConfig,
    client: Any,
    job_name: str,
) -> None:
    """Record an unconfirmed submit so `batch_orphan_job_reaper` can stop it if
    SeaTunnel finishes creating the job minutes later, and stop it immediately
    if it has already appeared in `running-jobs`. Best-effort; never raises."""
    try:
        await db.record_abandoned_seatunnel_job(
            cfg.pipeline_run_id, job_name, reason="submit_unconfirmed"
        )
    except Exception as exc:  # noqa: BLE001
        context.log.warning(f"Không ghi được job_name submit quá hạn ({job_name}): {exc}")

    if not (hasattr(client, "list_running_jobs") and hasattr(client, "stop_job")):
        return
    try:
        running = await client.list_running_jobs()
        matched = [
            str(j.get("jobId") or "").strip()
            for j in running or []
            if str(j.get("jobName") or "") == job_name and str(j.get("jobId") or "").strip()
        ]
        for jid in matched:
            try:
                await client.stop_job(jid)
                context.log.warning(
                    f"Đã dừng ngay SeaTunnel job mồ côi {jid} ({job_name}) sau submit timeout."
                )
            except Exception as exc:  # noqa: BLE001
                context.log.warning(f"Không dừng ngay được job mồ côi {jid}: {exc}")
    except Exception as exc:  # noqa: BLE001
        context.log.warning(f"Không kiểm tra được job mồ côi sau submit timeout: {exc}")


async def _guard_query_until_stopped(
    cfg: IngestPipelineConfig,
    conn_params: dict,
    sql: str,
    abort: Optional[asyncio.Event] = None,
    timeout_sec: Optional[float] = None,
) -> tuple:
    """Run the guard scan, breaking it off as soon as the run is stopped.

    The scan may run for NUMERIC_GUARD_TIMEOUT_SEC inside a thread that never
    looked at the cancel flag: a run stopped in the UI (and later closed by the
    sweeper) kept scanning 217 GB at the source and, once done, would have
    rebuilt the target and submitted its job (01/10). ``abort`` breaks it off
    the same way when a sibling piece of the same measurement failed.
    """
    from app.services.codegen import numeric_profile as np_svc
    from orchestration.assets._numeric_heal import MeasurementAborted

    conn_params = await _resolve_guard_conn_params(cfg, conn_params)
    opened: list = []
    # A plain executor future, not a task: one left behind after a deaf cancel
    # is just dropped when the loop closes.
    scan = asyncio.get_running_loop().run_in_executor(None, functools.partial(
        np_svc.run_guard_sync, conn_params, sql,
        timeout_sec or settings.NUMERIC_GUARD_TIMEOUT_SEC, opened.append,
    ))
    aborted = asyncio.ensure_future(abort.wait()) if abort is not None else None
    try:
        while True:
            done, _ = await asyncio.wait(
                {scan} | ({aborted} if aborted is not None else set()),
                timeout=_STOP_POLL_SEC,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if scan in done:
                return scan.result()
            stopped = None if aborted is not None and aborted.done() else await _run_stopped(cfg)
            if not stopped and not (aborted is not None and aborted.done()):
                # The orphan sweeper reaps a running run whose heartbeat is ten
                # minutes old; a scan may take thirty.
                await db.update_heartbeat(cfg.pipeline_run_id)
                continue
            for conn in opened:
                try:
                    conn.cancel()
                except Exception:  # noqa: BLE001 — the thread ends on its timeout anyway
                    pass
            # A cancel the driver ignores must not hold the run for the rest of
            # the timeout: stop after a short grace either way. A scan still
            # running only finishes its query; nothing after this point runs.
            done, _ = await asyncio.wait({scan}, timeout=_CANCEL_GRACE_SEC)
            if done and not scan.cancelled():
                scan.exception()  # retrieve it: the broken-off query raises
            if not stopped:
                raise MeasurementAborted("đã ngắt vì một phần đo khác lỗi")
            raise RunCanceledByUser(
                f"Run đã được dừng ({stopped}) trong lúc kiểm tra kiểu số; đã ngắt truy vấn nguồn."
            )
    finally:
        if aborted is not None:
            aborted.cancel()


async def _waive_guard_quietly(
    context: OpExecutionContext, spec: dict, columns: list[str], reason: str,
) -> None:
    try:
        await _guard_budget.waive_guard_review(spec.get("pipeline_table_id"), columns, reason)
    except Exception as exc:  # noqa: BLE001 — the run goes on; the next one may scan again
        context.log.warning(f"Không ghi được lý do bỏ qua kiểm tra số: {exc}")


async def _run_numeric_guard(
    context: OpExecutionContext,
    cfg: IngestPipelineConfig,
    hocon: Optional[str] = None,
    applied: Optional[list[tuple[str, tuple, tuple]]] = None,
) -> tuple[str, str]:
    """Chạy guard plan JSON (xem IngestPipelineConfig.numeric_guard).

    Trả (hocon_đã_patch, error_str).
    - hocon_đã_patch: seatunnel_config sau khi đã patch CAST cho các cột vi phạm
      (có thể giống input nếu không có vi phạm / không có CAST nào khớp).
    - error_str: "" nếu sạch hoặc đã tự sửa; ≠ "" CHỈ khi int_digits > 38
      (bất khả mọi decimal — cần người xem dữ liệu thật).

    [2026-06-12 auto-fix] Không còn fail run vì mất scale. Dùng
    best_fit_for_violation: bit-exact (scale = frac thực) khi có thể, best-fit
    rounding_accepted khi int+frac > 38, hard-block chỉ khi int_digits > 38.
    Self-heal: persist corrections → run sau codegen đúng kiểu ngay từ đầu.
    """
    import json as _json

    from app.services.codegen import numeric_profile as np_svc

    # The HOCON of the wave about to run, not `cfg.seatunnel_config`: on a run
    # split into waves that field is only wave 0. Every correction made here is
    # also appended to `applied` so the later waves — whose tables this guard
    # measured too — are submitted with the same casts.
    hocon = cfg.seatunnel_config if hocon is None else hocon

    try:
        plan = _json.loads(cfg.numeric_guard)
    except ValueError:
        context.log.warning("numeric_guard plan không parse được — bỏ qua")
        return hocon, ""

    conn_params = plan.get("conn") or {}
    hard_errors: list[str] = []
    job_text = _job_text(cfg)
    # Every profiled column of a table read with explicit columns is checked
    # as it is read; only `cols` (still awaiting proof) of a table read
    # without checks are scanned up front.
    to_scan = [
        spec for spec in plan.get("tables", [])
        if set(spec.get("cols") or {}) - set(_checked_in_read(spec, job_text))
    ]
    sizes: dict = {}
    if to_scan:
        try:
            sizes = await _guard_budget.source_table_sizes(cfg.pipeline_id)
        except Exception as exc:  # noqa: BLE001 — without sizes every table is scanned as before
            context.log.warning(f"numeric guard: không đọc được cỡ bảng nguồn ({exc}); quét như cũ")

    for spec in plan.get("tables", []):
        if not spec.get("cols"):
            continue
        # Plan value: [p, s] (cũ) hoặc [p, s, rounding_accepted] — tolerant
        # cả 2 vì plan JSON persist theo run, run cũ vẫn resubmit được.
        cols = {
            c: tuple(v[:2]) + ((bool(v[2]),) if len(v) > 2 else ())
            for c, v in spec["cols"].items()
        }
        checked = _checked_in_read(spec, job_text)
        if checked:
            cols = {c: v for c, v in cols.items() if c not in checked}
            context.log.info(
                f"numeric guard {spec['schema']}.{spec['table']}: {len(checked)} cột "
                "được kiểm ngay trong lúc đọc, không quét trước"
            )
            if not cols:
                continue
        size = sizes.get((str(spec["schema"]).upper(), str(spec["table"]).upper()))
        if not (spec.get("where") or "").strip() and _guard_budget.over_scan_budget(
            size, settings.NUMERIC_GUARD_MAX_SCAN_GB
        ):
            reason = (
                f"Bỏ qua quét kiểm tra số: bảng nguồn ~{size / 1024 ** 3:.0f} GB vượt ngưỡng "
                f"{settings.NUMERIC_GUARD_MAX_SCAN_GB:g} GB; kiểu giữ theo hồ sơ hiện có, chưa kiểm chứng."
            )
            context.log.warning(f"numeric guard {spec['schema']}.{spec['table']}: {reason}")
            await _waive_guard_quietly(context, spec, list(cols), reason)
            continue
        sql = np_svc.build_guard_sql(
            spec["schema"], spec["table"], cols, spec.get("where") or "",
        )
        t0 = time.time()
        try:
            row = await _guard_query_until_stopped(cfg, conn_params, sql)
        except RunCanceledByUser:
            raise
        except Exception as e:  # noqa: BLE001 — fail-open
            context.log.warning(
                f"numeric guard {spec['table']} lỗi (bỏ qua, fail-open): "
                f"{str(e)[:200]}"
            )
            if _guard_budget.is_timeout(e):
                # The next run would only time out again: remember it. Other
                # errors (a dropped connection) are retried as before.
                await _waive_guard_quietly(
                    context, spec, list(cols),
                    f"Quét kiểm tra số quá hạn {settings.NUMERIC_GUARD_TIMEOUT_SEC}s; "
                    "kiểu giữ theo hồ sơ hiện có, chưa kiểm chứng.",
                )
            continue
        context.log.info(
            f"numeric guard {spec['schema']}.{spec['table']}: "
            f"{len(cols)} cột, {time.time() - t0:.1f}s"
        )
        violations = np_svc.parse_guard_row(row, cols)
        if not violations:
            if spec.get("pipeline_table_id"):
                await db.mark_numeric_profile_reviewed(
                    spec["pipeline_table_id"], list(cols)
                )
            continue

        # [2026-06-12 auto-fix] best_fit_for_violation: không block, không yêu
        # cầu chạy lại. Tự patch HOCON + persist profile → submit tiếp ngay.
        heal_cols: dict = {}
        for v in violations:
            col = v["column"]
            fix, rounding_accepted = np_svc.best_fit_for_violation(v)
            if fix is None:
                # int_digits > 38: vượt mọi decimal Iceberg — ghi lỗi thật.
                hard_errors.append(
                    f"{spec['schema']}.{spec['table']}.{col}: "
                    f"int_digits={v.get('max_int_digits')} > 38, "
                    f"không decimal nào chứa nổi — báo platform team"
                )
                continue
            old_ps = (cols[col][0], cols[col][1])
            if old_ps != fix:
                hocon = np_svc.patch_hocon_casts(hocon, col, old_ps, fix)
                if applied is not None:
                    applied.append((col, old_ps, fix))
                context.log.info(
                    f"numeric guard auto-fix: {spec['schema']}.{spec['table']}."
                    f"{col} {old_ps} → {fix}"
                    + (" [rounding_accepted]" if rounding_accepted else "")
                )
            heal_cols[col] = {
                "p": fix[0], "s": fix[1], "origin": "guard",
                "int_digits": v["max_int_digits"],
                "rounding_accepted": rounding_accepted,
            }

        # Self-heal profile cho run sau (explicit tables — lazy tự tính lại).
        if heal_cols and spec.get("pipeline_table_id"):
            await db.update_numeric_profile_columns(
                spec["pipeline_table_id"], heal_cols,
            )
        if spec.get("pipeline_table_id") and not any(
            np_svc.best_fit_for_violation(v)[0] is None for v in violations
        ):
            await db.mark_numeric_profile_reviewed(
                spec["pipeline_table_id"], list(cols)
            )
        # SingleStore full-load must retain the physical table definition.
        # The corrected profile is persisted for the next preflight; never
        # DROP a target here because that would also discard keys, grants and
        # distribution settings outside the pipeline's ownership.

    if hard_errors:
        return hocon, "\n".join(hard_errors)
    return hocon, ""


# ─── Values checked as they are read ────────────────────────────────────────


def _job_text(cfg: IngestPipelineConfig) -> str:
    """Every wave of the run, as rendered: where the read checks are written."""
    waves = getattr(cfg, "seatunnel_waves", None) or []
    return "\n".join([*waves, getattr(cfg, "seatunnel_config", None) or ""])


def _checked_in_read(spec: dict[str, Any], job_text: str) -> list[str]:
    """The spec's columns whose check the codegen actually wrote into the job.

    A table read with ``src.*`` (no cached columns) or without an ordinal has
    no checks; its columns keep the up-front scan.
    """
    from app.services.codegen import numeric_profile as np_svc

    ordinal = spec.get("ordinal")
    if ordinal is None:
        return []
    return [
        name
        for index, name in enumerate(spec.get("asserted") or [])
        if np_svc.assert_marker(np_svc.assert_code(ordinal, index)) in job_text
    ]


def _plan_specs(cfg: IngestPipelineConfig) -> list[dict[str, Any]]:
    try:
        plan = json.loads(cfg.numeric_guard or "{}")
    except ValueError:
        return []
    return [spec for spec in plan.get("tables", []) if isinstance(spec, dict)]


# A job reads ROWID slices when its SQL carries these (oracle_rowid.slice_predicate).
_ORACLE_ROWID_SQL_MARKS = ("src.ROWID >= CHARTOROWID(", "src.ROWID < CHARTOROWID(")


def _reads_oracle_rowid_ranges(hocon: Optional[str]) -> bool:
    return bool(hocon) and any(mark in hocon for mark in _ORACLE_ROWID_SQL_MARKS)


def _plans_read_by(plans: list, hocon: Optional[str]) -> list[dict]:
    """The ROWID plans whose table this job's SQL actually reads."""
    text = hocon or ""
    picked = []
    for plan in plans:
        if not isinstance(plan, dict):
            continue
        name = ('"' + str(plan.get("schema", "")).replace('"', '""') + '"."'
                + str(plan.get("table", "")).replace('"', '""') + '"')
        if name in text or name.replace('"', '\\"') in text:
            picked.append(plan)
    return picked


async def _rowid_plans_of_job(cfg: "IngestPipelineConfig", hocon: Optional[str]) -> tuple[list[dict], dict]:
    metadata = await db.run_metadata(cfg.pipeline_run_id)
    plans = metadata.get("oracle_rowid_plans")
    if not isinstance(plans, list) or not plans:
        raise RuntimeError("SQL đọc theo ROWID nhưng run không có kế hoạch ROWID đã chốt.")
    relevant = _plans_read_by(plans, hocon) if hocon is not None else plans
    if not relevant:
        raise RuntimeError("Không tìm thấy kế hoạch ROWID cho bảng mà job này đọc.")
    return relevant, metadata


async def _require_rowid_tables_staged(
    cfg: "IngestPipelineConfig", hocon: Optional[str], staged: dict[str, str],
) -> None:
    """A table read in ROWID slices must load on a WAP branch, never on main.

    Its rows are published only after the source's topology is checked again
    (`_verify_oracle_rowid`); a table loaded straight into main (no data yet,
    or emptied on main for a full load) could not be held back.
    """
    plans, _metadata = await _rowid_plans_of_job(cfg, hocon)
    on_branch = {str(t).casefold() for t in (staged or {})}
    loose = sorted(
        str(p.get("sink_table") or p.get("table"))
        for p in plans if str(p.get("sink_table") or "").casefold() not in on_branch
    )
    if loose:
        raise RuntimeError(
            "Bảng đọc theo ROWID phải nạp vào nhánh tạm để kiểm trước khi công bố, nhưng "
            "không có nhánh: " + ", ".join(loose[:10])
        )


async def _verify_oracle_rowid(cfg: "IngestPipelineConfig", hocon: Optional[str] = None) -> None:
    """Recheck the exact physical source before ROWID-read output is published.

    Runs only for a job whose SQL reads ROWID ranges. A changed topology fails
    the job (its WAP branch is abandoned, main untouched); a connection error is
    retried before it does, because the check comes after the whole read.
    """
    from types import SimpleNamespace

    from app.core.exceptions import ValidationException
    from app.services.codegen.oracle_rowid import verify_oracle_rowid_topology

    relevant, metadata = await _rowid_plans_of_job(cfg, hocon)
    source_id = metadata.get("oracle_rowid_source_connection_id")
    if not source_id:
        raise RuntimeError("Lượt đọc ROWID thiếu connection nguồn đã chốt.")
    conn = await db.asyncpg.connect(db.asyncpg_dsn())
    try:
        row = await conn.fetchrow(
            "SELECT id, db_type, host, port, database_name, username, "
            "encrypted_password, password_iv FROM connections WHERE id=$1::uuid",
            source_id,
        )
    finally:
        await conn.close()
    if row is None or row["db_type"] != "oracle":
        raise RuntimeError("Không đọc được connection Oracle gốc của lượt đọc ROWID.")
    source = SimpleNamespace(**dict(row))
    for plan in relevant:
        for attempt in range(3):
            try:
                await verify_oracle_rowid_topology(source, plan)
                break
            except ValidationException:
                raise
            except Exception:  # noqa: BLE001 — connection trouble: retry, then fail closed
                if attempt == 2:
                    raise
                await asyncio.sleep(15 * (attempt + 1))
    await db.merge_run_metadata(cfg.pipeline_run_id, {
        "oracle_rowid_topology_verified_at": datetime.now(timezone.utc).isoformat(),
    })


async def _record_checked_columns(
    context: OpExecutionContext, cfg: IngestPipelineConfig, job_text: str,
) -> None:
    """A job that finished read every value of its checked columns: proven.

    Clearing the review marker is what the up-front scan did after a clean
    pass. Every profiled column is checked on every read anyway; the marker
    only decides whether a table read without checks is scanned up front.
    """
    for spec in _plan_specs(cfg):
        awaiting = set(spec.get("cols") or {})
        checked = [c for c in _checked_in_read(spec, job_text) if c in awaiting]
        if not checked or not spec.get("pipeline_table_id"):
            continue
        try:
            await db.mark_numeric_profile_reviewed(spec["pipeline_table_id"], checked)
        except Exception as exc:  # noqa: BLE001 — the next run checks again
            context.log.warning(f"Không ghi được kết quả kiểm số: {exc}")
            continue
        context.log.info(
            f"numeric check {spec['schema']}.{spec['table']}: {len(checked)} cột "
            "khớp kiểu trên mọi dòng đã đọc"
        )


def _failed_checks(
    cfg: IngestPipelineConfig, error_text: str,
) -> list[tuple[dict[str, Any], str]]:
    """``(spec, column)`` for each check a failed job's error names."""
    from app.services.codegen import numeric_profile as np_svc

    codes = np_svc.decode_assert_codes(error_text)
    if not codes:
        return []
    by_ordinal = {
        spec.get("ordinal"): spec
        for spec in _plan_specs(cfg)
        if spec.get("ordinal") is not None
    }
    found: list[tuple[dict[str, Any], str]] = []
    for ordinal, index in codes:
        spec = by_ordinal.get(ordinal)
        names = (spec or {}).get("asserted") or []
        if spec is not None and index < len(names):
            found.append((spec, names[index]))
    return found


def _spec_types(spec: dict[str, Any]) -> dict[str, tuple]:
    """``{column: (p, s[, rounding_accepted])}`` each check holds values to.

    Plans written before every column was checked carry only ``cols``.
    """
    raw = spec.get("types") or spec.get("cols") or {}
    return {
        column: tuple(int(v) for v in value[:2]) + ((bool(value[2]),) if len(value) > 2 else ())
        for column, value in raw.items()
    }


def _describe_failed_checks(failed: list[tuple[dict[str, Any], str]]) -> str:
    named = ", ".join(
        f"{spec['schema']}.{spec['table']}.{column} "
        f"(NUMBER({_spec_types(spec)[column][0]},{_spec_types(spec)[column][1]}))"
        for spec, column in failed
        if column in _spec_types(spec)
    )
    return (
        f"Giá trị nguồn không vừa kiểu đã định cho cột {named}: đọc đã dừng ở "
        "giá trị đầu tiên không vừa, không có giá trị nào bị làm tròn."
    )


# A serving table is copied inside a run only up to this many rows; a bigger
# one is moved to a side table outside job hours
# (app.scripts.migrate_lake_standard_table) instead of an hour of copying in
# the middle of the schedule (user, 05/10).
# A served table is copied inside a run up to this many rows; a bigger one is
# moved to a side table outside job hours (app.scripts.migrate_lake_standard_table)
# instead of an hour of copying in the middle of the schedule (user, 05/10).
# The copy goes through pyarrow + pyiceberg (`_numeric_heal._copy_chunk`): the
# files StarRocks 4.0 wrote into Iceberg made a filter on a decimal find
# nothing (05/10), so the copy was off for one night — and CSDH_NET's 56,226
# KPI rows then stopped the whole pipeline (06/10 07:00).
_INLINE_RETYPE_MAX_ROWS = 20_000_000
# A full load rewrites its whole table every run anyway; copying the old rows
# once more keeps readers on them until the publish.
_FULL_LOAD_INLINE_RETYPE_MAX_ROWS = 100_000_000

async def _heal_failed_checks(
    context: OpExecutionContext,
    cfg: IngestPipelineConfig,
    failed: list[tuple[dict[str, Any], str]],
    job_text: str,
) -> tuple[list[tuple], str]:
    """Give each table a failed check named the standard types, without measuring the source.

    A bare NUMBER has one standard type, decimal(38,18)
    (`numeric_profile.STANDARD_SCALE`), so a value that did not fit needs no
    scan to know what holds it: every checked decimal column of the named
    table still short of 18 decimals takes them in the same pass — the next
    column with a fraction finds them already — with fewer decimals only
    where the integer digits its data holds (the table's own MAX through
    StarRocks, not the source) need more than 20. The periods and keys the
    loads are windowed or split by stay whole numbers. Measuring the window
    at the source instead cost as long as reading it and was spent again for
    every new digit (05/10).

    Iceberg cannot change a scale in place: a table this run created is
    recreated by the resend from the read's new type, a served one is copied
    into a side table and swapped in by name (`retype_lake_table`) up to the
    inline limits, and a bigger one stops at once with the command that moves
    it outside job hours. A column already standard (or a period key) that
    fails stops the run: only a value past its integer digits fails there.

    Returns ``(patches, summary)`` for the resend, or ``([], reason)`` when the
    wave cannot be healed in the run. Nothing is rounded either way.
    """
    from pyiceberg.types import DecimalType

    from app.services.codegen import numeric_profile as np_svc
    from orchestration.assets import _numeric_heal as heal

    started = time.time()
    try:
        plan = json.loads(cfg.numeric_guard or "{}")
    except ValueError:
        plan = {}
    namespace = str(plan.get("sink_namespace") or "")
    named: dict[Any, list[str]] = {}
    for spec, column in failed:
        named.setdefault(spec.get("ordinal"), []).append(column)
    specs = [
        spec for spec in _plan_specs(cfg)
        if _checked_in_read(spec, job_text) and spec.get("ordinal") in named
    ]
    if not specs:
        return [], "không tìm thấy bảng bị báo lỗi trong job."
    if not namespace:
        return [], "kế hoạch kiểm số không ghi namespace của bảng đích."

    # Tables staged on a WAP branch served data before this run; the others
    # this run loads straight into a new table.
    serving = await wap.staged_tables(cfg.pipeline_run_id)
    full_load = {t.upper() for t in (cfg.full_load_targets or [])}
    profiles = await db.numeric_profiles_by_table_id([
        str(spec.get("pipeline_table_id")) for spec in specs if spec.get("pipeline_table_id")
    ])
    patches: list[tuple] = []
    healed: list[str] = []
    recreated: set[str] = set()
    for spec in specs:
        label = f"{spec['schema']}.{spec['table']}"
        names = list(spec.get("asserted") or [])
        types = _spec_types(spec)
        whole = {str(c).upper() for c in (spec.get("integer_columns") or [])}
        for column in named[spec.get("ordinal")]:
            p, s = types[column][:2]
            if s >= np_svc.ROUNDING_ACCEPTED_SCALE or column.upper() in whole:
                return [], (
                    f"{label}.{column} có giá trị không vừa NUMBER({p},{s})"
                    + (" — cột kỳ/khoá phải là số nguyên" if column.upper() in whole
                       else f": phần nguyên vượt {p - s} chữ số")
                    + ". Kiểu chuẩn không chứa được giá trị này; cần xem lại dữ liệu nguồn."
                )
        table = str(spec.get("sink_table") or "")
        table_id = spec.get("pipeline_table_id")
        if not table or not table_id:
            return [], f"{label} không có bảng đích hoặc bản ghi cấu hình để lưu kiểu mới."
        fields = await asyncio.to_thread(heal.iceberg_field_types, namespace, table)
        table_is_new = fields is None or table.casefold() not in serving
        columns = [
            c for c in names
            if c in types and types[c][1] < np_svc.STANDARD_SCALE and c.upper() not in whole
            and (fields is None or isinstance(fields.get(c.upper()), DecimalType))
        ]
        profile_cols = (profiles.get(str(table_id)) or {}).get("columns") or {}
        limit = _FULL_LOAD_INLINE_RETYPE_MAX_ROWS if table.upper() in full_load else _INLINE_RETYPE_MAX_ROWS
        if not table_is_new:
            rows = await asyncio.to_thread(heal.table_rows, namespace, table)
            if rows > limit:
                exc = heal.RetypeTooLarge(table, rows, limit)
                try:
                    await db.merge_run_metadata(cfg.pipeline_run_id, {"migration_needed": {
                        table: {"wanted": {c: "standard" for c in columns}, "rows": rows},
                    }})
                except Exception:  # noqa: BLE001 — the message carries the same facts
                    pass
                return [], (
                    f"{exc}. Bảng đang phục vụ giữ nguyên, không giá trị nào bị làm tròn. "
                    "Chuyển bảng sang kiểu chuẩn ngoài giờ chạy job: python -m "
                    f"app.scripts.migrate_lake_standard_table --pipeline {cfg.pipeline_id} "
                    f"--table {table} --standard --apply, rồi chạy lại."
                )
        # Integer digits each column must keep: what the table already holds
        # (a table of this run holds nothing worth keeping) and what the
        # dictionary statistics saw at the source, with the growth margin.
        held = {} if table_is_new else await heal.held_integer_digits(namespace, table, columns)
        scales: dict[str, int] = {}
        for column in columns:
            seen = int((profile_cols.get(column) or {}).get("int_digits") or 0)
            scale = heal.standard_scale_for(max(held.get(column, 0), seen) + np_svc._STATS_MARGIN)
            if scale > types[column][1]:
                scales[column] = scale
        for column in named[spec.get("ordinal")]:
            if column not in scales:
                return [], (
                    f"{label}.{column} cần thêm số lẻ nhưng phần nguyên đã dùng hết "
                    f"{38 - types[column][1]} chữ số đọc được; cần xem lại dữ liệu nguồn."
                )
        if table_is_new:
            # Created by this run (nothing served from it before): the resend
            # creates it again from the read's new type, without the rows the
            # stopped read wrote.
            if fields is not None:
                await asyncio.to_thread(heal.drop_new_table, namespace, table)
            recreated.add(table)
            where = f"tạo lại {table} (bảng mới của run) với kiểu chuẩn"
        else:
            try:
                evidence = await heal.retype_lake_table(
                    namespace=namespace,
                    table=table,
                    tag=cfg.pipeline_run_id.replace("-", "")[:8],
                    run_id=cfg.pipeline_run_id,
                    changes={c: DecimalType(38, sc) for c, sc in scales.items()},
                    chunk_column=None,
                    max_rows=limit,
                    heartbeat=lambda: db.update_heartbeat(cfg.pipeline_run_id),
                    stopped=lambda: _run_stopped(cfg),
                    log=context.log.info,
                )
            except heal.RetypeAborted as exc:
                raise RunCanceledByUser(
                    f"Run đã được dừng ({exc}) trong lúc nới cột {table}; bảng đang phục vụ giữ nguyên."
                ) from exc
            except heal.RetypeError as exc:
                return [], f"không nới được cột của {table}: {exc}"
            where = (
                f"chép {evidence['rows']:,} dòng sang bảng mới kiểu chuẩn rồi đổi tên "
                f"({evidence['seconds']}s)"
            )
        corrections = {}
        for column, scale in scales.items():
            corrections[column] = {
                "p": 38, "s": scale,
                "origin": "guard" if table in recreated else "sink",
                "rounding_accepted": False,
            }
            old = types[column]
            patches.append((
                column,
                np_svc.assert_code(spec["ordinal"], names.index(column)),
                (int(old[0]), int(old[1])),
                (38, scale),
                not (len(old) > 2 and old[2]),
                scale < np_svc.ROUNDING_ACCEPTED_SCALE,
            ))
        await db.update_numeric_profile_columns(table_id, corrections)
        shown = ", ".join(f"{c} → NUMBER(38,{sc})" for c, sc in list(scales.items())[:8])
        more = len(scales) - 8
        healed.append(
            f"{table}: {len(scales)} cột lên kiểu chuẩn ({shown}"
            + (f", +{more} cột" if more > 0 else "") + f"); {where}"
        )
    if not patches:
        return [], "không cột nào cần đổi sang kiểu chuẩn."
    # Every table of the wave that held nothing before this run was loaded
    # straight into `main`: empty those the stopped read may have written
    # into, so the resend does not add their rows twice. Tables on a WAP
    # branch get a fresh branch when the wave is sent again.
    emptied = []
    for ns, table in heal.wave_iceberg_targets(job_text):
        if table.casefold() in serving or table in recreated:
            continue
        if await asyncio.to_thread(heal.empty_new_table, ns, table):
            emptied.append(table)
    if emptied:
        healed.append("làm rỗng bảng mới trước khi gửi lại: " + ", ".join(emptied))
    return patches, f"{time.time() - started:.0f}s — " + "; ".join(healed)


def _counters_advanced(previous: Optional[tuple[int, int]], current: tuple[int, int]) -> bool:
    """Whether a job read or wrote anything since the last poll.

    A rise of either counter since the previous poll, not a new maximum:
    SeaTunnel drops a finished sub-pipeline's rows from the job's counters.
    DBTB and CHITIET_NO in one job (06/10): when CHITIET_NO finished the
    job's total fell by 17 million, DBTB writing 280,000 rows a minute had
    to climb back past the old total before anything counted, and the job
    was stopped 30 minutes later as "no progress" with 7 million rows to go.
    """
    if previous is None:
        return False
    return current[0] > previous[0] or current[1] > previous[1]


def _with_numeric_patches(hocon: str, patches: list[tuple]) -> str:
    from app.services.codegen import numeric_profile as np_svc

    for column, code, old, new, old_check_scale, new_check_scale in patches:
        hocon = np_svc.patch_asserted_cast(
            hocon, column, code, old, new,
            old_check_scale=old_check_scale, new_check_scale=new_check_scale,
        )
    return hocon


async def _cleanup_incomplete_full_load_targets(
    context: OpExecutionContext,
    cfg: IngestPipelineConfig,
    *,
    iceberg_fanout_targets: Optional[list[tuple[str, str]]] = None,
) -> str:
    """Empty failed/canceled JDBC full-load targets after the job has stopped.

    Returns an additional operator-facing error string when cleanup itself
    fails. Successful tables in a multi-table partial run are deliberately
    retained. Guarded ``_vN`` schema candidates are also retained because
    they cannot affect the serving table and remain useful for inspection or
    retry; ``failed_full_load_targets`` resolves only failed serving targets.
    """
    if settings.USE_ICEBERG_SINK:
        targets = iceberg_fanout_targets or []
        if not targets:
            return ""
        try:
            cleaned = await asyncio.to_thread(
                clear_full_load_fanout_targets,
                targets,
                run_id=cfg.pipeline_run_id,
            )
            if cleaned:
                context.log.warning(
                    "Cleaned incomplete Iceberg fan-out target(s) after "
                    "terminal failure/cancel: " + ", ".join(cleaned)
                )
            return ""
        except Exception as exc:  # noqa: BLE001
            message = f"Iceberg fan-out cleanup failed: {exc}"
            context.log.error(message)
            return message
    configured = cfg.full_load_targets
    legacy_full_load = configured is None and cfg.sync_mode == "full_load"
    if configured == [] or (not configured and not legacy_full_load):
        return ""
    try:
        failed_targets = await db.failed_full_load_targets(
            cfg.pipeline_run_id,
            candidates=configured,
        )
        # Legacy runs can pre-date pipeline_table_runs. Resolve their target
        # through pipeline metadata only when the entire run is full-load.
        if not failed_targets and legacy_full_load:
            cleaned = await db.truncate_full_load_targets(
                cfg.pipeline_id, targets=None,
            )
        elif failed_targets:
            cleaned = await db.truncate_full_load_targets(
                cfg.pipeline_id, targets=failed_targets,
            )
        else:
            cleaned = []
        if cleaned:
            context.log.warning(
                "Cleaned incomplete full-load target(s) after terminal "
                "failure/cancel: " + ", ".join(cleaned)
            )
        return ""
    except Exception as exc:  # noqa: BLE001 — preserve the original job error
        message = (
            "Không dọn được dữ liệu full-load dở sau khi job dừng: "
            f"{str(exc)[:500]}"
        )
        context.log.error(message)
        return message


async def _publish_finished_wave(
    context: OpExecutionContext,
    cfg: IngestPipelineConfig,
    *,
    seatunnel_job_id: Optional[str],
    wave_label: str,
    last_metrics: dict[str, Any],
    table_metrics: dict[str, dict[str, Any]],
    carried_table_metrics: dict[str, dict[str, Any]],
    started_ts: float,
    wave_tables: Optional[list[str]] = None,
) -> None:
    """Publish the tables one wave has finished, before the next wave starts.

    A run split into waves used to publish only at the very end, so when wave
    3 of 6 failed (24/09, SingleStore pool out of memory) the five tables
    waves 1-2 had loaded completely were thrown away with it and had to be
    read from the source again. Each table is published through the same
    gate as at the end of a run (columns and COUNT(*) against what was
    written); a table from a later wave is untouched. Tables published here
    stay published if a later wave fails: the run ends partial_success and
    the retry picks up only the rest. Chosen by the operator on 24/09 over
    keeping all tables on the same load date.

    Any failure here is logged and left to the end of the run, which
    promotes whatever is still pending — or, if the run fails, marks it
    unfinished as before.
    """
    wave_metrics = {
        key: value
        for key, value in table_metrics.items()
        if key not in carried_table_metrics
    }
    if settings.USE_ICEBERG_SINK:
        # Scope by the tables the wave wrote, not by the counters SeaTunnel
        # happened to attribute: a table without a counter is still this
        # wave's, and still has to be judged and published now.
        if not settings.BATCH_PARTIAL_SUCCESS_ENABLED or not wave_tables:
            return
        wave_metrics = {
            t.casefold(): table_metrics.get(t.casefold(), {}) for t in wave_tables
        }
    if not wave_metrics:
        return
    try:
        await db.finalize_table_runs(
            cfg.pipeline_run_id,
            seatunnel_job_id=seatunnel_job_id,
            raw_terminal_status="success",
            error_message=None,
            total_rows_read=last_metrics["rows_read"],
            total_rows_written=last_metrics["rows_written"],
            started_ts=started_ts,
            table_metrics=table_metrics,
            scope_metrics=wave_metrics,
        )
        if settings.USE_ICEBERG_SINK:
            result = await wap.publish_staged(
                cfg.pipeline_run_id, table_metrics, only_tables=list(wave_metrics),
            )
            if result["failures"]:
                context.log.error(
                    f"Đợt {wave_label}: không publish được — "
                    + "; ".join(f"{t}: {m}" for t, m in result["failures"].items())[:1200]
                )
            if result["published"]:
                context.log.info(
                    f"Đợt {wave_label}: đã publish " + ", ".join(result["published"])
                )
            await db.stamp_last_success(
                cfg.pipeline_run_id, only_sink_tables=list(wave_tables or [])
            )
            return
        promotion = await promote_successful_schema_rebuilds(cfg.pipeline_run_id)
        if promotion.failures:
            context.log.error(
                f"Đợt {wave_label}: không chuyển được sang bảng phục vụ — "
                + "; ".join(f"{t}: {m}" for t, m in promotion.failures.items())[:1200]
            )
        if promotion.promoted:
            context.log.info(
                f"Đợt {wave_label}: đã chuyển sang bảng phục vụ "
                + ", ".join(promotion.promoted)
            )
            await db.stamp_last_success(
                cfg.pipeline_run_id, only_sink_tables=list(promotion.promoted)
            )
    except Exception as exc:  # noqa: BLE001 — the run's own finalize retries
        context.log.warning(
            f"Đợt {wave_label}: chưa chuyển được bảng ngay ({exc}); "
            "sẽ chuyển ở cuối run."
        )


async def _mark_unpromoted_rebuilds_unfinished(
    context: OpExecutionContext,
    cfg: IngestPipelineConfig,
    final_status: str,
) -> str:
    """Demote table-runs whose candidate never reached the serving table.

    A guarded rebuild lands in ``<table>_vN`` and is finished only once that
    candidate is renamed over the serving table. Every terminal path except
    the successful one — timeout, cancel, job failure — skips the promote, so
    a table whose transport succeeded is left claiming success while the
    serving table still holds the previous load.

    That lie is load-bearing twice over: the operator reads it as "this table
    is current", and the retry planner selects on exactly this column, so the
    table is excluded from the retry that would have fixed it. Observed on
    TTS_CU_FULLLOAD_ALL, where a mid-run ORA-02391 left four serving tables a
    day stale behind a run the UI reported as successful.

    Returns the new aggregate run status, or ``final_status`` unchanged when
    the pipeline has no guarded rebuild pending.
    """
    if settings.USE_ICEBERG_SINK:
        # The Iceberg equivalent: this wave's staging branches were never
        # published, so their tables still serve the previous load.
        try:
            dropped = await wap.abandon_staged(
                cfg.pipeline_run_id,
                "Run dừng trước bước publish",
                status="canceled" if final_status == "canceled" else "failed",
            )
        except Exception as exc:  # noqa: BLE001 — the healer settles them
            context.log.error(f"Chưa bỏ được nhánh tạm (sẽ tự xử lý): {exc}")
            return final_status
        if not dropped:
            return final_status
        context.log.warning(
            "Bảng đã nạp vào nhánh tạm nhưng chưa publish (sẽ được chạy lại): "
            + ", ".join(sorted(dropped))
        )
        if final_status == "canceled":
            return final_status
        return await db.aggregate_table_run_status(cfg.pipeline_run_id)
    try:
        pending = await fail_pending_schema_rebuilds(
            cfg.pipeline_run_id,
            "Nạp xong bảng mới nhưng run dừng trước bước chuyển bảng — "
            "bảng đang phục vụ vẫn là dữ liệu lần nạp trước.",
        )
    except Exception as exc:  # noqa: BLE001 — preserve the original job error
        context.log.error(f"Không đánh dấu được bảng chưa chuyển: {exc}")
        return final_status
    if pending.failures:
        context.log.warning(
            "Bảng đã nạp nhưng chưa chuyển sang bảng phục vụ (sẽ được chạy "
            "lại): " + ", ".join(sorted(pending.failures))
        )
    return pending.aggregate_status


async def _publish_iceberg_run(
    context: OpExecutionContext,
    cfg: IngestPipelineConfig,
    final_status: str,
    table_metrics: dict[str, dict[str, Any]],
) -> tuple[str, Optional[str]]:
    """Publish every branch still staged once the last wave has FINISHED.

    Returns the run status recomputed from the table runs when a table was
    refused, plus the operator-facing reason; a refused table keeps serving
    the previous load and is picked up by the retry.
    """
    try:
        result = await wap.publish_staged(cfg.pipeline_run_id, table_metrics)
    except Exception as exc:  # noqa: BLE001 — main is untouched until the swap
        error = f"Bước publish Iceberg lỗi: {str(exc)[:600]}"
        context.log.error(error)
        try:
            await wap.abandon_staged(cfg.pipeline_run_id, error[:300])
        except Exception as abandon_exc:  # noqa: BLE001 — the healer settles it
            context.log.error(f"Chưa bỏ được nhánh tạm (sẽ tự xử lý): {abandon_exc}")
        return await db.aggregate_table_run_status(cfg.pipeline_run_id), error
    if result["published"]:
        context.log.info(
            "Đã publish (chuyển main sang nhánh đã kiểm): "
            + ", ".join(
                f"{t} ({r.get('rows')} dòng)" for t, r in result["published"].items()
            )
        )
    try:
        await db.merge_run_metadata(cfg.pipeline_run_id, {"iceberg_wap_result": {
            **result, "finished_at": datetime.now(timezone.utc).isoformat(),
        }})
    except Exception as exc:  # noqa: BLE001 — observability only
        context.log.warning(f"Không ghi được kết quả publish: {exc}")
    if not result["failures"]:
        return final_status, None
    error = "; ".join(f"{t}: {m}" for t, m in result["failures"].items())[:1200]
    context.log.error(f"Không publish được: {error}")
    return await db.aggregate_table_run_status(cfg.pipeline_run_id), error


def apply_batch_tag_filter(hocon: str) -> str:
    """Pin a batch job to the Zeta workers carrying the configured attributes
    (shared with the CDC table reload: `app.services.seatunnel_placement`)."""
    from app.services.seatunnel_placement import pin_source_readers

    return pin_source_readers(hocon)


# ─── Core async runner ────────────────────────────────────────────────────


async def _run_ingest(
    context: OpExecutionContext,
    cfg: IngestPipelineConfig,
    *,
    wave_hocon: Optional[str] = None,
    wave_index: int = 0,
    total_waves: int = 1,
    started_ts: Optional[float] = None,
    carried_table_metrics: Optional[dict[str, dict[str, Any]]] = None,
    guard_patches: Optional[list[tuple[str, tuple, tuple]]] = None,
    resubmission: bool = False,
    session_retry_allowed: bool = False,
    numeric_heal_allowed: bool = False,
    resend_note: str = "gửi lại sau khi nguồn từ chối session",
    setup_only: bool = False,
    table_job: Optional["_TableJobContext"] = None,
) -> dict[str, Any]:
    """Submit + poll one wave. Return dict metrics. Raise nếu fail/timeout.

    ``setup_only`` does the run's one-time setup (first-wave work) and returns
    before staging or submitting anything. ``table_job`` runs this wave as one
    table job of an independent run (`_run_table_jobs`): setup is already
    done, the job's tables are published as soon as it finishes, and a
    failure closes only them (`TableJobFailed`) — the run is finalized by the
    caller.

    ``resubmission`` re-sends a wave the source refused: the run's one-time
    setup already happened and must not repeat. ``session_retry_allowed``
    lets a refusal (ORA-02391 at connect) come back to the caller as
    `WaveRefusedBySource` instead of ending the run. ``numeric_heal_allowed``
    lets a checked column that did not fit come back as `WaveNumericHealed`,
    once its lake column has been measured and widened.

    A pipeline whose tables exceed the source's concurrent-session ceiling runs
    as several waves. Everything that must happen once per run — marking the
    run started, the numeric guard, the schema preflight and the TRUNCATE — is
    done by the first wave only; a later wave would otherwise truncate targets
    the earlier waves have already filled. Likewise only the last wave
    finalizes: the run is not over until every wave has landed.

    Failure is not staged that way. A wave that fails, times out or is
    cancelled ends the whole run there and then, because the remaining waves
    would be loading into a target the operator can no longer trust.
    """
    is_first_wave = wave_index == 0 and not resubmission and table_job is None
    is_last_wave = wave_index >= total_waves - 1
    # Set when this wave returns its counters for the next wave to carry on
    # from. That exit is the one normal way out that leaves the run's targets
    # mid-load, so the release in `finally` has to sit it out.
    handing_off_to_next_wave = False
    started_ts = time.time() if started_ts is None else started_ts
    if is_first_wave:
        await db.mark_running(cfg.pipeline_run_id)
        try:
            await db.merge_run_metadata(
                cfg.pipeline_run_id,
                {"worker_started_at": datetime.now(timezone.utc).isoformat()},
            )
        except Exception as exc:  # noqa: BLE001 — observability is fail-soft
            context.log.warning(f"Không ghi được worker_started_at: {exc}")
        context.log.info(
            f"Pipeline run {cfg.pipeline_run_id} marked running "
            f"(pipeline={cfg.pipeline_id}, sync_mode={cfg.sync_mode})"
        )
    # Only the tables this wave reads turn "running"; the later waves' tables
    # stay pending until their turn. Marking every table at the first wave
    # showed five spinning rows while one was being read (25/09). A single
    # wave, or a job whose sinks cannot be read, marks them all as before.
    this_wave_hocon = wave_hocon if wave_hocon is not None else cfg.seatunnel_config
    wave_physical_sinks = (
        _gate.wave_sink_tables(this_wave_hocon) if total_waves > 1 else None
    )
    await db.mark_table_runs_started(
        cfg.pipeline_run_id,
        sink_tables=(
            table_job.tables if table_job is not None
            else [_gate.base_table_name(t) for t in wave_physical_sinks]
            if wave_physical_sinks else None
        ),
    )
    if table_job is not None:
        context.log.info(
            f"Bảng {', '.join(table_job.tables)}: job riêng ({wave_index + 1}/{total_waves})"
            + (f" ({resend_note})" if resubmission else "")
        )
    if total_waves > 1 and table_job is None and not setup_only:
        tables_label = (
            ", ".join(_gate.base_table_name(t) for t in wave_physical_sinks)
            if wave_physical_sinks else "?"
        )
        context.log.info(
            f"Đợt {wave_index + 1}/{total_waves}: {tables_label} — nguồn giới hạn "
            "số session nên các bảng được nạp lần lượt"
            + (f" ({resend_note})" if resubmission else "")
        )

    # [audit 2026-05-31] SeaTunnel Iceberg sink chỉ createTable, không
    # createNamespace → ensure namespace tồn tại trước submit (self-heal parity
    # với CDC service). Tránh `NoSuchNamespaceException` khi namespace chưa
    # bootstrap / bị xoá.
    if is_first_wave:
        try:
            await db.ensure_sink_namespace(cfg.pipeline_id)
        except Exception as e:  # noqa: BLE001
            context.log.warning(
                f"ensure_sink_namespace failed (tiếp tục submit): {e}"
            )

    # This gate must precede incremental DELETE, full-load TRUNCATE and submit.
    if is_first_wave:
        try:
            async with SeaTunnelClient() as fence_client:
                await _fence_stale_pipeline_jobs(
                    context, fence_client, cfg,
                    f"dp_pipeline_{cfg.pipeline_id[:8]}_{cfg.pipeline_run_id[:8]}",
                )
        except BatchRunAlreadyActive:
            # The existing writer still owns this run; never mark it failed
            # or run cleanup from a duplicate delivery.
            raise
        except Exception as exc:
            err_msg = _summarize_seatunnel_error(str(exc), "FAILED")
            await db.mark_terminal(
                cfg.pipeline_run_id, status="failed", rows_read=0, rows_written=0,
                rows_errored=0, bytes_read=0, bytes_written=0,
                error_message=err_msg, started_ts=started_ts,
            )
            await db.mark_table_runs_terminal(
                cfg.pipeline_run_id, status="failed", total_rows_read=0,
                total_rows_written=0, started_ts=started_ts, error_message=err_msg,
            )
            raise

    # A previous publish of one of these tables may have died between its two
    # renames (serving name missing, the validated copy still in `_vN`). This
    # run is about to rebuild `_vN`, which would destroy that copy while the
    # serving name is still absent. The worker heals such publishes every
    # minute; doing it here as well covers a worker that is down, and refusing
    # to go on if one is still open keeps the only good copy intact.
    # On Iceberg a dead run leaves a staging branch and an open intent instead;
    # settle those now so this run can stage the same tables (the worker does
    # it every minute too, but may be down).
    if is_first_wave and settings.USE_ICEBERG_SINK:
        from orchestration.assets._iceberg_publish_heal import heal_intents

        try:
            healed = await heal_intents(min_age_seconds=0)
            if healed.get("intents"):
                context.log.warning(f"Đã tự xử lý publish dở dang: {healed}")
        except Exception as exc:  # noqa: BLE001 — staging refuses a live conflict
            context.log.warning(f"Không tự xử lý được publish dở dang: {exc}")
        # A retype swap a dead process left between its renames: finish or
        # undo it now, and never load into a table whose serving name may not
        # be the table (a missing name would be created afresh by the load).
        from orchestration.assets import _retype_recovery

        try:
            settled = await _retype_recovery.settle_open(min_age_seconds=0)
            if any(settled.get(k) for k in ("retype_done", "retype_undone", "retype_stuck")):
                context.log.warning(f"Đã xử lý lần đổi kiểu dở dang: {settled}")
        except Exception as exc:  # noqa: BLE001 — checked just below
            context.log.warning(f"Không xử lý được lần đổi kiểu dở dang: {exc}")
        unsettled = await _retype_recovery.unsettled_for_run(cfg.pipeline_run_id)
        if unsettled:
            err_msg = (
                "Bảng " + ", ".join(unsettled[:5]) + " còn một lần đổi kiểu dở dang "
                "chưa xử lý được; không nạp để tránh ghi vào bảng sai. Kiểm tra "
                "batch_publish_intents (phase retype_*) rồi chạy lại."
            )
            context.log.error(err_msg)
            await db.mark_terminal(
                cfg.pipeline_run_id, status="failed", rows_read=0, rows_written=0,
                rows_errored=0, bytes_read=0, bytes_written=0,
                error_message=err_msg, started_ts=started_ts,
            )
            await db.mark_table_runs_terminal(
                cfg.pipeline_run_id, status="failed", total_rows_read=0,
                total_rows_written=0, started_ts=started_ts, error_message=err_msg,
            )
            raise RuntimeError(err_msg)

    if is_first_wave and not settings.USE_ICEBERG_SINK:
        from orchestration.assets._schema_rebuild import (
            heal_publish_intents,
            open_publish_intents_for_pipeline,
        )

        try:
            healed = await heal_publish_intents(min_age_seconds=0)
            if healed.get("intents"):
                context.log.warning(f"Đã tự phục hồi publish dở dang: {healed}")
        except Exception as exc:  # noqa: BLE001 — checked again just below
            context.log.warning(f"Không tự phục hồi được publish dở dang: {exc}")
        still_open = await open_publish_intents_for_pipeline(cfg.pipeline_id)
        if still_open:
            err_msg = (
                "Bảng " + ", ".join(still_open[:5]) + " còn một lần chuyển bảng "
                "(publish) dở dang chưa phục hồi được; không nạp lại bảng nháp để "
                "giữ bản dữ liệu đã kiểm. Kiểm tra batch_publish_intents rồi chạy lại."
            )
            await db.mark_terminal(
                cfg.pipeline_run_id, status="failed", rows_read=0, rows_written=0,
                rows_errored=0, bytes_read=0, bytes_written=0,
                error_message=err_msg, started_ts=started_ts,
            )
            await db.mark_table_runs_terminal(
                cfg.pipeline_run_id, status="failed", total_rows_read=0,
                total_rows_written=0, started_ts=started_ts, error_message=err_msg,
            )
            raise RuntimeError(err_msg)

    # [2026-06-11 numeric fidelity / 2026-06-12 auto-fix] Deferred guard:
    # đo vi phạm kiểu decimal trên slice TRƯỚC khi submit. Kể từ 2026-06-12
    # guard tự patch HOCON + persist profile và submit tiếp ngay — KHÔNG
    # còn fail run / bắt chạy lại. Chỉ hard-block khi int_digits > 38
    # (dữ liệu nguồn vượt mọi decimal Iceberg — rác thật, cần xem tay).
    patched_hocon = wave_hocon if wave_hocon is not None else cfg.seatunnel_config
    if guard_patches and not is_first_wave:
        from app.services.codegen import numeric_profile as np_svc

        for column, old_ps, fix in guard_patches:
            patched_hocon = np_svc.patch_hocon_casts(patched_hocon, column, old_ps, fix)
    if cfg.numeric_guard and is_first_wave:
        patched_hocon, guard_err = await _run_numeric_guard(
            context, cfg, patched_hocon, guard_patches
        )
        if guard_err:
            # Hard block — không thể tự sửa, ghi failed + raise để Dagster log.
            await db.mark_terminal(
                cfg.pipeline_run_id,
                status="failed",
                rows_read=0,
                rows_written=0,
                rows_errored=0,
                bytes_read=0,
                bytes_written=0,
                error_message=guard_err[:_ERR_MAX_LEN],
                started_ts=started_ts,
            )
            await db.mark_table_runs_terminal(
                cfg.pipeline_run_id,
                status="failed",
                total_rows_read=0,
                total_rows_written=0,
                started_ts=started_ts,
                error_message=guard_err[:_ERR_MAX_LEN],
            )
            raise RuntimeError(guard_err)

    no_progress_timeout_sec = _effective_no_progress_timeout_sec(patched_hocon)
    wave_iceberg_fanout_targets = _iceberg_fanout_targets_for_hocon(
        cfg, patched_hocon
    )
    if no_progress_timeout_sec > settings.SEATUNNEL_NO_PROGRESS_TIMEOUT_SEC:
        context.log.info(
            "No-progress watchdog được nâng lên "
            f"{no_progress_timeout_sec}s để dài hơn JDBC read timeout"
        )

    # [SingleStore fork 2026-08-06] JDBC generate_sink_sql only creates a
    # missing table; it never evolves an existing one.  Reconcile additive
    # columns before TRUNCATE so an old target cannot fail halfway through a
    # full load and leave the table empty.  This is intentionally outside the
    # full_load branch because incremental jobs need the same protection.
    # Everything from here on changes the target, so a run stopped during the
    # steps above (guard scan, publish healing) ends here with nothing touched.
    await _raise_if_run_stopped(cfg, "chuẩn bị bảng đích")
    if not settings.USE_ICEBERG_SINK and is_first_wave:
        try:
            added = await prepare_singlestore_targets(
                cfg.pipeline_id, cfg.pipeline_run_id
            )
            if added:
                context.log.info(
                    f"SingleStore sink preflight applied {len(added)} schema action(s): "
                    + ", ".join(added)
                )
        except Exception as e:  # noqa: BLE001
            err_msg = f"SingleStore schema preflight failed: {e}"
            await db.mark_terminal(
                cfg.pipeline_run_id,
                status="failed",
                rows_read=0,
                rows_written=0,
                rows_errored=0,
                bytes_read=0,
                bytes_written=0,
                error_message=err_msg[:_ERR_MAX_LEN],
                started_ts=started_ts,
            )
            if isinstance(e, SingleStoreSchemaPreflightError):
                await db.mark_table_runs_preflight_failed(
                    cfg.pipeline_run_id,
                    table_errors=e.table_errors,
                    started_ts=started_ts,
                )
            else:
                await db.mark_table_runs_terminal(
                    cfg.pipeline_run_id,
                    status="failed",
                    total_rows_read=0,
                    total_rows_written=0,
                    started_ts=started_ts,
                    error_message=err_msg[:_ERR_MAX_LEN],
                )
            raise RuntimeError(err_msg) from e

    # Every wave appends into targets the first wave emptied. Truncating again
    # would delete what the earlier waves just loaded.
    truncate_targets = cfg.full_load_targets
    legacy_full_load = truncate_targets is None and cfg.sync_mode == "full_load"
    if (
        (truncate_targets or legacy_full_load)
        and not settings.USE_ICEBERG_SINK
        and is_first_wave
    ):
        try:
            capacity = await check_singlestore_pretruncate_health()
            capacity = await check_singlestore_atomic_publish_capacity(
                cfg.atomic_publish_targets, capacity
            )
            context.log.info(
                "SingleStore pre-TRUNCATE health passed: "
                f"{capacity['leaf_count']} leaf(s), min free "
                f"{capacity['min_available_mb'] / 1024:.1f}GB "
                f"({capacity['min_free_percent']:.1f}%), "
                f"database={capacity['database_health']}, "
                f"ddl_probe={capacity['ddl_probe']}"
            )
        except Exception as e:  # noqa: BLE001 — destructive fail-closed gate
            err_msg = f"SingleStore pre-TRUNCATE health failed: {e}"
            await db.mark_terminal(
                cfg.pipeline_run_id,
                status="failed",
                rows_read=0,
                rows_written=0,
                rows_errored=0,
                bytes_read=0,
                bytes_written=0,
                error_message=err_msg[:_ERR_MAX_LEN],
                started_ts=started_ts,
            )
            if truncate_targets:
                await db.mark_table_runs_preflight_failed(
                    cfg.pipeline_run_id,
                    table_errors={
                        target: err_msg[:_ERR_MAX_LEN]
                        for target in truncate_targets
                    },
                    started_ts=started_ts,
                )
            else:
                await db.mark_table_runs_terminal(
                    cfg.pipeline_run_id,
                    status="failed",
                    total_rows_read=0,
                    total_rows_written=0,
                    started_ts=started_ts,
                    error_message=err_msg[:_ERR_MAX_LEN],
                )
            raise RuntimeError(err_msg) from e

    # JDBC APPEND is auto-commit by default. A canceled/failed incremental
    # job may therefore have visible rows even though SeaTunnel's
    # TableSinkCommittedCount stays zero. Remove the exact tail/window that
    # this run is about to reload, after all non-destructive preflight passed.
    # Destructive like TRUNCATE: it deletes the tail this run is about to
    # reload, so a later wave must not repeat it over rows already landed.
    # Proposal 009 (F03): a range this run reloads is NOT deleted up front any
    # more. It is loaded into a staging table and swapped in one transaction
    # after verification, so the serving table never has a hole in it. Only a
    # table whose serving table does not exist yet (nothing to protect) loads
    # directly.
    range_mapping: dict[str, str] = {}
    try:
        if cfg.incremental_cleanup_plan and not settings.USE_ICEBERG_SINK:
            from orchestration.assets import _range_replace

            range_slices = _range_replace.parse_plan(cfg.incremental_cleanup_plan)
            if is_first_wave:
                range_mapping = await _range_replace.prepare(
                    range_slices, cfg.pipeline_run_id
                )
                await db.merge_run_metadata(
                    cfg.pipeline_run_id,
                    {
                        "range_replace": {
                            "staged": range_mapping,
                            "prepared_at": datetime.now(timezone.utc).isoformat(),
                            "plan": cfg.incremental_cleanup_plan,
                        }
                    },
                )
                if range_mapping:
                    context.log.info(
                        "Nạp lại dải vào bảng tạm, bảng đang phục vụ giữ nguyên tới khi "
                        "thay dải: " + ", ".join(
                            f"{base} → {staging}" for base, staging in range_mapping.items()
                        )
                    )
            else:
                range_mapping = await _range_replace.existing_mapping(
                    range_slices, cfg.pipeline_run_id
                )
            patched_hocon = _range_replace.redirect_sinks(patched_hocon, range_mapping)
    except Exception as e:  # noqa: BLE001
        err_msg = f"Không chuẩn bị được bảng tạm để nạp lại dải: {e}"
        await db.mark_terminal(
            cfg.pipeline_run_id,
            status="failed",
            rows_read=0,
            rows_written=0,
            rows_errored=0,
            bytes_read=0,
            bytes_written=0,
            error_message=err_msg[:_ERR_MAX_LEN],
            started_ts=started_ts,
        )
        await db.mark_table_runs_terminal(
            cfg.pipeline_run_id,
            status="failed",
            total_rows_read=0,
            total_rows_written=0,
            started_ts=started_ts,
            error_message=err_msg[:_ERR_MAX_LEN],
        )
        raise RuntimeError(err_msg) from e

    # Iceberg write-audit-publish: every table of this wave that already
    # serves data is loaded into a staging branch and published at the end of
    # the wave, after verification, by one compare-and-swap of `main`. Readers
    # never see it emptied, half loaded or short of a reloaded range, and a
    # failed load leaves it exactly as it was.
    if settings.USE_ICEBERG_SINK and not setup_only:
        try:
            from orchestration.assets._range_replace import parse_plan

            patched_hocon, iceberg_staged = await wap.stage_wave(
                cfg.pipeline_run_id,
                patched_hocon,
                fanout_targets=wave_iceberg_fanout_targets,
                range_slices=parse_plan(cfg.incremental_cleanup_plan),
            )
            if _reads_oracle_rowid_ranges(patched_hocon):
                await _require_rowid_tables_staged(cfg, patched_hocon, iceberg_staged)
        except Exception as e:  # noqa: BLE001
            err_msg = f"Không chuẩn bị được nhánh nạp tạm (Iceberg): {e}"
            if table_job is not None:
                await _finish_failed_table_job(
                    context, cfg, table_job, status="failed", error=err_msg,
                    started_ts=started_ts,
                )
                raise TableJobFailed(err_msg) from e
            try:
                await wap.abandon_staged(cfg.pipeline_run_id, err_msg[:300])
            except Exception as exc:  # noqa: BLE001 — the healer retries
                context.log.warning(f"Chưa bỏ được nhánh tạm: {exc}")
            await db.mark_terminal(
                cfg.pipeline_run_id,
                status="failed",
                rows_read=0,
                rows_written=0,
                rows_errored=0,
                bytes_read=0,
                bytes_written=0,
                error_message=err_msg[:_ERR_MAX_LEN],
                started_ts=started_ts,
            )
            await db.mark_table_runs_terminal(
                cfg.pipeline_run_id,
                status="failed",
                total_rows_read=0,
                total_rows_written=0,
                started_ts=started_ts,
                error_message=err_msg[:_ERR_MAX_LEN],
                keep_published=not is_first_wave,
            )
            raise RuntimeError(err_msg) from e
        if iceberg_staged:
            # A staged fan-out target is emptied on its branch, never on main.
            wave_iceberg_fanout_targets = [
                (namespace, table)
                for namespace, table in wave_iceberg_fanout_targets
                if table not in iceberg_staged
            ]
            context.log.info(
                "Nạp vào nhánh tạm, bảng đang phục vụ giữ nguyên tới khi publish: "
                + ", ".join(f"{t} → {b}" for t, b in iceberg_staged.items())
            )
            try:
                await db.merge_run_metadata(
                    cfg.pipeline_run_id,
                    {f"iceberg_wap_wave_{wave_index + 1}": {
                        "staged": iceberg_staged,
                        "at": datetime.now(timezone.utc).isoformat(),
                    }},
                )
            except Exception as exc:  # noqa: BLE001 — observability only
                context.log.warning(f"Không ghi được metadata nhánh tạm: {exc}")

    # A partitioned Iceberg replacement has several APPEND sink vertices.
    # Clear its physical table once, after every non-destructive source guard
    # has passed and immediately before this wave is submitted.  Later waves
    # only clear their own targets, never data landed by an earlier wave.
    # Only a table created by this run gets here; one that already served
    # data is staged above.
    if wave_iceberg_fanout_targets and not setup_only:
        try:
            cleared = await asyncio.to_thread(
                clear_full_load_fanout_targets,
                wave_iceberg_fanout_targets,
                run_id=cfg.pipeline_run_id,
            )
            await db.merge_run_metadata(
                cfg.pipeline_run_id,
                {
                    "iceberg_full_load_fanout_targets": [
                        f"{namespace}.{table}"
                        for namespace, table in wave_iceberg_fanout_targets
                    ],
                    "iceberg_fanout_reset_at": datetime.now(
                        timezone.utc
                    ).isoformat(),
                },
            )
            context.log.info(
                "Reset Iceberg target(s) before partition fan-out: "
                + ", ".join(cleared or [
                    f"{namespace}.{table} (new)"
                    for namespace, table in wave_iceberg_fanout_targets
                ])
            )
        except Exception as e:  # noqa: BLE001
            err_msg = f"Iceberg fan-out reset failed before full_load: {e}"
            if table_job is not None:
                await _finish_failed_table_job(
                    context, cfg, table_job, status="failed", error=err_msg,
                    started_ts=started_ts,
                )
                raise TableJobFailed(err_msg) from e
            await db.mark_terminal(
                cfg.pipeline_run_id,
                status="failed",
                rows_read=0,
                rows_written=0,
                rows_errored=0,
                bytes_read=0,
                bytes_written=0,
                error_message=err_msg[:_ERR_MAX_LEN],
                started_ts=started_ts,
            )
            await db.mark_table_runs_terminal(
                cfg.pipeline_run_id,
                status="failed",
                total_rows_read=0,
                total_rows_written=0,
                started_ts=started_ts,
                error_message=err_msg[:_ERR_MAX_LEN],
                keep_published=not is_first_wave,
            )
            raise RuntimeError(err_msg) from e

    # [Fix duplicate-key 2026-05-14] Full-load = truncate-and-reload. SeaTunnel
    # JDBC sink (`generate_sink_sql=true`) chỉ generate INSERT — không có
    # TRUNCATE bước trước, nên run 2 sẽ violate PK. Run TRUNCATE ở đây trước
    # khi submit job. Truncate fail (FK / permission) → mark run failed sớm,
    # không waste resource submit SeaTunnel.
    # Only the first wave may do this. A later wave truncating again would
    # delete exactly what the earlier waves just loaded — the wave test lost
    # 21.5M rows to precisely that before this gate existed.
    if (truncate_targets or legacy_full_load) and is_first_wave:
        claimed_targets: list[str] = []
        try:
            # Destructive boundary starts only after every source/schema/
            # numeric preflight above has passed. Claim all physical targets
            # atomically to prevent cross-pipeline TRUNCATE races.
            if truncate_targets:
                claimed_targets = await db.begin_full_load_maintenance(
                    cfg.pipeline_run_id, truncate_targets
                )
                await db.mark_full_load_refresh_state(
                    cfg.pipeline_run_id,
                    "maintenance",
                    targets=claimed_targets,
                )
            truncated = await db.truncate_full_load_targets(
                cfg.pipeline_id,
                targets=truncate_targets,
            )
            if claimed_targets:
                await db.mark_full_load_refresh_state(
                    cfg.pipeline_run_id,
                    "loading",
                    targets=claimed_targets,
                )
            if truncated:
                context.log.info(
                    f"Truncated {len(truncated)} sink table(s) before full_load: "
                    + ", ".join(truncated)
                )
        except Exception as e:  # noqa: BLE001
            err_msg = f"TRUNCATE failed before full_load: {e}"
            if claimed_targets:
                await db.mark_full_load_refresh_state(
                    cfg.pipeline_run_id,
                    "failed",
                    targets=claimed_targets,
                    error_message=err_msg,
                )
            await db.mark_terminal(
                cfg.pipeline_run_id,
                status="failed",
                rows_read=0,
                rows_written=0,
                rows_errored=0,
                bytes_read=0,
                bytes_written=0,
                error_message=err_msg,
                started_ts=started_ts,
            )
            await db.mark_table_runs_terminal(
                cfg.pipeline_run_id,
                status="failed",
                total_rows_read=0,
                total_rows_written=0,
                started_ts=started_ts,
                error_message=err_msg,
            )
            raise RuntimeError(err_msg) from e

    if setup_only:
        # The run's one-time setup is done; its table jobs stage and submit
        # each on their own (`_run_table_jobs`).
        return {}

    client = SeaTunnelClient()
    if hasattr(client, "_submit_timeout"):
        client._submit_timeout = max(
            float(client._submit_timeout),
            float(settings.BATCH_SEATUNNEL_SUBMIT_TIMEOUT),
        )
    try:
        job_name = f"dp_pipeline_{cfg.pipeline_id[:8]}_{cfg.pipeline_run_id[:8]}"
        if table_job is not None and total_waves > 1:
            job_name = f"{job_name}_w{wave_index + 1}"
        if is_first_wave:
            try:
                await db.merge_run_metadata(
                    cfg.pipeline_run_id,
                    {
                        "seatunnel_submit_started_at": datetime.now(
                            timezone.utc
                        ).isoformat(),
                        "worker_pre_submit_ms": round(
                            (time.time() - started_ts) * 1000, 2
                        ),
                    },
                )
            except Exception as exc:  # noqa: BLE001
                context.log.warning(f"Không ghi được phase submit: {exc}")
        # A source whose account quota is shared: wait for room before
        # sending the wave, rather than letting its readers be refused.
        try:
            quota = await _gate.source_quota(cfg.pipeline_id)
            need = _gate.wave_session_need(patched_hocon) if quota else None
            if quota and need:
                gate = await _gate.wait_for_sessions(
                    quota,
                    need,
                    heartbeat=lambda: db.update_heartbeat(cfg.pipeline_run_id),
                    canceled=lambda: db.is_cancel_requested(cfg.pipeline_run_id),
                    log=context.log.info,
                    label=f"Đợt {wave_index + 1}/{total_waves}",
                )
                if gate.get("attempts", 1) > 1:
                    await db.merge_run_metadata(
                        cfg.pipeline_run_id, {"source_session_gate": gate}
                    )
        except Exception as exc:  # noqa: BLE001 — the gate never blocks a run
            context.log.warning(f"Không kiểm được session nguồn: {exc}")
        try:
            seatunnel_job_id = await _submit_job(
                context, cfg, client, apply_batch_tag_filter(patched_hocon), job_name
            )
        except SeaTunnelClientError as e:
            err_msg = f"SeaTunnel submit failed: {e.message}"
            if "BATCH_SUBMIT_UNCONFIRMED" in (e.message or ""):
                await _cleanup_unconfirmed_submit(context, cfg, client, job_name)
            if table_job is not None:
                await _finish_failed_table_job(
                    context, cfg, table_job, status="failed", error=err_msg,
                    started_ts=started_ts,
                )
                raise TableJobFailed(err_msg) from e
            await db.mark_full_load_refresh_state(
                cfg.pipeline_run_id, "failed", error_message=err_msg
            )
            await db.mark_terminal(
                cfg.pipeline_run_id,
                status="failed",
                rows_read=0,
                rows_written=0,
                rows_errored=0,
                bytes_read=0,
                bytes_written=0,
                error_message=err_msg,
                started_ts=started_ts,
            )
            await db.mark_table_runs_terminal(
                cfg.pipeline_run_id,
                status="failed",
                total_rows_read=0,
                total_rows_written=0,
                started_ts=started_ts,
                error_message=err_msg,
                keep_published=not is_first_wave,
            )
            raise
        context.log.info(f"SeaTunnel job submitted: {seatunnel_job_id}")
        # Claim the job id on the table rows before the first poll. If this
        # process dies now, the orphan sweeper needs an id to kill; without it
        # the job survives its own run and writes into whatever the next run
        # loads into the same target.
        try:
            await db.record_seatunnel_job_id(
                cfg.pipeline_run_id, seatunnel_job_id,
                sink_tables=table_job.tables if table_job is not None else None,
            )
        except Exception as exc:  # noqa: BLE001
            context.log.warning(f"Không ghi được seatunnel_job_id: {exc}")
        try:
            # Every wave, not just the first: the metadata id must name the
            # job that is running now, or a sweep kills an already-dead job
            # and leaves the live one behind.
            await db.merge_run_metadata(
                cfg.pipeline_run_id,
                {
                    "seatunnel_submitted_at" if is_first_wave else "seatunnel_last_wave_submitted_at": datetime.now(
                        timezone.utc
                    ).isoformat(),
                    "seatunnel_job_id": seatunnel_job_id,
                    "seatunnel_no_progress_timeout_sec": no_progress_timeout_sec,
                    **(
                        {f"table_job_{table_job.index + 1}": {
                            "tables": table_job.tables,
                            "seatunnel_job_id": seatunnel_job_id,
                            "submitted_at": datetime.now(timezone.utc).isoformat(),
                        }}
                        if table_job is not None else {}
                    ),
                },
            )
        except Exception as exc:  # noqa: BLE001
            context.log.warning(f"Không ghi được seatunnel_submitted_at: {exc}")
        # The tables of this job are being read: their flags show RUNNING.
        _flag_sync(
            cfg.pipeline_run_id,
            table_job.tables if table_job is not None else _gate.wave_sink_tables(patched_hocon),
        )

        # Poll loop
        # A table job waits its turn for readers, so its time runs from its
        # own submit rather than from the run's start.
        deadline = (
            time.time() if table_job is not None else started_ts
        ) + settings.SEATUNNEL_JOB_TIMEOUT_SEC
        last_data_progress_at = time.time()
        last_counters: Optional[tuple[int, int]] = None
        last_status = "SCHEDULED"
        last_metrics: dict[str, int] = {
            "rows_read": 0,
            "rows_written": 0,
            "rows_errored": 0,
            "bytes_read": 0,
            "bytes_written": 0,
        }
        # Earlier waves' counters travel with the run: the finalizer decides
        # each table's status from this map, and a table loaded by wave 1 must
        # not look absent — hence failed — when wave 3 finalizes.
        last_table_metrics: dict[str, dict[str, Any]] = dict(
            carried_table_metrics or {}
        )
        table_completion_state: dict[str, tuple[int, int, int]] = {}
        # Phase 3 polish: holds the most recent raw job-info payload so the
        # failure branch can read SeaTunnel's `errorMsg` even when the poll
        # that returned the FAILED status is the only one we kept.
        last_raw: dict[str, Any] = {}
        # [088 / 2026-06-11 liveness] Heartbeat ~30s (sweeper đọc) + progress
        # log 5' (compute logs có dấu vết — sự cố b4c38dcd im lặng 1h không
        # ai biết op sống hay chết).
        last_heartbeat = 0.0
        last_progress_log = time.time()
        last_table_status_refresh = 0.0
        while True:
            now = time.time()
            if now - last_heartbeat >= 30:
                await db.update_heartbeat(cfg.pipeline_run_id)
                last_heartbeat = now
            if now - last_progress_log >= 300:
                context.log.info(
                    f"SeaTunnel job {seatunnel_job_id} đang chạy "
                    f"({(now - started_ts) / 60:.0f} phút, "
                    f"status={last_status}, "
                    f"rows_written={last_metrics['rows_written']})"
                )
                last_progress_log = now
            hard_timeout = now > deadline
            no_progress_timeout = (
                now - last_data_progress_at
                > no_progress_timeout_sec
            )
            if hard_timeout or no_progress_timeout:
                err = (
                    (
                        f"Timeout cứng sau {settings.SEATUNNEL_JOB_TIMEOUT_SEC}s"
                        if hard_timeout
                        else "Không có tiến độ rows_read/rows_written trong "
                        f"{no_progress_timeout_sec}s"
                    )
                    + f" (last_status={last_status})"
                )
                # [088] STOP job trước khi finalize — trước đây timeout bỏ
                # mặc SeaTunnel chạy tiếp, đốt nguồn hàng giờ vô chủ.
                try:
                    await client.stop_job(seatunnel_job_id)
                    context.log.warning(
                        f"Timeout — đã stop SeaTunnel job {seatunnel_job_id}"
                    )
                except Exception as stop_exc:  # noqa: BLE001 — best-effort
                    context.log.warning(
                        f"Timeout — stop job thất bại (job có thể vẫn chạy "
                        f"trên cluster): {stop_exc}"
                    )
                last_metrics, last_table_metrics = await _terminal_metric_snapshot(
                    client, seatunnel_job_id, last_metrics, last_table_metrics
                )
                if table_job is not None:
                    await _finish_failed_table_job(
                        context, cfg, table_job, status="failed", error=err,
                        started_ts=started_ts,
                        iceberg_fanout_targets=wave_iceberg_fanout_targets,
                    )
                    raise TableJobFailed(err)
                # [Proposal 002] Post-mortem on timeout too — some tables
                # may have committed before the deadline hit.
                # [088] Bound finalize: postmortem đọc Iceberg/REST có thể
                # treo (nghi án chính của b4c38dcd: timeout 30' đã nổ nhưng
                # terminal write không bao giờ tới). Treo → fallback
                # mark_terminal thô để run LUÔN có terminal status.
                try:
                    final_status = await asyncio.wait_for(
                        db.finalize_table_runs(
                            cfg.pipeline_run_id,
                            seatunnel_job_id=seatunnel_job_id,
                            raw_terminal_status="failed",
                            error_message=err,
                            total_rows_read=last_metrics["rows_read"],
                            total_rows_written=last_metrics["rows_written"],
                            started_ts=started_ts,
                            table_metrics=last_table_metrics,
                            fail_closed_targets=_iceberg_fanout_table_names(cfg),
                        ),
                        timeout=120,
                    )
                except (asyncio.TimeoutError, Exception) as fin_exc:  # noqa: BLE001
                    context.log.error(
                        f"finalize_table_runs treo/lỗi sau timeout — "
                        f"fallback mark_terminal thô: {fin_exc}"
                    )
                    final_status = "failed"
                    await db.mark_table_runs_terminal(
                        cfg.pipeline_run_id,
                        status="failed",
                        total_rows_read=last_metrics["rows_read"],
                        total_rows_written=last_metrics["rows_written"],
                        started_ts=started_ts,
                        error_message=err,
                        keep_published=wave_index > 0,
                    )
                    await db.mark_full_load_refresh_state(
                        cfg.pipeline_run_id, "failed", error_message=err
                    )
                final_status = await _mark_unpromoted_rebuilds_unfinished(
                    context, cfg, final_status
                )
                last_metrics = await db.terminal_metrics_from_table_runs(
                    cfg.pipeline_run_id, last_metrics
                )
                if final_status in ("failed", "canceled"):
                    cleanup_err = await _cleanup_incomplete_full_load_targets(
                        context, cfg,
                        iceberg_fanout_targets=wave_iceberg_fanout_targets,
                    )
                    if cleanup_err:
                        err = f"{err}\n{cleanup_err}"
                run_error_msg = (
                    err if final_status != "partial_success" else None
                )
                await asyncio.wait_for(
                    db.mark_terminal(
                        cfg.pipeline_run_id,
                        status=final_status,
                        error_message=run_error_msg,
                        started_ts=started_ts,
                        **last_metrics,
                    ),
                    timeout=60,
                )
                # A later wave must not start after a timed-out one: the run
                # has just been finalized.
                if final_status in ("failed", "canceled") or not is_last_wave:
                    raise TimeoutError(err)
                return {
                    "seatunnel_job_id": seatunnel_job_id,
                    **last_metrics,
                }

            # Phase 3.4: check cancel signal trước khi poll
            if await db.is_cancel_requested(cfg.pipeline_run_id):
                context.log.warning(
                    f"Cancel requested cho run {cfg.pipeline_run_id}; "
                    f"stopping SeaTunnel job {seatunnel_job_id}"
                )
                await client.stop_job(seatunnel_job_id)
                last_metrics, last_table_metrics = await _terminal_metric_snapshot(
                    client, seatunnel_job_id, last_metrics, last_table_metrics
                )
                if table_job is not None:
                    await _finish_failed_table_job(
                        context, cfg, table_job, status="canceled",
                        error="Canceled by user", started_ts=started_ts,
                        iceberg_fanout_targets=wave_iceberg_fanout_targets,
                    )
                    raise RunCanceledByUser("Canceled by user")
                # [Proposal 002] On user cancel the postmortem still runs
                # (so already-committed tables show 'success' in the grid)
                # but aggregate is forced to 'canceled' by the service.
                cleanup_err = ""
                try:
                    await db.finalize_table_runs(
                        cfg.pipeline_run_id,
                        seatunnel_job_id=seatunnel_job_id,
                        raw_terminal_status="canceled",
                        error_message="Canceled by user",
                        total_rows_read=last_metrics["rows_read"],
                        total_rows_written=last_metrics["rows_written"],
                        started_ts=started_ts,
                        table_metrics=last_table_metrics,
                        fail_closed_targets=_iceberg_fanout_table_names(cfg),
                    )
                finally:
                    cleanup_err = await _cleanup_incomplete_full_load_targets(
                        context, cfg,
                        iceberg_fanout_targets=wave_iceberg_fanout_targets,
                    )
                await _mark_unpromoted_rebuilds_unfinished(
                    context, cfg, "canceled"
                )
                last_metrics = await db.terminal_metrics_from_table_runs(
                    cfg.pipeline_run_id, last_metrics
                )
                cancel_error = "Canceled by user"
                if cleanup_err:
                    cancel_error = f"{cancel_error}\n{cleanup_err}"
                await db.mark_terminal(
                    cfg.pipeline_run_id,
                    status="canceled",
                    error_message=cancel_error,
                    started_ts=started_ts,
                    **last_metrics,
                )
                # Raise, never return: a return read as "wave done" and the
                # next wave was sent one second after the run was canceled
                # (25/09, run #77 — its job ran on until stopped by hand).
                raise RunCanceledByUser(cancel_error)

            try:
                info = await client.get_job_info(seatunnel_job_id)
            except SeaTunnelClientError as e:
                # Treat as transient — log + retry next iteration.
                context.log.warning(f"SeaTunnel poll error (sẽ retry): {e.message}")
                await asyncio.sleep(settings.SEATUNNEL_POLL_INTERVAL_SEC)
                continue

            last_status = info["status"]
            # Phase 3 polish 2026-05-14: keep the raw payload so we can surface
            # SeaTunnel's `errorMsg` (root-cause stacktrace) when the job ends
            # in FAILED. Previously the user only saw "SeaTunnel job FAILED"
            # with no hint about which table or why.
            last_raw = info.get("raw") or {}
            if info["metrics"]:
                last_metrics = {**last_metrics, **info["metrics"]}
                counters = (
                    int(last_metrics.get("rows_read") or 0),
                    int(last_metrics.get("rows_written") or 0),
                )
                if _counters_advanced(last_counters, counters):
                    last_data_progress_at = now
                last_counters = counters
                # Phase 3.4: push incremental metrics vào DB cho FE realtime
                if table_job is not None:
                    # The run's counters are the sum of its table jobs'.
                    await table_job.report_progress(last_metrics)
                else:
                    await db.update_progress(cfg.pipeline_run_id, **last_metrics)
            if info.get("table_metrics"):
                last_table_metrics = _merge_table_metrics(
                    last_table_metrics, info["table_metrics"],
                    terminal=last_status in _TERMINAL_OK, job_id=seatunnel_job_id,
                )
                _annotate_stable_table_completion(
                    last_table_metrics, table_completion_state
                )
                # [SS fork 2026-08-07] Real-time per-table progress: update
                # pipeline_table_runs.rows_written mỗi poll cycle từ SeaTunnel
                # `TableSinkWriteCount` (đã có `_extract_table_sink_metrics`).
                # Trước fix: per-table chỉ update lúc terminal → UI hiện
                # "running rw=0" cho mọi bảng suốt cả run dài. Sau fix:
                # 2 bảng nhỏ xong trong giây đầu → UI thấy row count ngay.
                try:
                    await db.update_table_runs_progress(
                        cfg.pipeline_run_id, last_table_metrics
                    )
                except Exception as e:  # noqa: BLE001 — non-critical
                    context.log.warning(
                        f"update_table_runs_progress failed (tiếp poll): {e}"
                    )

            if (
                last_status not in _TERMINAL
                and table_job is None
                and settings.BATCH_PARTIAL_SUCCESS_ENABLED
                and settings.USE_ICEBERG_SINK
                # One fan-out table produces several append snapshots.  The
                # first shard is not table completion, so defer classification
                # until the SeaTunnel job itself reaches a terminal state.
                and not wave_iceberg_fanout_targets
                and now - last_table_status_refresh
                >= settings.BATCH_TABLE_STATUS_REFRESH_SEC
            ):
                refreshed = await db.refresh_committed_table_runs(
                    cfg.pipeline_run_id,
                    seatunnel_job_id=seatunnel_job_id,
                )
                if refreshed:
                    context.log.info(
                        f"Per-table live refresh: {refreshed} table(s) "
                        f"committed for run {cfg.pipeline_run_id}"
                    )
                last_table_status_refresh = now

            if last_status in _TERMINAL:
                break
            await asyncio.sleep(settings.SEATUNNEL_POLL_INTERVAL_SEC)

        if last_status in _TERMINAL_OK:
            await _record_checked_columns(context, cfg, patched_hocon)

        if last_status in _TERMINAL_OK and _reads_oracle_rowid_ranges(patched_hocon):
            try:
                await _verify_oracle_rowid(cfg, patched_hocon)
            except Exception as exc:  # noqa: BLE001 — fail before success/publish/flags
                last_status = "FAILED"
                message = f"ORACLE_ROWID_TOPOLOGY: Chưa công bố: {str(exc)[:700]}"
                last_raw = {**last_raw, "errorMsg": message}
                context.log.error(message)

        if last_status in _TERMINAL_OK and table_job is not None:
            await _publish_table_job(
                context, cfg, table_job,
                seatunnel_job_id=seatunnel_job_id,
                last_metrics=last_metrics,
                table_metrics=last_table_metrics,
                started_ts=started_ts,
                sinks=_gate.wave_sink_tables(patched_hocon) or table_job.physical,
            )
            return {
                "seatunnel_job_id": seatunnel_job_id,
                "table_metrics": last_table_metrics,
                **last_metrics,
            }

        if last_status in _TERMINAL_OK and not is_last_wave:
            # This wave landed but the run is not over: later waves still have
            # tables to load. Finalizing here would mark the run terminal and
            # leave the remaining waves writing into a closed run, so hand the
            # counters back and let the caller start the next one.
            handing_off_to_next_wave = True
            context.log.info(
                f"Đợt {wave_index + 1}/{total_waves} xong: "
                f"written={last_metrics['rows_written']}"
            )
            await _publish_finished_wave(
                context, cfg,
                seatunnel_job_id=seatunnel_job_id,
                wave_label=f"{wave_index + 1}/{total_waves}",
                last_metrics=last_metrics,
                table_metrics=last_table_metrics,
                carried_table_metrics=carried_table_metrics or {},
                started_ts=started_ts,
                wave_tables=_gate.wave_sink_tables(patched_hocon),
            )
            return {
                "seatunnel_job_id": seatunnel_job_id,
                "wave_table_metrics": last_table_metrics,
                **last_metrics,
            }

        try:
            await db.merge_run_metadata(cfg.pipeline_run_id, {
                "verification_started_at": datetime.now(timezone.utc).isoformat(),
            })
        except Exception as exc:
            context.log.warning(f"Không ghi được mốc kiểm tra kết quả: {type(exc).__name__}")

        if last_status in _TERMINAL_OK:
            # [Proposal 002 / 2026-05-28] Post-mortem may override 'success'
            # → 'partial_success' if Iceberg shows mixed outcomes. Edge case:
            # Zeta reports FINISHED but a sink writer silently swallowed a
            # commit error (rare but observed in 2.3.8 pre-9415-fix). Run
            # finalize BEFORE mark_terminal so the run row carries the
            # adjusted status + notification fires once with the right type.
            final_status = await db.finalize_table_runs(
                cfg.pipeline_run_id,
                seatunnel_job_id=seatunnel_job_id,
                raw_terminal_status="success",
                error_message=None,
                total_rows_read=last_metrics["rows_read"],
                total_rows_written=last_metrics["rows_written"],
                started_ts=started_ts,
                table_metrics=last_table_metrics,
                fail_closed_targets=_iceberg_fanout_table_names(cfg),
            )
            promotion_error: Optional[str] = None
            if final_status not in ("failed", "canceled") and not settings.USE_ICEBERG_SINK:
                try:
                    promotion = await promote_successful_schema_rebuilds(
                        cfg.pipeline_run_id
                    )
                except Exception as exc:  # noqa: BLE001 — serving table stays intact
                    promotion_error = (
                        "Nạp candidate thành công nhưng bước đối soát/chuyển "
                        f"bảng lỗi: {str(exc)[:700]}"
                    )
                    promotion = await fail_pending_schema_rebuilds(
                        cfg.pipeline_run_id, promotion_error
                    )
                if promotion.failures:
                    promotion_error = "; ".join(
                        f"{table}: {message}"
                        for table, message in promotion.failures.items()
                    )[:1200]
                    context.log.error(promotion_error)
                if promotion.promoted:
                    context.log.info(
                        "Promoted guarded schema rebuild(s): "
                        + ", ".join(promotion.promoted)
                    )
                final_status = promotion.aggregate_status
            if settings.USE_ICEBERG_SINK:
                final_status, publish_error = await _publish_iceberg_run(
                    context, cfg, final_status, last_table_metrics
                )
                if publish_error:
                    promotion_error = (
                        f"{promotion_error}; {publish_error}"
                        if promotion_error else publish_error
                    )
            if (
                final_status not in ("failed", "canceled")
                and cfg.incremental_cleanup_plan
                and not settings.USE_ICEBERG_SINK
            ):
                from orchestration.assets import _range_replace

                try:
                    range_slices = _range_replace.parse_plan(cfg.incremental_cleanup_plan)
                    staged = await _range_replace.existing_mapping(
                        range_slices, cfg.pipeline_run_id
                    )
                    replaced = await _range_replace.publish(
                        range_slices, staged, cfg.pipeline_run_id
                    )
                except Exception as exc:  # noqa: BLE001 — serving ranges untouched
                    replaced = {"published": {}, "failures": {"*": str(exc)[:600]}}
                    await _range_replace.fail_pending_range_replaces(
                        cfg.pipeline_run_id, str(exc)
                    )
                await db.merge_run_metadata(
                    cfg.pipeline_run_id,
                    {"range_replace_result": {
                        **replaced,
                        "finished_at": datetime.now(timezone.utc).isoformat(),
                    }},
                )
                if replaced["failures"]:
                    range_error = "; ".join(
                        f"{t}: {m}" for t, m in replaced["failures"].items()
                    )[:1200]
                    context.log.error(range_error)
                    promotion_error = (
                        f"{promotion_error}; {range_error}" if promotion_error else range_error
                    )
                    final_status = await db.aggregate_table_run_status(cfg.pipeline_run_id)
                if replaced["published"]:
                    context.log.info(
                        "Đã thay dải trong một giao dịch: "
                        + ", ".join(
                            f"{t} (xoá {e['deleted']}, chèn {e['inserted']})"
                            for t, e in replaced["published"].items()
                        )
                    )
            last_metrics = await db.terminal_metrics_from_table_runs(
                cfg.pipeline_run_id, last_metrics
            )
            # Stamp pipeline_tables.last_success_at for every table that
            # landed. This is the freshness signal the operator sees per-table
            # in the UI, distinct from the run-level status. Called after
            # promote so a rebuild that later failed reconciliation does not
            # bump its table forward on a false positive.
            try:
                stamped = await db.stamp_last_success(cfg.pipeline_run_id)
                if stamped:
                    context.log.info(
                        f"Stamped freshness on {stamped} table(s)"
                    )
            except Exception as freshness_exc:  # noqa: BLE001
                context.log.warning(
                    f"stamp_last_success failed (non-fatal): {freshness_exc}"
                )
            if final_status in ("failed", "canceled"):
                cleanup_err = await _cleanup_incomplete_full_load_targets(
                    context, cfg,
                    iceberg_fanout_targets=wave_iceberg_fanout_targets,
                )
            else:
                cleanup_err = ""
            # [Bug 2/3 fix 2026-05-26] update_watermark refactor — fetches
            # pipeline + pipeline_tables internally để handle multi-table per
            # table watermark + Iceberg sink (queries StarRocks, not PG).
            # Persist before marking the run terminal. A DB-level watermark
            # failure must not leave a visually successful run with stale
            # state; classify it partial_success so the next idempotent retry
            # safely replaces the same tail.
            watermark_error: Optional[str] = promotion_error or cleanup_err or None
            if final_status not in ("failed", "canceled"):
                try:
                    await db.update_watermark(
                        cfg.pipeline_id,
                        last_metrics["rows_written"],
                        run_id=cfg.pipeline_run_id,
                    )
                except Exception as exc:  # noqa: BLE001
                    watermark_error = (
                        "Dữ liệu đã nạp nhưng không chốt được watermark: "
                        f"{str(exc)[:500]}"
                    )
                    final_status = "partial_success"
                    context.log.error(watermark_error)
            await db.mark_terminal(
                cfg.pipeline_run_id,
                status=final_status,
                error_message=watermark_error,
                started_ts=started_ts,
                **last_metrics,
            )
            if final_status in ("failed", "canceled"):
                raise RuntimeError(
                    watermark_error
                    or "SeaTunnel FINISHED nhưng sink reconciliation không đạt"
                )
            await _deliver_post_run(context, cfg)
            context.log.info(
                f"Pipeline run finished OK: read={last_metrics['rows_read']} "
                f"written={last_metrics['rows_written']} "
                f"errored={last_metrics['rows_errored']} "
                f"bytes_read={last_metrics['bytes_read']} "
                f"bytes_written={last_metrics['bytes_written']}"
            )
            return {
                "seatunnel_job_id": seatunnel_job_id,
                **last_metrics,
            }

        # FAILED / CANCELED — surface SeaTunnel's errorMsg (root cause) so the
        # UI can show something actionable instead of just "SeaTunnel job
        # FAILED". `_summarize_seatunnel_error` extracts the deepest "Caused
        # by" line plus a hint of which sink table was being written.
        st_error = str(last_raw.get("errorMsg") or "").strip()
        if st_error:
            from app.services.batch_failure import describe_batch_failure
            failure = describe_batch_failure(st_error)
            err_msg = failure.message()
            try:
                await db.merge_run_metadata(cfg.pipeline_run_id, {"failure": failure.as_dict()})
            except Exception as exc:
                context.log.warning(f"Không ghi được chẩn đoán lỗi: {type(exc).__name__}")
        else:
            err_msg = f"SeaTunnel job {last_status}"

        # A wave failure is otherwise only recorded per table; write it to
        # Dagster stdout too so the root cause is visible in the same place
        # the operator watches the run land.
        context.log.error(
            f"Đợt {wave_index + 1}/{total_waves} lỗi (SeaTunnel job "
            f"{seatunnel_job_id}, status={last_status}): {err_msg}"
        )

        # A checked column read a value its type cannot hold. The read stopped
        # there, so nothing was rounded; name the column, and when the lake
        # column can be widened, measure, widen and send the wave again.
        failed_checks = _failed_checks(cfg, st_error)
        if failed_checks:
            note = _describe_failed_checks(failed_checks)
            if (
                numeric_heal_allowed
                and last_status == "FAILED"
                and not await db.is_cancel_requested(cfg.pipeline_run_id)
            ):
                try:
                    patches, heal_note = await _heal_failed_checks(
                        context, cfg, failed_checks, patched_hocon
                    )
                except RunCanceledByUser:
                    raise
                except Exception as exc:  # noqa: BLE001 — reported with the failure
                    patches, heal_note = [], f"tự sửa lỗi: {str(exc)[:300]}"
                if patches:
                    handing_off_to_next_wave = True  # the run still owns its targets
                    raise WaveNumericHealed(
                        f"{note} Đã nới kiểu theo chuẩn: {heal_note}", patches
                    )
                note = f"{note} Không tự sửa được: {heal_note}"
            elif not numeric_heal_allowed:
                note = (
                    f"{note} Đợt này đã được nới kiểu nhiều lần trong run mà "
                    "vẫn gặp giá trị không vừa: dữ liệu nguồn có thể đang thay đổi "
                    "trong lúc nạp; hãy chạy lại."
                )
            context.log.error(note)
            err_msg = f"{note}\n{err_msg}"[:_ERR_MAX_LEN]

        # The source refused a session: another client held the account's
        # quota at the moment the readers connected. Hand the wave back to be
        # sent again once there is room, without closing the run — the tables
        # already published stay published, the later waves still to come.
        if (
            session_retry_allowed
            and last_status == "FAILED"
            and _gate.is_session_refusal(st_error)
            and not await db.is_cancel_requested(cfg.pipeline_run_id)
        ):
            handing_off_to_next_wave = True  # the run still owns its targets
            raise WaveRefusedBySource(err_msg)

        if table_job is not None:
            await _finish_failed_table_job(
                context, cfg, table_job,
                status="canceled" if last_status == "CANCELED" else "failed",
                error=err_msg, started_ts=started_ts,
                iceberg_fanout_targets=wave_iceberg_fanout_targets,
            )
            raise TableJobFailed(err_msg)

        # [Proposal 002 / 2026-05-28] Post-mortem on the failed branch is
        # where partial_success is most valuable: Zeta reports FAILED on the
        # 35th table but Iceberg shows 34 valid snapshots from earlier in
        # the same submission — operator can retry only the 6 failed tables
        # instead of re-running all 40.
        cleanup_err = ""
        try:
            final_status = await db.finalize_table_runs(
                cfg.pipeline_run_id,
                seatunnel_job_id=seatunnel_job_id,
                raw_terminal_status="failed",
                error_message=err_msg,
                total_rows_read=last_metrics["rows_read"],
                total_rows_written=last_metrics["rows_written"],
                started_ts=started_ts,
                table_metrics=last_table_metrics,
                fail_closed_targets=_iceberg_fanout_table_names(cfg),
            )
        finally:
            cleanup_err = await _cleanup_incomplete_full_load_targets(
                context, cfg,
                iceberg_fanout_targets=wave_iceberg_fanout_targets,
            )
        final_status = await _mark_unpromoted_rebuilds_unfinished(
            context, cfg, final_status
        )
        last_metrics = await db.terminal_metrics_from_table_runs(
            cfg.pipeline_run_id, last_metrics
        )
        if cleanup_err:
            err_msg = f"{err_msg}\n{cleanup_err}"
        # error_message stays on the run only when nothing landed (full fail).
        # On partial_success we clear it; per-table errors live in
        # pipeline_table_runs.error_message so the run-level message would
        # be misleading ("Pipeline failed" when 34/40 tables succeeded).
        run_error_msg = err_msg if final_status != "partial_success" else None
        await db.mark_terminal(
            cfg.pipeline_run_id,
            status=final_status,
            error_message=run_error_msg,
            started_ts=started_ts,
            **last_metrics,
        )
        # When post-mortem promotes to partial_success, the run "succeeded
        # in part" → don't raise on the LAST wave (raising marks the Dagster
        # op failed which cascades to the job → user sees "job failed" in
        # Dagster UI even though partial commit landed). Only raise for true
        # full-fail on the last wave.
        #
        # On a MID-run wave failure the run has just been `mark_terminal`-ed
        # above, so any further wave would write into a finalized run and
        # merely burn 1–2 minutes per wave without a way to recover the ones
        # that already failed. Always raise so `_run_all_waves` stops now and
        # the auto-retry sensor picks the failed subset up cleanly.
        if final_status in ("failed", "canceled") or not is_last_wave:
            raise RuntimeError(err_msg)
        return {
            "seatunnel_job_id": seatunnel_job_id,
            **last_metrics,
        }
    finally:
        # Last-resort release for any exception path not handled above
        # (metric finalizer crash, worker cancellation, unexpected driver
        # error). READY/FAILED targets already cleared active_run_id, so this
        # update is a no-op for normal terminal paths.
        #
        # An intermediate wave is the exception: it returns with the run still
        # open and every target it has not reached yet still owned by the run.
        # Releasing here would strand them — the state machine would show them
        # failed and the final promote, which matches on ownership, would skip
        # the tables this wave just loaded.
        if (truncate_targets or legacy_full_load) and not handing_off_to_next_wave:
            try:
                await db.mark_full_load_refresh_state(
                    cfg.pipeline_run_id,
                    "failed",
                    # A table job releases its own targets, never another's.
                    targets=table_job.physical if table_job is not None else None,
                    error_message=(
                        "Full-load worker exited before target reached READY"
                    ),
                )
            except Exception as state_exc:  # noqa: BLE001 — preserve root error
                context.log.error(
                    f"Failed to release full-load target state: {state_exc}"
                )
        await client.aclose()


async def _deliver_post_run(context: OpExecutionContext, cfg: IngestPipelineConfig) -> None:
    """Hook for deliveries after a run that loaded data; never fails the run.

    The batch platform publishes no lineage or quality log to other systems
    (no OpenMetadata, no GOVDB quality table); sync flags are written by
    their own worker task from the run's metadata. Kept as the one place a
    future delivery would go, called on every finished load.
    """
    return None


# ─── Op wrapper (sync) ────────────────────────────────────────────────────


@op(
    name="ingest_pipeline",
    ins={"start": In(Nothing)},
)
def ingest_pipeline(
    context: OpExecutionContext, config: IngestPipelineConfig
) -> dict[str, Any]:
    """Sync wrapper — Dagster ops execute trong sync executor mặc định.

    [M1a Source Readiness] `start` = Nothing-typed dep gate. Job graph wires
    `source_readiness_check_op()` output → `ingest_pipeline(start=...)` để
    ép thứ tự thực thi mà không cần đổi `IngestPipelineConfig` (callers cũ
    không phải thêm field). Khi không có readiness, op upstream tự
    fast-return ready=True.
    """
    from dagster import Failure

    from orchestration.assets._liveness import RunNoLongerOwned

    try:
        return asyncio.run(_run_all_waves(context, config))
    except RunNoLongerOwned as exc:
        # The run was closed under this worker (the sweeper, a cancel): nothing
        # was published, and its status is not this worker's to rewrite.
        context.log.error(str(exc))
        raise Failure(description=str(exc)) from None


async def _fail_if_still_open(
    context: OpExecutionContext,
    cfg: IngestPipelineConfig,
    exc: BaseException,
    started_ts: float,
) -> None:
    try:
        status = await db.run_still_open(cfg.pipeline_run_id)
        if status is None:
            return
        terminal = "canceled" if status == "canceling" else "failed"
        err_msg = (f"Lỗi nội bộ trước khi nạp xong: {type(exc).__name__}: {exc}")[
            :_ERR_MAX_LEN
        ]
        await db.mark_terminal(
            cfg.pipeline_run_id, status=terminal, rows_read=0, rows_written=0,
            rows_errored=0, bytes_read=0, bytes_written=0,
            error_message=err_msg, started_ts=started_ts,
        )
        await db.mark_table_runs_terminal(
            cfg.pipeline_run_id, status=terminal, total_rows_read=0,
            total_rows_written=0, started_ts=started_ts, error_message=err_msg,
        )
    except Exception as mark_exc:  # noqa: BLE001 — keep the original error
        context.log.error(f"Không đóng được run sau lỗi bất ngờ: {mark_exc}")


# Resends after a value did not fit, per wave. Every heal widens something the
# data measured, so a repeat means a different value.
_MAX_HEALS_PER_WAVE = 3


async def _run_all_waves(
    context: OpExecutionContext, cfg: IngestPipelineConfig
) -> dict[str, Any]:
    """Load the run, then write the sync flags of every table it had."""
    owned = True
    try:
        return await _load_all_waves(context, cfg)
    except BatchRunAlreadyActive:
        owned = False  # another process runs it, and writes its flags
        raise
    finally:
        if owned:
            # Every table of the run, the unstarted ones included, then wait
            # for the writes: the process ends with the run.
            _flag_sync(cfg.pipeline_run_id)
            await _flag_drain()


async def _load_all_waves(
    context: OpExecutionContext, cfg: IngestPipelineConfig
) -> dict[str, Any]:
    """Run each wave in turn, carrying the counters across them.

    The waves share one `started_ts` so the run's duration covers the whole
    load rather than restarting at each job. A wave that does not return
    normally has already marked the run terminal and raised, so there is no
    "continue past a failure" path here by construction.
    """
    waves = list(cfg.seatunnel_waves) or [cfg.seatunnel_config]
    started_ts = time.time()
    if int(getattr(cfg, "table_job_reader_budget", 0) or 0) > 0 and len(waves) > 1:
        try:
            return await _run_table_jobs(context, cfg, waves, started_ts=started_ts)
        except BatchRunAlreadyActive:
            raise
        except BaseException as exc:
            # Every expected failure has already closed the run (see below).
            await _fail_if_still_open(context, cfg, exc, started_ts)
            raise
    totals = {
        "rows_read": 0, "rows_written": 0, "rows_errored": 0,
        "bytes_read": 0, "bytes_written": 0,
    }
    result: dict[str, Any] = {}
    carried: dict[str, dict[str, Any]] = {}
    # Cast corrections the numeric guard makes on wave 0, applied to every
    # later wave: the guard measures all of the run's tables once.
    guard_patches: list[tuple[str, tuple, tuple]] = []
    # Checked columns re-typed after a value did not fit. Each is keyed to
    # one table's check, so applying them to every wave touches only it.
    numeric_patches: list[tuple] = []
    full_load_targets = {
        t.upper() for t in (getattr(cfg, "full_load_targets", None) or [])
    }
    try:
        for index, hocon in enumerate(waves):
            # Never start a wave for a run that is no longer open — canceled
            # or finalized by an earlier wave's failure path.
            if index > 0:
                try:
                    state = await db.run_still_open(cfg.pipeline_run_id)
                except Exception:  # noqa: BLE001 — cannot tell: carry on
                    state = "running"
                if state in (None, "canceling"):
                    context.log.warning(
                        f"Run không còn mở — không gửi đợt {index + 1}/{len(waves)}"
                    )
                    raise RunCanceledByUser("run đã đóng trước đợt kế tiếp")
            # A refused wave can be sent again only if its targets are this
            # run's own full-load drafts: they are emptied before the resend,
            # so rows the refused attempt managed to write do not double.
            sinks = _gate.wave_sink_tables(hocon) or []
            resendable = bool(sinks) and all(t.upper() in full_load_targets for t in sinks)
            refusals = 0
            numeric_resends = 0
            while True:
                try:
                    result = await _run_ingest(
                        context, cfg,
                        wave_hocon=_with_numeric_patches(hocon, numeric_patches),
                        wave_index=index,
                        total_waves=len(waves),
                        started_ts=started_ts,
                        carried_table_metrics=carried,
                        guard_patches=guard_patches,
                        resubmission=refusals > 0 or numeric_resends > 0,
                        resend_note=(
                            "gửi lại với kiểu số đã đo lại" if numeric_resends
                            else "gửi lại sau khi nguồn từ chối session"
                        ),
                        session_retry_allowed=(
                            resendable
                            and refusals < settings.BATCH_SOURCE_SESSION_REFUSAL_RETRIES
                        ),
                        # Each heal widens what the data measured, so a loop
                        # is bounded; the resend forks fresh WAP branches.
                        numeric_heal_allowed=numeric_resends < _MAX_HEALS_PER_WAVE,
                    )
                    break
                except WaveNumericHealed as healed:
                    numeric_resends += 1
                    numeric_patches.extend(healed.patches)
                    context.log.warning(
                        f"Đợt {index + 1}/{len(waves)}: {str(healed)[:600]} — gửi lại đợt"
                    )
                    # The stopped read's diagnosis is not the run's failure.
                    await db.merge_run_metadata(
                        cfg.pipeline_run_id,
                        {
                            f"numeric_heal_wave_{index + 1}": str(healed)[:1000],
                            "failure": None,
                        },
                    )
                except WaveRefusedBySource as refused:
                    refusals += 1
                    context.log.warning(
                        f"Đợt {index + 1}/{len(waves)}: nguồn từ chối session "
                        f"({str(refused)[:160]}) — đợi nguồn rảnh rồi gửi lại "
                        f"(lần {refusals}/{settings.BATCH_SOURCE_SESSION_REFUSAL_RETRIES})"
                    )
                    await db.merge_run_metadata(
                        cfg.pipeline_run_id,
                        {f"source_refusals_wave_{index + 1}": refusals},
                    )
                    await db.truncate_full_load_targets(cfg.pipeline_id, targets=sinks)
                    # The gate before the resend waits on sources with a known
                    # quota; this pause covers the ones without.
                    for _ in range(4):
                        await db.update_heartbeat(cfg.pipeline_run_id)
                        await asyncio.sleep(15)
            if index < len(waves) - 1:
                carried = _merge_table_metrics(
                    carried, result.pop("wave_table_metrics", {}) or {}
                )
                for key in totals:
                    totals[key] += int(result.get(key) or 0)
    except BatchRunAlreadyActive:
        # Another delivery owns this run; it is not ours to finalize.
        raise
    except BaseException as exc:
        # Every expected failure has already finalized the run. An unexpected
        # one (a query against a missing relation, a driver crash before the
        # first submit) would otherwise leave it `running` with a heartbeat
        # nobody renews: the sweeper closes it 10–20 minutes later and the
        # freshness reconciler starts another run that dies the same way.
        await _fail_if_still_open(context, cfg, exc, started_ts)
        raise
    if len(waves) > 1:
        context.log.info(
            f"{len(waves)} đợt hoàn tất: written={result.get('rows_written')} "
            f"(các đợt trước cộng {totals['rows_written']})"
        )
    return result


# ─── One job per table ──────────────────────────────────────────────────────

_RUN_TOTAL_KEYS = ("rows_read", "rows_written", "rows_errored", "bytes_read", "bytes_written")


# Sync-flag writes of this process, chained so they land in the order the
# events happened: each rebuilds its rows from the records as they stand when
# it starts, so a table's "started" write can never overtake its "finished".
_flag_chain: Optional[asyncio.Task] = None


def _flag_sync(run_id: str, tables: Optional[list[str]] = None) -> None:
    """Write the sync flags of these tables (all of the run's when None), in order."""
    global _flag_chain
    previous = _flag_chain
    loop = asyncio.get_running_loop()
    if previous is not None and previous.get_loop() is not loop:
        previous = None  # left by an earlier event loop

    async def _write() -> None:
        if previous is not None:
            try:
                await previous
            except BaseException:  # noqa: BLE001 — one write never blocks the next
                pass
        await _sync_flag.sync_runs([run_id], tables)

    _flag_chain = asyncio.ensure_future(_write())


async def _flag_drain(timeout: float = 120.0) -> None:
    """Let the pending flag writes finish before the run's process ends."""
    if (
        _flag_chain is not None and not _flag_chain.done()
        and _flag_chain.get_loop() is asyncio.get_running_loop()
    ):
        try:
            await asyncio.wait_for(asyncio.shield(_flag_chain), timeout=timeout)
        except BaseException:  # noqa: BLE001 — the worker re-syncs recent runs
            pass


class _TableJobContext:
    """What one table job of an independent run shares with the run."""

    def __init__(
        self,
        *,
        index: int,
        physical: list[str],
        watermark_lock: asyncio.Lock,
        report_progress: Callable[[dict[str, int]], Awaitable[None]],
    ) -> None:
        self.index = index
        # Sink tables as the job writes them.
        self.physical = physical
        # The names its table runs are recorded under.
        self.tables = [_gate.base_table_name(t) for t in physical]
        # Cursor commits one job at a time: `update_watermark` reads and
        # rewrites the pipeline's whole `last_sync_state`.
        self.watermark_lock = watermark_lock
        self.report_progress = report_progress


async def _finish_failed_table_job(
    context: OpExecutionContext,
    cfg: IngestPipelineConfig,
    job: _TableJobContext,
    *,
    status: str,
    error: str,
    started_ts: float,
    seatunnel_job_id: Optional[str] = None,
    iceberg_fanout_targets: Optional[list[tuple[str, str]]] = None,
) -> None:
    """Close a failed or canceled table job's own tables; the run goes on.

    They take the job's status — a job that stopped did not read them to the
    end, whatever a live refresh marked — and keep serving the previous load:
    their staging branches are dropped, a fan-out table this run created is
    emptied. Never raises: the caller reports the failure.
    """
    try:
        await db.close_table_runs(
            cfg.pipeline_run_id, job.tables,
            status=status, error_message=error, started_ts=started_ts,
        )
    except Exception as exc:  # noqa: BLE001 — closed again at the end of the run
        context.log.error(f"Không đóng được bảng {', '.join(job.tables)}: {exc}")
    if settings.USE_ICEBERG_SINK:
        try:
            await wap.abandon_staged(
                cfg.pipeline_run_id, error[:300],
                status="canceled" if status == "canceled" else "failed",
                only_tables=job.tables,
            )
        except Exception as exc:  # noqa: BLE001 — the healer settles them
            context.log.error(f"Chưa bỏ được nhánh tạm của {', '.join(job.tables)}: {exc}")
    cleanup_err = await _cleanup_incomplete_full_load_targets(
        context, cfg, iceberg_fanout_targets=iceberg_fanout_targets or [],
    )
    context.log.error(
        f"Bảng {', '.join(job.tables)} {'đã huỷ' if status == 'canceled' else 'lỗi'}"
        + (f" (SeaTunnel job {seatunnel_job_id})" if seatunnel_job_id else "")
        + f": {error[:600]}" + (f" {cleanup_err}" if cleanup_err else "")
    )


async def _publish_table_job(
    context: OpExecutionContext,
    cfg: IngestPipelineConfig,
    job: _TableJobContext,
    *,
    seatunnel_job_id: Optional[str],
    last_metrics: dict[str, int],
    table_metrics: dict[str, dict[str, Any]],
    started_ts: float,
    sinks: list[str],
) -> None:
    """Publish a finished table job's tables: the table is done when its job is.

    The same gates as at the end of a run, for these tables only: judged from
    what Iceberg holds (`finalize_table_runs` scoped to them), their staging
    branches verified and published, the cursor committed for what landed.
    A table that fails a gate is closed failed with the reason; nothing here
    touches another job's tables. Raises `TableJobFailed` when the job's
    tables could not be judged or published at all.
    """
    label = ", ".join(job.tables)
    scope = {t.casefold(): table_metrics.get(t.casefold(), {}) for t in sinks}
    try:
        await db.finalize_table_runs(
            cfg.pipeline_run_id,
            seatunnel_job_id=seatunnel_job_id,
            raw_terminal_status="success",
            error_message=None,
            total_rows_read=int(last_metrics.get("rows_read") or 0),
            total_rows_written=int(last_metrics.get("rows_written") or 0),
            started_ts=started_ts,
            table_metrics=table_metrics,
            scope_metrics=scope,
        )
        if settings.USE_ICEBERG_SINK:
            result = await wap.publish_staged(
                cfg.pipeline_run_id, table_metrics, only_tables=list(scope),
            )
            if result["failures"]:
                # The refused tables were closed failed by the publish.
                context.log.error(
                    "Không publish được — "
                    + "; ".join(f"{t}: {m}" for t, m in result["failures"].items())[:1200]
                )
            if result["published"]:
                context.log.info(f"Đã publish {', '.join(result['published'])}")
    except Exception as exc:  # noqa: BLE001 — serving tables stay as they were
        message = f"Nạp xong nhưng bước kiểm/publish lỗi: {str(exc)[:700]}"
        await _finish_failed_table_job(
            context, cfg, job, status="failed", error=message,
            started_ts=started_ts, seatunnel_job_id=seatunnel_job_id,
        )
        raise TableJobFailed(message) from exc
    try:
        async with job.watermark_lock:
            await db.update_watermark(
                cfg.pipeline_id,
                int(last_metrics.get("rows_written") or 0),
                run_id=cfg.pipeline_run_id,
                only_sink_tables=job.tables,
            )
    except Exception as exc:  # noqa: BLE001
        # The data is published but its cursor is not: fail the table so the
        # next run replays the same range instead of skipping past it.
        message = f"Dữ liệu đã nạp nhưng không chốt được watermark: {str(exc)[:500]}"
        context.log.error(f"{label}: {message}")
        await db.close_table_runs(
            cfg.pipeline_run_id, job.tables, status="failed",
            error_message=message, started_ts=started_ts,
        )
        raise TableJobFailed(message) from exc
    try:
        stamped = await db.stamp_last_success(
            cfg.pipeline_run_id, only_sink_tables=job.tables
        )
        if stamped:
            context.log.info(f"Bảng {label} xong và đã phục vụ dữ liệu mới")
    except Exception as exc:  # noqa: BLE001 — freshness display only
        context.log.warning(f"stamp_last_success {label}: {exc}")


async def _run_table_job(
    context: OpExecutionContext,
    cfg: IngestPipelineConfig,
    hocon: str,
    *,
    index: int,
    total: int,
    started_ts: float,
    guard_patches: list[tuple[str, tuple, tuple]],
    full_load_targets: set[str],
    job: _TableJobContext,
) -> dict[str, Any]:
    """Run one table job, sending it again after a refused session or a healed type."""
    sinks = _gate.wave_sink_tables(hocon) or []
    resendable = bool(sinks) and all(t.upper() in full_load_targets for t in sinks)
    numeric_patches: list[tuple] = []
    refusals = 0
    numeric_resends = 0
    while True:
        try:
            return await _run_ingest(
                context, cfg,
                wave_hocon=_with_numeric_patches(hocon, numeric_patches),
                wave_index=index,
                total_waves=total,
                started_ts=started_ts,
                guard_patches=guard_patches,
                resubmission=refusals > 0 or numeric_resends > 0,
                resend_note=(
                    "gửi lại với kiểu số đã đo lại" if numeric_resends
                    else "gửi lại sau khi nguồn từ chối session"
                ),
                session_retry_allowed=(
                    resendable
                    and refusals < settings.BATCH_SOURCE_SESSION_REFUSAL_RETRIES
                ),
                numeric_heal_allowed=numeric_resends < _MAX_HEALS_PER_WAVE,
                table_job=job,
            )
        except WaveNumericHealed as healed:
            numeric_resends += 1
            numeric_patches.extend(healed.patches)
            context.log.warning(f"Bảng {', '.join(job.tables)}: {str(healed)[:600]} — gửi lại")
            await db.merge_run_metadata(
                cfg.pipeline_run_id,
                {f"numeric_heal_table_job_{index + 1}": str(healed)[:1000]},
            )
        except WaveRefusedBySource as refused:
            refusals += 1
            context.log.warning(
                f"Bảng {', '.join(job.tables)}: nguồn từ chối session "
                f"({str(refused)[:160]}) — đợi nguồn rảnh rồi gửi lại "
                f"(lần {refusals}/{settings.BATCH_SOURCE_SESSION_REFUSAL_RETRIES})"
            )
            await db.merge_run_metadata(
                cfg.pipeline_run_id, {f"source_refusals_table_job_{index + 1}": refusals},
            )
            await db.truncate_full_load_targets(cfg.pipeline_id, targets=sinks)
            for _ in range(4):
                await db.update_heartbeat(cfg.pipeline_run_id)
                await asyncio.sleep(15)


async def _run_table_jobs(
    context: OpExecutionContext,
    cfg: IngestPipelineConfig,
    waves: list[str],
    *,
    started_ts: float,
) -> dict[str, Any]:
    """Load each table as a job of its own, side by side, each done when it is.

    The run's one-time setup runs first. Then table jobs start in the
    operator's order while the source has readers to spare
    (`table_job_reader_budget`, at most `BATCH_TABLE_JOBS_MAX_PARALLEL` jobs),
    and each is published the moment it finishes. A failed table fails
    alone; the run ends `partial_success` when others landed — the way dbt
    runs models and AWS DMS loads tables. A cancel stops every job and starts
    no more.
    """
    guard_patches: list[tuple[str, tuple, tuple]] = []
    await _run_ingest(
        context, cfg,
        wave_hocon=waves[0], wave_index=0, total_waves=len(waves),
        started_ts=started_ts, guard_patches=guard_patches, setup_only=True,
    )
    budget = max(1, int(cfg.table_job_reader_budget or 1))
    max_parallel = max(1, int(settings.BATCH_TABLE_JOBS_MAX_PARALLEL))
    full_load_targets = {t.upper() for t in (cfg.full_load_targets or [])}
    try:
        await db.merge_run_metadata(cfg.pipeline_run_id, {
            "table_jobs": {"reader_budget": budget, "tables": len(waves), "max_parallel": max_parallel},
        })
    except Exception as exc:  # noqa: BLE001 — display only
        context.log.warning(f"Không ghi được chế độ mỗi bảng một job: {exc}")
    context.log.info(
        f"{len(waves)} bảng, mỗi bảng một job: tối đa {max_parallel} job cùng lúc, "
        f"{budget} luồng đọc nguồn"
    )
    admission = asyncio.Condition()
    watermark_lock = asyncio.Lock()
    canceled = asyncio.Event()
    state = {"in_use": 0, "running": 0, "next": 0}
    progress: dict[int, dict[str, int]] = {}
    outcomes: dict[int, str] = {}
    errors: dict[int, str] = {}

    async def report(index: int, metrics: dict[str, int]) -> None:
        progress[index] = dict(metrics)
        totals = {k: sum(int(m.get(k) or 0) for m in progress.values()) for k in _RUN_TOTAL_KEYS}
        await db.update_progress(cfg.pipeline_run_id, **totals)

    async def one(index: int, hocon: str) -> None:
        need = min(budget, max(1, int(_gate.wave_session_need(hocon) or 1)))

        def admitted() -> bool:
            if canceled.is_set():
                return True
            if state["next"] != index:
                return False
            # A table needing more than the whole budget still runs, alone.
            return state["running"] < max_parallel and (
                state["in_use"] + need <= budget or state["running"] == 0
            )

        async with admission:
            await admission.wait_for(admitted)
            if not canceled.is_set():
                try:
                    open_state = await db.run_still_open(cfg.pipeline_run_id)
                except Exception:  # noqa: BLE001 — cannot tell: carry on
                    open_state = "running"
                if open_state in (None, "canceling"):
                    canceled.set()
            state["next"] += 1
            if canceled.is_set():
                outcomes[index] = "canceled"
                admission.notify_all()
                return
            state["in_use"] += need
            state["running"] += 1
            admission.notify_all()
        job = _TableJobContext(
            index=index,
            physical=_gate.wave_sink_tables(hocon) or [],
            watermark_lock=watermark_lock,
            report_progress=lambda metrics: report(index, metrics),
        )
        try:
            result = await _run_table_job(
                context, cfg, hocon, index=index, total=len(waves),
                started_ts=started_ts, guard_patches=guard_patches,
                full_load_targets=full_load_targets, job=job,
            )
            # The job's own final counters, for the run's source-side totals.
            progress[index] = {k: int(result.get(k) or 0) for k in _RUN_TOTAL_KEYS}
            outcomes[index] = "success"
        except TableJobFailed as exc:
            outcomes[index] = "failed"
            errors[index] = str(exc)
        except RunCanceledByUser:
            outcomes[index] = "canceled"
            canceled.set()
        except Exception as exc:  # noqa: BLE001 — one table's surprise, not the run's
            outcomes[index] = "failed"
            errors[index] = f"Lỗi nội bộ: {type(exc).__name__}: {str(exc)[:600]}"
            await _finish_failed_table_job(
                context, cfg, job, status="failed", error=errors[index], started_ts=started_ts,
            )
        finally:
            async with admission:
                state["in_use"] -= need
                state["running"] -= 1
                admission.notify_all()
            # Done, failed or canceled: the flag says so now, not at the end
            # of the run — a transform may wait on this table only.
            _flag_sync(cfg.pipeline_run_id, job.tables)

    try:
        async with asyncio.TaskGroup() as group:
            for index, hocon in enumerate(waves):
                group.create_task(one(index, hocon))
    except BaseExceptionGroup as grouped:
        # Only what `one` does not handle gets here (the run taken from this
        # worker, a crash); the other jobs were cancelled with it.
        raise grouped.exceptions[0] from None
    job_totals = {k: sum(int(m.get(k) or 0) for m in progress.values()) for k in _RUN_TOTAL_KEYS}
    return await _finish_table_jobs_run(
        context, cfg, outcomes, errors, started_ts, canceled=canceled.is_set(),
        job_totals=job_totals,
    )


async def _finish_table_jobs_run(
    context: OpExecutionContext,
    cfg: IngestPipelineConfig,
    outcomes: dict[int, str],
    errors: dict[int, str],
    started_ts: float,
    *,
    canceled: bool,
    job_totals: Optional[dict[str, int]] = None,
) -> dict[str, Any]:
    """Close the run from its tables once every table job has ended.

    Sink-side totals come from the table runs; source-side ones (rows and
    bytes read, which SeaTunnel does not attribute per table) are the sum of
    the jobs' own counters.
    """
    run_id = cfg.pipeline_run_id
    await db.close_unstarted_table_runs(
        run_id,
        "canceled" if canceled else "failed",
        "Run đã huỷ trước khi tới lượt bảng này" if canceled else "Bảng chưa được chạy",
    )
    if canceled:
        status = "canceled"
    else:
        status = await db.aggregate_table_run_status(run_id)
    totals = await db.terminal_metrics_from_table_runs(
        run_id, dict(job_totals or {k: 0 for k in _RUN_TOTAL_KEYS}),
    )
    if status == "canceled":
        error: Optional[str] = "Canceled by user"
    elif status == "failed":
        error = ("; ".join(errors[i] for i in sorted(errors)) or "Không bảng nào nạp xong")[:_ERR_MAX_LEN]
    else:
        # Per-table errors live on the table runs; a run-level message would
        # read as "the pipeline failed" when most tables landed.
        error = None
    await db.mark_terminal(run_id, status=status, error_message=error, started_ts=started_ts, **totals)
    done = sum(1 for o in outcomes.values() if o == "success")
    context.log.info(
        f"Mỗi bảng một job: {done}/{len(outcomes)} bảng xong, run {status} "
        f"(read={totals.get('rows_read')}, written={totals.get('rows_written')})"
    )
    if status in ("success", "partial_success"):
        await _deliver_post_run(context, cfg)
    if status == "failed":
        raise RuntimeError(error)
    if status == "canceled":
        raise RunCanceledByUser(error)
    return {"seatunnel_job_id": None, **totals}
