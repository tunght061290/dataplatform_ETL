"""Reconciliation execution service — I1 v1.1 + per-table rules (mig 061)
+ comparison modes (mig 063).

Runs source vs dest comparison(s) for a pipeline and writes one row per
rule into `reconciliation_log`. Called by:
- `reconciliation_trigger_sensor` (event-driven after ingest succeeds,
  with grace delay for late-arriving rows)
- `cdc_reconciliation_schedule_sensor` (T+1 cadence for CDC)
- UI "Run now" endpoint (manual, sets flag_scheduled=False)

Per-table rules (migration 061)
-------------------------------
Each enabled row in `pipeline_reconciliation_rules` produces ONE
`reconciliation_log` row. `mode='auto'` means the service derives SQL
from `pipeline_tables.sync_mode` + `watermark_column` (see
`recon_auto_sql.py`). `mode='custom'` means the rule stores explicit
user-authored SQL — still COUNT-only (sets comparison_mode='count' at
fan-out time).

Comparison modes (migration 063)
--------------------------------
`comparison_mode` selects WHAT we compare:
- 'count'             → COUNT(*) (legacy behaviour)
- 'checksum'          → COUNT(*) + 60-bit md5-aggregate over chosen cols
- 'sampled_checksum'  → same as checksum, predicate-sampled by `sample_percent`

For checksum modes the source SQL is `SELECT COUNT(*), SUM(hash)` — i.e.
TWO columns. Counters and checksum land in separate `reconciliation_log`
fields; classifier `_classify_full` requires BOTH to agree → MATCH.

Failure model
-------------
Per the I1 roadmap, NEVER bubble exceptions out of `run_reconciliation`.
We always write a log row per rule, even on ERROR.
"""
from __future__ import annotations

import asyncio
import time
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Iterable, Optional

import structlog
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import decrypt_password
from app.models.connection import Connection
from app.models.pipeline import Pipeline
from app.models.pipeline_reconciliation_rule import PipelineReconciliationRule
from app.models.pipeline_run import PipelineRun
from app.models.pipeline_table import PipelineTable, PipelineTableRun
from app.models.catalog import SourceTableCache
from app.models.reconciliation_log import ReconciliationLog
from app.repositories.recon_rule_repository import ReconRuleRepository
from app.services.recon_auto_sql import (
    derive_checksum_dest_sql,
    derive_checksum_sql,
    derive_condition,
    derive_sampled_checksum_dest_sql,
    derive_sampled_checksum_sql,
    derive_source_sql,
    validate_checksum_dialect,
)
from app.services.reconciliation_validator import (
    bind_ngay,
    validate_count_condition,
    validate_count_source_sql,
)

logger = structlog.get_logger(__name__)

QUERY_TIMEOUT_SEC = 60


class TransportEvidenceUnavailable(RuntimeError):
    """A load can succeed while its old terminal counters are unavailable."""


def _run_table_contract(pipeline_run, pt) -> dict:
    metadata = getattr(pipeline_run, "run_metadata", None)
    if not isinstance(metadata, dict) or "config_snapshot" not in metadata:
        return {}
    snapshot = metadata["config_snapshot"]
    if not isinstance(snapshot, dict) or not isinstance(snapshot.get("tables"), list):
        raise RuntimeError("Bản cấu hình đã lưu của lượt nạp không hợp lệ")
    table_id = getattr(pt, "id", None)
    tables = [table for table in snapshot["tables"] if isinstance(table, dict) and (
        str(table.get("id")) == str(table_id) if table_id is not None
        else table.get("sink_table") == pt.sink_table
    )]
    if len(tables) != 1 or tables[0].get("sink_table") != pt.sink_table:
        raise RuntimeError("Bảng đích hiện tại khác bản cấu hình đã lưu của lượt nạp")
    return tables[0]


def _run_ingest_window(pipeline_run, pt) -> dict:
    """Read the saved scope without substituting today's configuration."""
    metadata = getattr(pipeline_run, "run_metadata", None)
    if metadata is None:
        metadata = {}
    if not isinstance(metadata, dict):
        raise RuntimeError("Thông tin lượt chạy không hợp lệ")
    windows = metadata.get("ingest_windows", {})
    if not isinstance(windows, dict):
        raise RuntimeError("Thông tin phạm vi nạp đã lưu không hợp lệ")
    window = windows.get(pt.sink_table, {})
    if not isinstance(window, dict):
        raise RuntimeError("Phạm vi nạp của bảng không hợp lệ")
    return window


def _published_sync_mode(pipeline_run, pt, pipeline=None):
    window = _run_ingest_window(pipeline_run, pt)
    mode = window.get("mode")
    if mode == "source_set":
        kind = window.get("kind")
        if kind not in ("snapshot", "periodic"):
            raise RuntimeError("Loại phạm vi source set đã lưu không hợp lệ")
        return "full_load" if kind == "snapshot" else "incremental"
    if mode is not None:
        if mode not in ("incremental", "full_load"):
            raise RuntimeError("Chế độ nạp đã lưu không hợp lệ")
        return mode
    # Earlier runs saved bounds but no mode. Those bounds still describe an
    # incremental load even when the current table has since been edited.
    if "lo" in window or "hi" in window:
        return "incremental"
    contract = _run_table_contract(pipeline_run, pt)
    if contract.get("sync_mode") in ("incremental", "full_load"):
        return contract["sync_mode"]
    # Today's mode cannot prove that an older run replaced the whole table.
    if pipeline_run is not None:
        return None
    return getattr(pt, "sync_mode", None) or getattr(pipeline, "sync_mode", None)


def _run_reconciliation_evidence(pipeline_run, pt, ngay) -> dict[str, Any]:
    """Keep failures attributable to the same run as successful checks."""
    evidence: dict[str, Any] = {"business_date": ngay, "content_checksum": False}
    if pipeline_run is not None:
        evidence["pipeline_run_id"] = str(pipeline_run.id)
    if pt is not None:
        evidence["sink_table"] = pt.sink_table
        metadata = getattr(pipeline_run, "run_metadata", None)
        windows = metadata.get("ingest_windows") if isinstance(metadata, dict) else None
        window = windows.get(pt.sink_table) if isinstance(windows, dict) else None
        if isinstance(window, dict):
            evidence["ingest_window"] = {
                key: window[key] for key in (
                    "mode", "kind", "watermark_column", "lo", "hi", "values",
                    "lower_inclusive", "upper_inclusive",
                ) if key in window
            }
    return evidence


def _coerce_count_response(value: Any, label: str) -> int:
    """Accept an exact COUNT, never invent zero from an absent measurement.

    Keep this separate from checksum SUM parsing: SUM may legitimately be
    NULL for an empty table, whereas COUNT must return one nonnegative integer.
    """
    if type(value) is int:
        count = value
    elif isinstance(value, Decimal) and value.is_finite() and value == value.to_integral_value():
        count = int(value)
    elif isinstance(value, str) and value.isascii() and value.isdecimal():
        count = int(value)
    else:
        raise RuntimeError(f"{label}: COUNT phải trả số nguyên không âm hợp lệ")
    if count < 0:
        raise RuntimeError(f"{label}: COUNT phải trả số nguyên không âm hợp lệ")
    return count



def _published_window_condition(pipeline_run, pt):
    """Use the run's saved column and exact scope, including sparse periods."""
    window = _run_ingest_window(pipeline_run, pt)
    if _published_sync_mode(pipeline_run, pt) != "incremental":
        return None
    import re
    # Legacy windows did not store the column. Never fall back when an
    # explicitly saved column is invalid or blank.
    contract = _run_table_contract(pipeline_run, pt)
    column = window.get("watermark_column", contract.get(
        "watermark_column", getattr(pt, "watermark_column", None),
    )) or ""
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_$#]*", column):
        raise RuntimeError("Cột dùng để kiểm tra phạm vi nạp không hợp lệ")

    def literal(value):
        if isinstance(value, bool) or value is None:
            raise RuntimeError("Giới hạn phạm vi nạp không hợp lệ")
        value = str(value)
        if re.fullmatch(r"-?\d+(?:\.\d+)?", value):
            return value
        # Only ISO dates/timestamps are valid nonnumeric window bounds.
        if not re.fullmatch(r"[0-9T: .Z+\-]+", value):
            raise RuntimeError("Biên kỳ đối soát không hợp lệ")
        datetime.fromisoformat(value.replace("Z", "+00:00"))
        return "'" + value + "'"

    if window.get("mode") == "source_set":
        values = window.get("values")
        if not isinstance(values, list) or not values:
            raise RuntimeError("Thiếu danh sách ngày/tháng đã nạp của source set")
        literals = []
        for value in values:
            checked = literal(value)
            # Source-set period columns are strings (e.g. MMYYYY='052026').
            # Preserve leading zeroes rather than invoking numeric coercion.
            literals.append(f"'{value}'" if isinstance(value, str) else checked)
        return f"`{column}` IN ({', '.join(literals)})"
    if window.get("lo") is None or window.get("hi") is None:
        return None
    lower = window.get("lower_inclusive", False)
    upper = window.get("upper_inclusive", True)
    if type(lower) is not bool or type(upper) is not bool:
        raise RuntimeError("Kiểu giới hạn phạm vi nạp không hợp lệ")
    lo_op, hi_op = (">=" if lower else ">"), ("<=" if upper else "<")
    hi = window["hi"]
    if window.get("hi_exclusive") is not None:
        # Whole days of a DATE/TIMESTAMP column: counted up to the next 00:00,
        # the bound the run read and deleted with.
        hi_op, hi = "<", window["hi_exclusive"]
    return f"`{column}` {lo_op} {literal(window['lo'])} AND `{column}` {hi_op} {literal(hi)}"



def reconciliation_table_display_name(
    pipeline: Pipeline,
    pt: PipelineTable | None,
    stored_table_name: str | None = None,
) -> str:
    """Return the business/source table label shown in reconciliation logs.

    `sink_table` is an Iceberg implementation name and often includes the
    connection slug (`bi_...`, `ccbs_...`). Displaying it as `system.sink`
    made the grid show misleading values like `BI.bi_ocdm_stage_...`.
    Reconciliation is an operator-facing check, so the durable log label
    should be the source table identity whenever we still have it.
    """
    source_schema = pt.source_schema if pt is not None else pipeline.source_schema
    source_table = pt.source_table if pt is not None else pipeline.source_table
    if source_table:
        if (
            pt is None
            and stored_table_name
            and stored_table_name != pipeline.sink_table
        ):
            return stored_table_name
        return f"{source_schema}.{source_table}" if source_schema else source_table
    sink_table = pt.sink_table if pt is not None else pipeline.sink_table
    return stored_table_name or sink_table or ""


# ─────────────────────────────────────────────────────────────────────
#  Result struct for source/dest scans — count + optional checksum.
# ─────────────────────────────────────────────────────────────────────

class _Probe:
    """Outcome of a single source or dest scan.

    `checksum` is None on count-only mode; a stringified bigint when
    checksum modes are active. Stored as string in the log column so a
    future hash-width change (e.g. 128-bit) doesn't break the schema.
    """
    __slots__ = ("count", "checksum")

    def __init__(self, count: int, checksum: Optional[int] = None) -> None:
        self.count = count
        self.checksum = checksum


async def run_reconciliation(
    session: AsyncSession,
    pipeline: Pipeline,
    *,
    ngay: str,
    pipeline_run: Optional[PipelineRun] = None,
    flag_scheduled: bool = False,
    flag_backfill: bool = False,
) -> list[ReconciliationLog]:
    """Execute reconciliation for one pipeline + one logical day."""
    if not pipeline.reconciliation_enabled:
        row = await _write_log(
            session, pipeline, None, None,
            ngay=ngay,
            status="ERROR",
            err="reconciliation_enabled=False",
            src=None, dest=None, rendered_src=None,
            rendered_cond=None,
            comparison_mode=None, sample_percent=None,
            flag_scheduled=flag_scheduled, flag_backfill=flag_backfill,
            duration_ms=0,
            evidence=_run_reconciliation_evidence(pipeline_run, None, ngay),
        )
        return [row]

    rules = await ReconRuleRepository(session).list_enabled_by_pipeline(
        pipeline.id
    )

    if not rules:
        if pipeline.pipeline_type == "batch" and flag_scheduled:
            row = await _write_log(
                session, pipeline, None, None,
                ngay=ngay,
                status="ERROR",
                err=(
                    "Batch reconciliation cần rule theo từng bảng; hệ thống "
                    "không tự chạy legacy COUNT(*) trên DB nguồn."
                ),
                src=None, dest=None, rendered_src=None,
                rendered_cond=None, comparison_mode="count",
                sample_percent=None, flag_scheduled=True,
                flag_backfill=flag_backfill, duration_ms=0,
                evidence=_run_reconciliation_evidence(pipeline_run, None, ngay),
            )
            return [row]
        row = await _run_legacy_single(
            session, pipeline, ngay=ngay,
            pipeline_run=pipeline_run,
            flag_scheduled=flag_scheduled, flag_backfill=flag_backfill,
        )
        return [row]

    # A scheduled readiness subset publishes only its selected tables. Other
    # tables may still be waiting for their own source flags. Reconcile the
    # successful publications recorded by this run, including partial runs;
    # never probe waiting or failed tables through another table's success.
    if pipeline.pipeline_type == "batch" and pipeline_run is not None:
        table_results = (await session.execute(
            select(PipelineTableRun.pipeline_table_id, PipelineTableRun.status)
            .where(PipelineTableRun.run_id == pipeline_run.id)
        )).all()
        if table_results:
            published = {table_id for table_id, status in table_results
                         if status == "success" and table_id is not None}
            rules = [rule for rule in rules if rule.pipeline_table_id in published]

    out: list[ReconciliationLog] = []
    for rule in rules:
        pt = await session.get(PipelineTable, rule.pipeline_table_id)
        if pt is None:
            row = await _write_log(
                session, pipeline, rule, None,
                ngay=ngay,
                status="ERROR",
                err="pipeline_table không tồn tại (rule orphan?)",
                src=None, dest=None,
                rendered_src=None, rendered_cond=None,
                comparison_mode=rule.comparison_mode,
                sample_percent=rule.sample_percent,
                flag_scheduled=flag_scheduled, flag_backfill=flag_backfill,
                duration_ms=0,
                evidence=_run_reconciliation_evidence(pipeline_run, None, ngay),
            )
            out.append(row)
            continue
        row = await _run_one_rule(
            session, pipeline, pt, rule,
            ngay=ngay,
            pipeline_run=pipeline_run,
            flag_scheduled=flag_scheduled,
            flag_backfill=flag_backfill,
        )
        out.append(row)
    return out



async def _run_one_rule(
    session: AsyncSession,
    pipeline: Pipeline,
    pt: PipelineTable,
    rule: PipelineReconciliationRule,
    *,
    ngay: str,
    pipeline_run: Optional[PipelineRun],
    flag_scheduled: bool,
    flag_backfill: bool,
) -> ReconciliationLog:
    """Execute one rule and persist its log row. Never raises."""
    started = time.monotonic()
    src: Optional[_Probe] = None
    dest: Optional[_Probe] = None
    err: str | None = None
    rendered_src: str | None = None
    rendered_cond: str | None = None
    status = "ERROR"
    mode = rule.comparison_mode or "count"
    sample_pct = rule.sample_percent if mode == "sampled_checksum" else None
    evidence = _run_reconciliation_evidence(pipeline_run, pt, ngay)
    result_mode = mode

    try:
        _run_table_contract(pipeline_run, pt)
        metadata = getattr(pipeline_run, "run_metadata", None)
        snapshot = metadata.get("config_snapshot") if isinstance(metadata, dict) else None
        if isinstance(snapshot, dict):
            for field in ("sink_database", "sink_schema"):
                if field in snapshot and snapshot[field] != getattr(pipeline, field, None):
                    raise RuntimeError("Đích nạp hiện tại khác bản cấu hình đã lưu của lượt nạp")
        refresh_state = await _target_refresh_state(session, pt)
        if refresh_state not in (None, "ready"):
            raise RuntimeError(
                f"Bảng đích {pt.sink_table} đang ở trạng thái "
                f"{refresh_state!r}; không đối soát dữ liệu chưa publish xong"
            )

        transport = _transport_probe_for_run(pipeline_run, pt)
        if (
            pipeline.pipeline_type == "batch"
            and rule.mode == "auto"
            and mode == "count"
            and transport is not None
        ):
            src = _Probe(transport[0])
            dest = _Probe(transport[1])
            rendered_cond = "/* SeaTunnel terminal sink write count */ 1=1"
            protocol = "transport_count"
            result_mode = protocol
            evidence.update(
                measurement=protocol, source_read=transport[0],
                sink_written=transport[1], target_count=None,
            )
            published = (
                await _publish_time_target_count(session, pipeline_run, pt)
                if src.count == dest.count else None
            )
            if published is not None:
                # The run's own count of the serving data, taken when it was
                # published. A COUNT now would also see rows other systems
                # wrote afterwards, or a later run's reload of the same range,
                # and report them as this load's mismatch (30/10/2026: 74 rows
                # added to REPORT_THUCHIENCHITIEU by another writer after 08:15).
                count, origin = published
                protocol = "publish_time_target_count"
                rendered_cond = f"/* {origin} */"
                result_mode = protocol
                evidence.update(measurement=protocol, target_count=count, target_count_origin=origin)
                dest = _Probe(count)
            elif src.count == dest.count:
                condition = _published_window_condition(pipeline_run, pt)
                saved_mode = _published_sync_mode(pipeline_run, pt, pipeline)
                if condition is not None:
                    protocol = "published_window_count"
                elif saved_mode == "full_load":
                    condition = "1=1"
                    protocol = "published_target_count"
                else:
                    raise TransportEvidenceUnavailable(
                        "Đã có số dòng đọc/ghi nhưng thiếu phạm vi nạp đã lưu; "
                        "chưa kiểm tra được số dòng trong bảng đích của lượt này."
                    )
                # Equal engine counters alone cannot verify the serving data.
                # Query exactly the saved range (or the whole full-load table).
                rendered_cond = condition
                result_mode = protocol
                evidence.update(measurement=protocol, target_condition=condition)
                dest = None
                dest = await asyncio.wait_for(
                    _probe_dest(pipeline, pt, condition, "count", None, None),
                    timeout=QUERY_TIMEOUT_SEC,
                )
                evidence["target_count"] = dest.count
            rendered_src = "/* SeaTunnel DAG-attributed source count; no source query */"
            status = _classify_full(pipeline, rule, src, dest, mode)
            duration_ms = int((time.monotonic() - started) * 1000)
            return await _write_log(
                session, pipeline, rule, pt,
                ngay=ngay, status=status, err=None,
                src=src, dest=dest,
                rendered_src=rendered_src, rendered_cond=rendered_cond,
                comparison_mode=protocol,
                evidence=evidence,
                sample_percent=None,
                flag_scheduled=flag_scheduled,
                flag_backfill=flag_backfill,
                duration_ms=duration_ms,
            )

        if (
            pipeline.pipeline_type == "batch"
            and flag_scheduled
            and mode in ("checksum", "sampled_checksum")
        ):
            raise RuntimeError(
                f"Không tự chạy {mode} trên DB nguồn sau batch. "
                "Dùng transport count cho lịch tự động; checksum chỉ chạy "
                "thủ công trong cửa sổ bảo trì đã được DBA phê duyệt."
            )

        if (
            pipeline.pipeline_type == "batch"
            and pipeline_run is not None
            and rule.mode == "auto"
            and mode == "count"
        ):
            raise TransportEvidenceUnavailable(
                "Chưa có bằng chứng counter nguồn/đích theo bảng cho run này; "
                "không dùng ngày hiện tại để đếm thay kỳ của run. "
                "không suy ra job nạp lỗi. Cần đối soát độc lập đúng kỳ; "
                "không chạy lại bảng chỉ để khôi phục counter đã hết hạn."
            )

        if (
            isinstance(snapshot, dict)
            and "source_connection_id" in snapshot
            and str(snapshot["source_connection_id"]) != str(pipeline.source_connection_id)
        ):
            raise RuntimeError("Kết nối nguồn hiện tại khác bản cấu hình đã lưu của lượt nạp")
        conn = await session.get(Connection, pipeline.source_connection_id)
        if conn is None:
            raise RuntimeError("source connection không tồn tại")

        # Resolve SQL pair (source / dest-side-cond) per mode.
        cols = _resolve_checksum_cols(rule.checksum_columns, pt)
        source_sql, cond_sql = _render_sql_pair(
            pipeline, pt, rule, conn.db_type, mode, sample_pct, cols
        )

        validate_count_source_sql(source_sql)
        validate_count_condition(cond_sql)

        rendered_src = bind_ngay(source_sql, ngay)
        rendered_cond = bind_ngay(cond_sql, ngay)

        # `multi` switch tells the driver to fetch 2 columns (count, checksum)
        # for checksum modes vs a single bigint for count-only.
        wants_checksum = mode in ("checksum", "sampled_checksum")
        src = await asyncio.wait_for(
            _probe_source(conn, rendered_src, wants_checksum=wants_checksum),
            timeout=QUERY_TIMEOUT_SEC,
        )
        dest = await asyncio.wait_for(
            _probe_dest(pipeline, pt, rendered_cond, mode, sample_pct, cols),
            timeout=QUERY_TIMEOUT_SEC,
        )
        status = _classify_full(pipeline, rule, src, dest, mode)
        evidence.update(
            measurement="independent_query", target_condition=rendered_cond,
            content_checksum=wants_checksum,
        )
    except asyncio.TimeoutError:
        err = f"timeout sau {QUERY_TIMEOUT_SEC}s"
    except Exception as e:  # noqa: BLE001 — log all, never bubble
        err = f"{type(e).__name__}: {e}"
        logger.warning(
            "reconciliation_rule_failed",
            pipeline_id=str(getattr(pipeline, "id", "unknown")),
            rule_id=str(getattr(rule, "id", "unknown")),
            error=err,
        )

    duration_ms = int((time.monotonic() - started) * 1000)
    return await _write_log(
        session, pipeline, rule, pt,
        ngay=ngay,
        status=status, err=err,
        src=src, dest=dest,
        rendered_src=rendered_src, rendered_cond=rendered_cond,
        comparison_mode=result_mode,
        sample_percent=sample_pct,
        flag_scheduled=flag_scheduled, flag_backfill=flag_backfill,
        duration_ms=duration_ms,
        evidence=evidence,
    )




async def _transport_probe_for_table_job(pipeline_run, pt, *, job_id=None) -> Optional[tuple[int, int]]:
    """Read terminal, DAG-attributed counters for the published table and job.

    Iceberg table jobs do not use the SingleStore transport-metadata writer.
    Read the job's terminal counters, never infer them from rows in the sink.
    The job id comes from the successful table-run, or single-table job metadata.
    Missing/expired counters and ambiguous source/sink attribution stay unverified.
    """
    if pipeline_run is None or not isinstance(pipeline_run.run_metadata, dict):
        return None
    matches = [value for key, value in pipeline_run.run_metadata.items()
               if key.startswith("table_job_") and isinstance(value, dict)
               and value.get("tables") == [pt.sink_table]]
    if job_id is None:
        if len(matches) != 1 or not matches[0].get("seatunnel_job_id"):
            return None
        job_id = matches[0]["seatunnel_job_id"]
    from app.integrations.seatunnel_client import SeaTunnelClient
    async with SeaTunnelClient() as client:
        info = await client.get_job_info(job_id)
    if info.get("status") not in ("FINISHED", "SUCCEEDED", "SUCCESS"):
        return None
    metrics = (info.get("table_metrics") or {}).get(pt.sink_table.casefold()) or {}
    if not (metrics.get("source_attributed") and metrics.get("sink_attributed")):
        return None
    try:
        source, sink = int(metrics["rows_read"]), int(metrics["rows_written"])
    except (KeyError, TypeError, ValueError):
        return None
    return (source, sink) if source >= 0 and sink >= 0 else None


def _transport_probe_for_run(
    pipeline_run: Optional[PipelineRun], pt: PipelineTable,
) -> Optional[tuple[int, int]]:
    """Return trusted per-table SeaTunnel counts captured at terminal."""
    if pipeline_run is None or not isinstance(pipeline_run.run_metadata, dict):
        return None
    all_metrics = pipeline_run.run_metadata.get("transport_reconciliation")
    if not isinstance(all_metrics, dict):
        return None
    metric = all_metrics.get(pt.sink_table)
    if not isinstance(metric, dict):
        return None
    if metric.get("status") != "success":
        return None
    if metric.get("source_attributed") is not True or metric.get("sink_attributed") is not True:
        return None

    def count(value):
        # JSON counters must be exact nonnegative integers. int() would silently
        # truncate a fraction, accept booleans and allow negative evidence.
        if type(value) is int:
            return value if value >= 0 else None
        if isinstance(value, str) and value.isascii() and value.isdecimal():
            return int(value)
        return None

    source_count, sink_count = count(metric.get("source_count")), count(metric.get("sink_count"))
    if source_count is None or sink_count is None:
        return None
    return source_count, sink_count



async def _publish_time_target_count(
    session: AsyncSession, pipeline_run: Optional[PipelineRun], pt: PipelineTable,
) -> Optional[tuple[int, str]]:
    """Rows the run itself counted in the serving data when it published.

    A full load validates its candidate table right before the swap; a range
    publish records the rows it inserted for the range in the same
    transaction. Either is the target count at load time. None when the run
    left no such record (the caller then counts the target as before).
    """
    if pipeline_run is None:
        return None
    if session is not None and getattr(pipeline_run, "id", None) is not None:
        validated = await session.scalar(
            text(
                "SELECT validated_rows FROM batch_publish_intents "
                "WHERE run_id = :run AND (pipeline_table_id = :pt OR base_table = :sink) "
                "AND phase IN ('published', 'resolved') AND validated_rows IS NOT NULL "
                "ORDER BY updated_at DESC LIMIT 1"
            ),
            {"run": pipeline_run.id, "pt": getattr(pt, "id", None), "sink": pt.sink_table},
        )
        if type(validated) is int and validated >= 0:
            return validated, "batch_publish_intents.validated_rows"
    metadata = pipeline_run.run_metadata if isinstance(pipeline_run.run_metadata, dict) else {}
    inserted = [
        result["published"][name].get("inserted")
        for key, result in sorted(metadata.items())
        if key.startswith("range_replace_result") and isinstance(result, dict)
        and isinstance(result.get("published"), dict)
        for name in result["published"]
        if name.casefold() == pt.sink_table.casefold() and isinstance(result["published"][name], dict)
    ]
    if len(inserted) == 1 and type(inserted[0]) is int and inserted[0] >= 0:
        return inserted[0], "range_replace_result.inserted"
    return None


async def _target_refresh_state(
    session: AsyncSession, pt: PipelineTable,
) -> Optional[str]:
    version = int(pt.sink_version or 1)
    physical = pt.sink_table if version <= 1 else f"{pt.sink_table}_v{version}"
    return await session.scalar(
        text(
            "SELECT state FROM batch_table_refresh_states "
            "WHERE target_table=:target"
        ),
        {"target": physical},
    )


async def _is_small_source_table(
    session: AsyncSession, pipeline: Pipeline, pt: PipelineTable,
) -> bool:
    """Gate independent target COUNT to predictable, cheap full-loads."""
    estimate = await session.scalar(
        select(SourceTableCache.row_count_est).where(
            SourceTableCache.connection_id == pipeline.source_connection_id,
            SourceTableCache.schema_name == (pt.source_schema or ""),
            SourceTableCache.table_name == pt.source_table,
        )
    )
    return estimate is not None and 0 <= int(estimate) <= 1_000_000


def _resolve_checksum_cols(
    raw: Any, pt: PipelineTable
) -> Optional[list[str]]:
    """Normalise JSONB column override into a list[str] or None."""
    if raw is None:
        return None
    if isinstance(raw, list):
        cols = [str(c) for c in raw if c]
        return cols or None
    # Unexpected shape (CHECK rejects, but be defensive on legacy data)
    return None


def _render_sql_pair(
    pipeline: Pipeline,
    pt: PipelineTable,
    rule: PipelineReconciliationRule,
    src_db_type: str,
    mode: str,
    sample_pct: Optional[Decimal],
    cols: Optional[list[str]],
) -> tuple[str, str]:
    """Return (source_sql_template, dest_cond_or_select).

    For 'count' the second element is a WHERE suffix (legacy contract:
    executor wraps `SELECT COUNT(*) FROM dest WHERE <cond>`).
    For 'checksum'/'sampled_checksum' the second element is ALSO a
    WHERE suffix — `_probe_dest` builds the final dest SELECT itself
    because the column-list needs to live alongside the COUNT/SUM call.
    """
    # ── custom-mode is COUNT only by design (operator wrote SQL) ─────
    if rule.mode == "custom":
        if not (rule.count_source_sql and rule.count_condition):
            raise RuntimeError(
                "rule mode='custom' missing count_source_sql/count_condition"
            )
        return rule.count_source_sql, rule.count_condition

    # ── auto-derived per comparison_mode ─────────────────────────────
    if mode == "count":
        return derive_source_sql(pt, src_db_type), derive_condition(pt)

    if mode == "checksum":
        validate_checksum_dialect(mode, src_db_type)
        src = derive_checksum_sql(pt, src_db_type, cols)
        # Dest WHERE clause is identical to the count mode's WHERE — the
        # COUNT(*),SUM(hash) wrapper is added in _probe_dest.
        return src, derive_condition(pt)

    if mode == "sampled_checksum":
        if sample_pct is None:
            raise RuntimeError(
                "sampled_checksum thiếu sample_percent (CHECK lẽ ra đã chặn)"
            )
        validate_checksum_dialect(mode, src_db_type)
        src = derive_sampled_checksum_sql(pt, sample_pct, src_db_type, cols)
        return src, derive_condition(pt)

    raise RuntimeError(f"comparison_mode không hỗ trợ: {mode!r}")


async def _run_legacy_single(
    session: AsyncSession,
    pipeline: Pipeline,
    *,
    ngay: str,
    pipeline_run: Optional[PipelineRun] = None,
    flag_scheduled: bool,
    flag_backfill: bool,
) -> ReconciliationLog:
    """Pre-061 single-comparison path. Always count-only."""
    started = time.monotonic()
    src: Optional[_Probe] = None
    dest: Optional[_Probe] = None
    err: str | None = None
    rendered_src: str | None = None
    rendered_cond: str | None = None
    status = "ERROR"

    try:
        if not (pipeline.count_source_sql and pipeline.count_condition):
            err = "count_source_sql/count_condition chưa cấu hình"
        else:
            validate_count_source_sql(pipeline.count_source_sql)
            validate_count_condition(pipeline.count_condition)
            rendered_src = bind_ngay(pipeline.count_source_sql, ngay)
            rendered_cond = bind_ngay(pipeline.count_condition, ngay)

            conn = await session.get(Connection, pipeline.source_connection_id)
            if conn is None:
                err = "source connection không tồn tại"
            else:
                src = await asyncio.wait_for(
                    _probe_source(conn, rendered_src, wants_checksum=False),
                    timeout=QUERY_TIMEOUT_SEC,
                )
                dest = await asyncio.wait_for(
                    _probe_dest(pipeline, None, rendered_cond, "count", None, None),
                    timeout=QUERY_TIMEOUT_SEC,
                )
                status = _classify_full(pipeline, None, src, dest, "count")
    except asyncio.TimeoutError:
        err = f"timeout sau {QUERY_TIMEOUT_SEC}s"
    except Exception as e:  # noqa: BLE001
        err = f"{type(e).__name__}: {e}"
        logger.warning(
            "reconciliation_legacy_failed",
            pipeline_id=str(pipeline.id),
            error=err,
        )

    duration_ms = int((time.monotonic() - started) * 1000)
    return await _write_log(
        session, pipeline, None, None,
        ngay=ngay,
        status=status, err=err,
        src=src, dest=dest,
        rendered_src=rendered_src,
        rendered_cond=rendered_cond,
        comparison_mode="count", sample_percent=None,
        flag_scheduled=flag_scheduled, flag_backfill=flag_backfill,
        duration_ms=duration_ms,
        evidence=_run_reconciliation_evidence(pipeline_run, None, ngay),
    )



async def _write_log(
    session: AsyncSession,
    pipeline: Pipeline,
    rule: PipelineReconciliationRule | None,
    pt: PipelineTable | None,
    *,
    ngay: str,
    status: str,
    err: str | None,
    src: Optional[_Probe],
    dest: Optional[_Probe],
    rendered_src: str | None,
    rendered_cond: str | None,
    comparison_mode: Optional[str],
    sample_percent: Optional[Decimal],
    flag_scheduled: bool,
    flag_backfill: bool,
    duration_ms: int,
    evidence: Optional[dict[str, Any]] = None,
) -> ReconciliationLog:
    """Persist one reconciliation_log row + fan out alert for non-MATCH."""
    log_time = datetime.now(timezone.utc)
    src_count = src.count if src is not None else None
    dest_count = dest.count if dest is not None else None
    diff = (
        src_count - dest_count
        if (src_count is not None and dest_count is not None)
        else None
    )
    system_name = "unknown"
    if pipeline.source_connection_id:
        conn = await session.get(Connection, pipeline.source_connection_id)
        if conn is not None:
            system_name = conn.name

    table_name = reconciliation_table_display_name(pipeline, pt)

    row = ReconciliationLog(
        log_time=log_time,
        pipeline_id=pipeline.id,
        pipeline_table_id=pt.id if pt is not None else None,
        system_name=system_name,
        table_name=table_name,
        sql_query=rendered_src,
        count_condition=rendered_cond,
        count_source=src_count,
        count_dest=dest_count,
        diff_count=diff,
        status=status,
        error_message=err,
        flag_scheduled=flag_scheduled,
        flag_backfill=flag_backfill,
        duration_ms=duration_ms,
        comparison_mode=comparison_mode,
        sample_percent=sample_percent,
        evidence=evidence,
        source_checksum=(
            str(src.checksum) if (src is not None and src.checksum is not None) else None
        ),
        dest_checksum=(
            str(dest.checksum) if (dest is not None and dest.checksum is not None) else None
        ),
    )
    session.add(row)
    await session.flush()
    await session.refresh(row)

    if status in ("UNMATCH", "ERROR"):
        await _emit_recon_alert(session, pipeline, row)

    return row


async def _emit_recon_alert(
    session: AsyncSession, pipeline: Pipeline, row: ReconciliationLog
) -> None:
    """Dispatch NotificationEvent + audit row for UNMATCH / ERROR."""
    from app.modules.audit.schemas import CreateAuditLog
    from app.modules.audit.service import AuditService
    from app.modules.notifications.schemas import NotificationEvent
    from app.modules.notifications.service import NotificationService

    event_type = (
        "RECONCILIATION_UNMATCH" if row.status == "UNMATCH" else "RECONCILIATION_ERROR"
    )
    severity = "warning" if row.status == "UNMATCH" else "error"
    src_display = "—" if row.count_source is None else str(row.count_source)
    dest_display = "—" if row.count_dest is None else str(row.count_dest)
    diff_display = "—" if row.diff_count is None else str(row.diff_count)
    mode_display = row.comparison_mode or "count"
    # Surface checksum mismatch in alert body so operator doesn't have to
    # cross-reference the log table to see why counts agree but status is
    # UNMATCH.
    checksum_blurb = ""
    if row.comparison_mode in ("checksum", "sampled_checksum"):
        if row.source_checksum != row.dest_checksum:
            checksum_blurb = (
                f" • Checksum chênh "
                f"(src={row.source_checksum}, dst={row.dest_checksum})"
            )

    if row.status == "UNMATCH":
        title = f"⚠️ Đối soát chênh lệch: {pipeline.name}"
        body = (
            f"Bảng {row.table_name} ({mode_display}): "
            f"nguồn={src_display}, đích={dest_display}, "
            f"chênh={diff_display} (ngày log {row.log_time:%Y-%m-%d %H:%M UTC})."
            f"{checksum_blurb}"
        )
    elif (row.error_message or "").startswith("TransportEvidenceUnavailable:"):
        severity = "warning"
        title = f"⚠️ Chưa kiểm tra được số dòng: {pipeline.name}"
        body = (f"Bảng {row.table_name}: thông tin đã lưu của lượt nạp "
                "chưa đủ để kiểm tra số dòng trong bảng đích. "
                "Xem chi tiết đối soát để biết thông tin còn thiếu.")
    else:
        title = f"🚫 Đối soát lỗi: {pipeline.name}"
        body = (
            f"Bảng {row.table_name}: không tính được count "
            f"({row.error_message or 'unknown'})."
        )

    event = NotificationEvent(
        event_type=event_type,
        severity=severity,  # type: ignore[arg-type]
        resource_type="pipeline",
        resource_id=str(pipeline.id),
        resource_name=pipeline.name,
        owner_user_id=pipeline.created_by,
        title=title,
        body=body,
        action_url=f"/pipelines/{pipeline.id}?tab=reconciliation",
        event_metadata={
            "pipeline_id": str(pipeline.id),
            "log_id": str(row.id),
            "log_time": row.log_time.isoformat(),
            "status": row.status,
            "count_source": row.count_source,
            "count_dest": row.count_dest,
            "diff_count": row.diff_count,
            "table_name": row.table_name,
            "error_message": row.error_message,
            "comparison_mode": row.comparison_mode,
            "sample_percent": (
                float(row.sample_percent) if row.sample_percent is not None else None
            ),
            "source_checksum": row.source_checksum,
            "dest_checksum": row.dest_checksum,
        },
    )
    try:
        await NotificationService(session).dispatch(event)
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "reconciliation_alert_dispatch_failed",
            pipeline_id=str(pipeline.id),
            error=str(exc),
        )

    try:
        await AuditService(session).log(
            CreateAuditLog(
                event_type=event_type,
                status="success" if row.status == "UNMATCH" else "failure",
                resource_type="pipeline",
                resource_id=str(pipeline.id),
                resource_name=pipeline.name,
                message=body,
                metadata={
                    "log_id": str(row.id),
                    "count_source": row.count_source,
                    "count_dest": row.count_dest,
                    "diff_count": row.diff_count,
                    "error_message": row.error_message,
                    "comparison_mode": row.comparison_mode,
                },
            )
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "reconciliation_audit_emit_failed",
            pipeline_id=str(pipeline.id),
            error=str(exc),
        )



def _classify_full(
    pipeline: Pipeline,
    rule: PipelineReconciliationRule | None,
    src: _Probe,
    dest: _Probe,
    mode: str,
) -> str:
    """MATCH / UNMATCH classifier — count AND (when present) checksum.

    For 'checksum' / 'sampled_checksum' modes BOTH count and checksum
    must agree → MATCH. Mismatch on either axis → UNMATCH. This is
    deliberately strict; checksum diverging while counts agree means
    silent corruption and the operator MUST be alerted.
    """
    # Count axis first.
    counts_match = src.count == dest.count
    if not counts_match and pipeline.pipeline_type == "cdc":
        # A live stream counted at two moments differs by the events in flight,
        # so a small gap is not evidence of loss. Nor is it evidence of a match:
        # this used to return MATCH for anything within the tolerance, and the
        # tolerance — stored in a `*_seconds` column but compared against a row
        # difference — defaulted to 300 rows, which on a 2,000-row table let
        # 15% of it go missing under a green "Khớp". Within tolerance is now
        # OBSERVED: not alarmed, not vouched for. Only equal counts MATCH; the
        # quiet-window content reconciliation is what proves a CDC target.
        tol = (
            (rule.tolerance_seconds if rule is not None else None)
            or pipeline.cdc_tolerance_seconds
            or 0
        )
        if abs(src.count - dest.count) <= tol:
            return "OBSERVED"
    if not counts_match:
        return "UNMATCH"

    # Checksum axis — only when both sides reported one.
    if mode in ("checksum", "sampled_checksum"):
        if src.checksum != dest.checksum:
            return "UNMATCH"

    return "MATCH"


# Back-compat shim — some callers import classify_status directly.
def classify_status(
    pipeline: Pipeline,
    rule: PipelineReconciliationRule | None,
    src: int,
    dest: int,
) -> str:
    """Legacy 2-int signature wrapped onto the new classifier."""
    return _classify_full(
        pipeline, rule, _Probe(src), _Probe(dest), "count"
    )


# ─────────────────────────────────────────────────────────────────────
#  Source / dest probes
# ─────────────────────────────────────────────────────────────────────

def _row_cell(row: Any, index: int, label: str) -> Any:
    """Read a positional value from tuple/list/Record/dict-like rows."""
    if row is None:
        return None
    if isinstance(row, dict):
        values = list(row.values())
        return values[index] if index < len(values) else None
    try:
        return row[index]
    except (IndexError, KeyError, TypeError):
        values_fn = getattr(row, "values", None)
        if callable(values_fn):
            values = list(values_fn())
            return values[index] if index < len(values) else None
        raise RuntimeError(f"{label}: không đọc được cột thứ {index + 1}")


def _coerce_probe_int(value: Any, label: str) -> int:
    """Convert driver/query-layer values into an int with a clear error."""
    if value is None:
        return 0
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return value
    if isinstance(value, Decimal):
        return int(value)
    if isinstance(value, float):
        return int(value)
    if isinstance(value, bytes):
        value = value.decode("utf-8", errors="replace")
    if isinstance(value, str):
        s = value.strip()
        if not s:
            return 0
        try:
            return int(Decimal(s.replace(",", "")))
        except Exception as exc:  # noqa: BLE001
            raise RuntimeError(f"{label} không phải số: {value!r}") from exc
    if isinstance(value, dict):
        for key in (
            "value",
            "data",
            "number",
            "count",
            "row_count",
            "checksum",
            "checksum_value",
            "COUNT(*)",
            "count(*)",
        ):
            if key in value:
                return _coerce_probe_int(value[key], label)
        if len(value) == 1:
            return _coerce_probe_int(next(iter(value.values())), label)
    if isinstance(value, (list, tuple)):
        if not value:
            return 0
        if len(value) == 1:
            return _coerce_probe_int(value[0], label)

    preview = repr(value)
    if len(preview) > 160:
        preview = preview[:157] + "..."
    raise RuntimeError(
        f"{label} không phải số: {type(value).__name__}={preview}"
    )


async def _probe_source(
    conn: Connection, sql: str, *, wants_checksum: bool
) -> _Probe:
    """Run `sql` on the source DB, return (count[, checksum]).

    When `wants_checksum=False` the SQL is the legacy single-column form
    and we return checksum=None. When True the SQL is `SELECT COUNT(*),
    SUM(hash)` and we read both columns.

    Supported source db_type: postgresql, mysql, oracle, sqlserver.
    """
    if conn.db_type == "oracle":
        return await _probe_source_oracle(conn, sql, wants_checksum=wants_checksum)
    if conn.db_type == "sqlserver":
        return await _probe_source_sqlserver(conn, sql, wants_checksum=wants_checksum)
    if conn.db_type not in ("postgresql", "mysql"):
        raise RuntimeError(
            f"Driver '{conn.db_type}' chưa hỗ trợ reconciliation."
        )
    password = decrypt_password(conn.encrypted_password, conn.password_iv)
    if conn.db_type == "postgresql":
        import asyncpg

        client = await asyncpg.connect(
            host=conn.host, port=conn.port, user=conn.username,
            password=password, database=conn.database_name,
            ssl="require" if conn.ssl_enabled else False,
        )
        try:
            if wants_checksum:
                row = await client.fetchrow(sql)
                if row is None:
                    return _Probe(0, 0)
                return _Probe(
                    _coerce_probe_int(_row_cell(row, 0, "source count"), "source count"),
                    _coerce_probe_int(
                        _row_cell(row, 1, "source checksum"), "source checksum"
                    ),
                )
            val = await client.fetchval(sql)
            return _Probe(_coerce_probe_int(val, "source count"))
        finally:
            await client.close()

    import aiomysql

    ssl_ctx: Any = None
    if conn.ssl_enabled:
        import ssl as ssl_lib

        ssl_ctx = ssl_lib.create_default_context()
    client = await aiomysql.connect(
        host=conn.host, port=conn.port, user=conn.username,
        password=password, db=conn.database_name,
        ssl=ssl_ctx, autocommit=True,
    )
    try:
        async with client.cursor() as cur:
            await cur.execute(sql)
            row = await cur.fetchone()
            if not row:
                return _Probe(0, 0 if wants_checksum else None)
            if wants_checksum:
                return _Probe(
                    _coerce_probe_int(_row_cell(row, 0, "source count"), "source count"),
                    _coerce_probe_int(
                        _row_cell(row, 1, "source checksum"), "source checksum"
                    ),
                )
            return _Probe(
                _coerce_probe_int(_row_cell(row, 0, "source count"), "source count")
            )
    finally:
        client.close()


async def _load_sink_pks_async(
    sink_schema: str, sink_table: str,
) -> list[str]:
    """Async wrapper quanh PyIceberg PK loader. Trả [] (không None) khi bảng
    không có identifier fields hoặc catalog lỗi — caller dùng fallback path.

    Cached in-process per-call qua `lru_cache` trên catalog singleton — không
    cần TTL nội vì PK schema rất hiếm đổi (chỉ khi rebuild bảng), và lookup
    chỉ chạy mỗi lần user nhấn "Test ngay" hoặc recon sensor fire (T+1).
    """
    from app.integrations.iceberg_client import get_table_identifier_field_names
    try:
        pks = await asyncio.to_thread(
            get_table_identifier_field_names, sink_schema, sink_table,
        )
    except Exception:  # noqa: BLE001 — never break recon on PK lookup
        return []
    return pks or []


async def _load_sink_total_records_async(
    sink_schema: str, sink_table: str,
) -> int | None:
    """Đọc applied row count cho full-table count qua PyIceberg
    `snapshot.summary['total-records']` — bypass SR cache hoàn toàn.

    Đây là số FE health-check + tab Bảng đang dùng (golden reference).
    Iceberg V2 SeaTunnel writer commit snapshot với total-records ĐÃ trừ
    equality-delete → khớp với số consumer thấy khi SELECT có apply delete.

    Trả None khi bảng chưa tồn tại / không có snapshot / catalog lỗi —
    caller fallback sang SR GROUP-BY-PK query.
    """
    from app.integrations.iceberg_client import get_table_row_and_size
    try:
        rows, _ = await asyncio.to_thread(
            get_table_row_and_size, sink_schema, sink_table,
        )
    except Exception:  # noqa: BLE001
        return None
    return rows


async def _probe_dest(
    pipeline: Pipeline,
    pt: PipelineTable | None,
    rendered_cond: str,
    mode: str,
    sample_pct: Optional[Decimal],
    cols: Optional[list[str]],
) -> _Probe:
    """Run the dest-side SELECT against StarRocks.

    For 'count' we wrap the bound condition with the legacy
    `SELECT COUNT(*) FROM <fqn> WHERE <cond>` form. For checksum modes
    we let `recon_auto_sql` render `SELECT COUNT(*), SUM(hash) FROM <fqn>
    WHERE …` so the WHERE clause includes both the sample predicate AND
    the day window (already baked into the derive_* helpers).

    `rendered_cond` is the day-window WHERE suffix (or `1=1` for
    full_load). For checksum modes it's used only as the post-sample day-
    window predicate; the sampling predicate is regenerated here because
    it must match the source-side bucket arithmetic exactly.
    """
    import re

    ident = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
    if pt is not None and int(getattr(pt, "sink_version", None) or 1) != 1:
        raise TransportEvidenceUnavailable(
            "Chưa xác định được bảng đang phục vụ của phiên bản SR này; "
            "không dùng bảng base hoặc bảng candidate để xác nhận thay."
        )
    sink_table = pt.sink_table if pt is not None else pipeline.sink_table
    for part in (pipeline.sink_database, pipeline.sink_schema, sink_table):
        if not part or not ident.match(part):
            raise RuntimeError(
                f"sink identifier không hợp lệ: {part!r}"
            )
    # SR reads the Iceberg namespace; sink_database remains a logical label.
    fqn = f"iceberg_catalog.{pipeline.sink_schema}.{sink_table}"

    if mode == "count":
        # Force the existing PK aggregation path around the SR Iceberg COUNT
        # fast-path regression, while preserving duplicates in every group.
        # Snapshot totals and a count of distinct keys do not measure the
        # complete row multiplicity visible to consumers.
        pks = await _load_sink_pks_async(pipeline.sink_schema, sink_table)
        if pks:
            if any(not isinstance(pk, str) or not ident.fullmatch(pk) for pk in pks):
                raise RuntimeError("Cột khóa đích không hợp lệ để kiểm tra số dòng")
            columns = ", ".join(f"`{pk}`" for pk in pks)
            sql = (
                "SELECT COALESCE(SUM(recon_rows), 0) FROM ("
                f"SELECT COUNT(*) AS recon_rows FROM {fqn} "
                f"WHERE {rendered_cond} GROUP BY {columns}) counted_groups"
            )
        else:
            sql = f"SELECT COUNT(*) FROM {fqn} WHERE {rendered_cond}"
        return _Probe(await _exec_starrocks_one_int(sql))

    if pt is None:
        # Defensive — checksum modes require pt (auto fan-out always
        # supplies one); legacy single-comparison path is count-only.
        raise RuntimeError("checksum mode yêu cầu pipeline_table_id")

    if mode == "checksum":
        sql = derive_checksum_dest_sql(pt, fqn, cols)
        return await _exec_starrocks_count_checksum(sql)

    if mode == "sampled_checksum":
        if sample_pct is None:
            raise RuntimeError("sampled_checksum thiếu sample_percent")
        sql = derive_sampled_checksum_dest_sql(pt, fqn, sample_pct, cols)
        return await _exec_starrocks_count_checksum(sql)

    raise RuntimeError(f"comparison_mode không hỗ trợ: {mode!r}")



async def _exec_starrocks_one_int(sql: str) -> int:
    from app.services.query_executor import execute_select

    _cols, _types, rows, _dur = await execute_select(
        sql, timeout_seconds=QUERY_TIMEOUT_SEC, roles=["admin"]
    )
    if not isinstance(rows, (list, tuple)) or len(rows) != 1:
        raise RuntimeError("dest count: COUNT phải trả đúng một dòng kết quả")
    first = rows[0]
    return _coerce_count_response(_row_cell(first, 0, "dest count"), "dest count")



async def _exec_starrocks_count_checksum(sql: str) -> _Probe:
    """Execute a `SELECT COUNT(*), SUM(hash)` on StarRocks. Returns _Probe."""
    from app.services.query_executor import execute_select

    _cols, _types, rows, _dur = await execute_select(
        sql, timeout_seconds=QUERY_TIMEOUT_SEC, roles=["admin"]
    )
    if not rows:
        return _Probe(0, 0)
    first = rows[0]
    return _Probe(
        _coerce_probe_int(_row_cell(first, 0, "dest count"), "dest count"),
        _coerce_probe_int(_row_cell(first, 1, "dest checksum"), "dest checksum"),
    )


# ─────────────────────────────────────────────────────────────────────
#  Oracle & SQL Server probe helpers (sync drivers run in executor)
# ─────────────────────────────────────────────────────────────────────

async def _probe_source_oracle(
    conn: Connection, sql: str, *, wants_checksum: bool
) -> _Probe:
    """Execute `sql` on an Oracle source. Strategy:

    1. python-oracledb với THICK mode (Instant Client 19 — phủ 11.2 → 23c).
       Thin mode chặn cứng <12.1 (DPY-3010); thick mode tự nó cũng có thể
       ORA-28547 khi server quá cũ với IC19.
    2. Nếu (1) báo lỗi "phiên bản không tương thích" → fallback JDBC thin
       (giống DBeaver/SQL Developer) qua subprocess JVM. ojdbc8 nối được
       11.x → 23ai. Lỗi auth/service/quyền KHÔNG fallback (vô ích đổi driver).

    Oracle dialect differences handled in recon_auto_sql (TRUNC, interval).
    """
    import asyncio
    import oracledb

    from app.core.oracle_client import ensure_thick_mode

    password = decrypt_password(conn.encrypted_password, conn.password_iv)

    def _run() -> tuple:
        ensure_thick_mode()  # Oracle ≤11g cần thick mode (Instant Client)
        c = oracledb.connect(
            user=conn.username,
            password=password,
            host=conn.host,
            port=conn.port,
            service_name=conn.database_name,
        )
        try:
            # asyncio.wait_for cannot stop a Python executor thread. Enforce
            # the timeout inside Oracle as well so a timed-out COUNT does not
            # continue consuming the source DB invisibly in the background.
            c.call_timeout = QUERY_TIMEOUT_SEC * 1000
            cur = c.cursor()
            try:
                cur.execute(sql)
                return cur.fetchone()
            finally:
                cur.close()
        finally:
            c.close()

    try:
        row = await asyncio.get_running_loop().run_in_executor(None, _run)
    except Exception as e:  # noqa: BLE001
        # Lỗi do client KHÔNG hỗ trợ version server → fallback JDBC thin.
        from app.core.oracle_jdbc import is_version_incompatible, jdbc_oracle_op

        if not is_version_incompatible(str(e)):
            raise RuntimeError(f"Oracle probe lỗi: {e}") from e
        res = await jdbc_oracle_op(
            "query_multi",
            {
                "host": conn.host,
                "port": conn.port,
                "service": conn.database_name,
                "user": conn.username,
                "password": password,
                "queries": [{"key": "probe", "sql": sql}],
                "timeout": int(QUERY_TIMEOUT_SEC),
            },
            timeout=max(int(QUERY_TIMEOUT_SEC) + 10, 25),
        )
        item = (res.get("results") or {}).get("probe") or {}
        if item.get("error"):
            raise RuntimeError(f"Oracle probe lỗi (JDBC fallback): {item['error']}")
        rows = item.get("rows") or []
        row = tuple(rows[0]) if rows else None

    if row is None:
        return _Probe(0, 0 if wants_checksum else None)
    if wants_checksum:
        return _Probe(
            _coerce_probe_int(_row_cell(row, 0, "source count"), "source count"),
            _coerce_probe_int(
                _row_cell(row, 1, "source checksum"), "source checksum"
            ),
        )
    return _Probe(
        _coerce_probe_int(_row_cell(row, 0, "source count"), "source count")
    )


async def _probe_source_sqlserver(
    conn: Connection, sql: str, *, wants_checksum: bool
) -> _Probe:
    """Execute `sql` on a SQL Server source via pymssql (sync in executor).

    This used pyodbc, which is not installed in the API image — the connection
    test, the catalog crawler and drift detection all use pymssql — so every
    reconciliation of a SQL Server source failed with "pyodbc chưa được cài
    đặt" before it reached the database.
    """
    import asyncio

    password = decrypt_password(conn.encrypted_password, conn.password_iv)

    def _run() -> tuple:
        try:
            import pymssql  # noqa: PLC0415

            c = pymssql.connect(
                server=conn.host,
                port=conn.port,
                user=conn.username,
                password=password,
                database=conn.database_name or "master",
                login_timeout=QUERY_TIMEOUT_SEC,
                timeout=QUERY_TIMEOUT_SEC,
            )
            try:
                cur = c.cursor()
                try:
                    cur.execute(sql)
                    return cur.fetchone()
                finally:
                    cur.close()
            finally:
                c.close()
        except Exception as e:
            raise RuntimeError(f"SQL Server probe lỗi: {e}") from e

    loop = asyncio.get_running_loop()
    row = await loop.run_in_executor(None, _run)
    if row is None:
        return _Probe(0, 0 if wants_checksum else None)
    if wants_checksum:
        return _Probe(
            _coerce_probe_int(_row_cell(row, 0, "source count"), "source count"),
            _coerce_probe_int(
                _row_cell(row, 1, "source checksum"), "source checksum"
            ),
        )
    return _Probe(
        _coerce_probe_int(_row_cell(row, 0, "source count"), "source count")
    )


# Legacy public wrappers — preserve old import surface for tests / callers
# outside this module that may not have migrated to the _Probe contract.
async def count_source_db(conn: Connection, sql: str) -> int:
    """Legacy single-int source count. Use _probe_source for new code."""
    p = await _probe_source(conn, sql, wants_checksum=False)
    return p.count


async def count_dest_lakehouse(
    pipeline: Pipeline,
    pt: PipelineTable | None,
    rendered_cond: str,
) -> int:
    """Legacy single-int dest count. Use _probe_dest for new code."""
    p = await _probe_dest(pipeline, pt, rendered_cond, "count", None, None)
    return p.count
