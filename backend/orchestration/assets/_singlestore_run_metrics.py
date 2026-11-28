"""Per-table terminal metrics for the SingleStore batch sink.

SeaTunnel exposes exact counters under ``TableSink*`` maps.  This module
matches those counters to ``pipeline_table_runs`` and, for an interrupted
full-load, verifies the current target row count because JDBC can make rows
visible even while ``TableSinkCommittedCount`` is still zero.
"""
import asyncio
import json
import re
import time
from datetime import datetime, timezone
from typing import Any, Optional

import aiomysql
import asyncpg

from app.core.config import settings
from app.core.starrocks_dsn import parse_starrocks_dsn

_UNKNOWN_COLUMN_RE = re.compile(r"Unknown column ['\"`]([^'\"`]+)", re.I)
_SINK_HINT_RE = re.compile(r"sink:\s*(?:[\w$#]+\.)?([\w$#]+)", re.I)


def _json_value(value: Any) -> Any:
    if isinstance(value, str):
        try:
            return json.loads(value)
        except ValueError:
            return None
    return value


def _metric_for(
    row: asyncpg.Record,
    table_metrics: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    base = str(row["sink_table"])
    version = int(row["sink_version"] or 1)
    physical = base if version <= 1 else f"{base}_v{version}"
    metric = table_metrics.get(physical.casefold())
    if metric is None:
        metric = table_metrics.get(base.casefold())
    if metric is None:
        # A range replace (proposal 009) loads into `<base>__rr_<run8>`; the
        # counters SeaTunnel reports for that staging table are this table's.
        stem = base.casefold()[: 64 - len("__rr_") - 8]
        metric = next(
            (
                value
                for key, value in table_metrics.items()
                if key.startswith(f"{stem}__rr_") and len(key) == len(stem) + 13
            ),
            None,
        )
    if metric is None:
        metric = next(
            (
                value
                for value in table_metrics.values()
                if int(value.get("ordinal", -1)) == int(row["ordinal"])
            ),
            None,
        )
    return metric or {}


def _terminal_metric_for(
    row: asyncpg.Record,
    table_metrics: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """Return a terminal metric without regressing a completed table.

    Zeta evicts short-lived vertices before a long sibling table finishes.
    On cancel/failure the final REST sample can therefore contain only the
    long table.  A table already persisted as ``success`` is an immutable
    audit fact: never replace its counters with zero merely because its
    vertex is absent from the terminal sample.
    """
    metric = dict(_metric_for(row, table_metrics))
    if row["prior_status"] != "success":
        return metric

    metric["rows_read"] = max(
        int(metric.get("rows_read") or 0),
        int(row["prior_rows_read"] or 0),
    )
    metric["rows_written"] = max(
        int(metric.get("rows_written") or 0),
        int(row["prior_rows_written"] or 0),
    )
    metric["rows_committed"] = max(
        int(metric.get("rows_committed") or 0),
        int(row["prior_rows_written"] or 0),
    )
    metric["bytes_read"] = max(
        int(metric.get("bytes_read") or 0),
        int(row["prior_bytes_read"] or 0),
    )
    metric["bytes_written"] = max(
        int(metric.get("bytes_written") or 0),
        int(row["prior_bytes_written"] or 0),
    )
    return metric


def _is_complete(metric: dict[str, Any]) -> bool:
    """See `seatunnel_client.sink_metric_is_complete` for the writer rule."""
    from app.integrations.seatunnel_client import sink_metric_is_complete

    return sink_metric_is_complete(metric)


def classify_table_status(
    raw_status: str, metric: dict[str, Any],
) -> str:
    """Classify one sink without pretending an interrupted table succeeded."""
    if raw_status == "success":
        return "success"
    if _is_complete(metric):
        return "success"
    return "canceled" if raw_status == "canceled" else "failed"


def _error_owner_ids(
    rows: list[asyncpg.Record], error_message: Optional[str],
) -> set[Any]:
    if not error_message:
        return set()
    sink_match = _SINK_HINT_RE.search(error_message)
    if sink_match:
        sink = sink_match.group(1).casefold()
        matches = {row["id"] for row in rows if str(row["sink_table"]).casefold() == sink}
        if matches:
            return matches

    column_match = _UNKNOWN_COLUMN_RE.search(error_message)
    if not column_match:
        return set()
    column = column_match.group(1).casefold()
    matches: set[Any] = set()
    for row in rows:
        snapshot = _json_value(row["source_schema_snapshot"])
        for item in snapshot if isinstance(snapshot, list) else []:
            if isinstance(item, dict) and str(item.get("name", "")).casefold() == column:
                matches.add(row["id"])
                break
    return matches if len(matches) == 1 else set()


async def _full_load_counts(
    rows: list[asyncpg.Record], statuses: dict[Any, str],
) -> dict[Any, int]:
    targets = [
        row for row in rows
        if row["sync_mode"] == "full_load" and statuses[row["id"]] != "success"
        and row["row_count_est"] is not None
        and 0 <= int(row["row_count_est"]) <= 1_000_000
    ]
    if not targets or not settings.LAKEHOUSE_DATABASE:
        return {}

    cfg = parse_starrocks_dsn(settings.STARROCKS_URL)
    conn = await aiomysql.connect(
        **cfg.aiomysql_kwargs(connect_timeout=30, include_db=True)
    )
    counts: dict[Any, int] = {}
    try:
        cur = await conn.cursor()
        try:
            for row in targets:
                base = str(row["sink_table"])
                version = int(row["sink_version"] or 1)
                table = base if version <= 1 else f"{base}_v{version}"
                if not table.replace("_", "").isalnum():
                    continue
                try:
                    await asyncio.wait_for(
                        cur.execute(f"SELECT COUNT(*) FROM `{table}`"),
                        timeout=30,
                    )
                    result = await cur.fetchone()
                    counts[row["id"]] = int(result[0] if result else 0)
                except Exception:  # noqa: BLE001 - fallback to commit metric
                    continue
        finally:
            await cur.close()
    finally:
        conn.close()
    return counts


_SETTLED_BEFORE_JOB = ("success", "failed")


async def finalize_singlestore_table_runs(
    run_id: str,
    *,
    seatunnel_job_id: Optional[str],
    raw_terminal_status: str,
    error_message: Optional[str],
    table_metrics: dict[str, dict[str, Any]],
    started_ts: float,
    scope_metrics: Optional[dict[str, dict[str, Any]]] = None,
) -> str:
    """Persist accurate status/count/error for every SingleStore sink table.

    ``scope_metrics`` finalizes one wave of a multi-wave run: only the tables
    that wave loaded (those with a counter in it) are closed, so they can be
    published before the next wave starts. The run-level counters are left to
    the run's own finalize, which sees every table.
    """
    dsn = settings.DATABASE_URL.replace("postgresql+asyncpg://", "postgresql://", 1)
    conn = await asyncpg.connect(dsn)
    try:
        rows = list(await conn.fetch(
            """
            SELECT ptr.id, ptr.ordinal, ptr.sink_table,
                   ptr.status AS prior_status,
                   ptr.rows_read AS prior_rows_read,
                   ptr.rows_written AS prior_rows_written,
                   ptr.bytes_read AS prior_bytes_read,
                   ptr.bytes_written AS prior_bytes_written,
                   COALESCE(pt.sync_mode, p.sync_mode, 'full_load') AS sync_mode,
                   COALESCE(pt.sink_version, 1) AS sink_version,
                   pt.source_schema_snapshot, stc.row_count_est
            FROM pipeline_table_runs ptr
            JOIN pipeline_runs pr ON pr.id=ptr.run_id
            JOIN pipelines p ON p.id=pr.pipeline_id
            LEFT JOIN pipeline_tables pt ON pt.id=ptr.pipeline_table_id
            LEFT JOIN source_table_cache stc
              ON stc.connection_id=p.source_connection_id
             AND stc.schema_name=ptr.source_schema
             AND stc.table_name=ptr.source_table
            WHERE ptr.run_id=$1::uuid
            ORDER BY ptr.ordinal
            """,
            run_id,
        ))
        # The per-table transport counters are the promote gate's evidence: a
        # table whose SeaTunnel sink counter matches the rows in its candidate
        # is published even when its source kept changing during the read.
        # They must be on the run before anything promotes — a wave publishes
        # right after this call — and for every table the wave loaded,
        # including one live progress already marked 'success' (25/09: first
        # the counters were written only at the end of the run, then only for
        # tables still 'running'; both times the gate fell back to COUNT(*) on
        # a live source and refused a complete load).
        transport_rows = [
            row for row in rows
            if scope_metrics is None
            or (row["sync_mode"] == "full_load" and _metric_for(row, scope_metrics))
        ]
        transport: dict[str, dict[str, Any]] = {}
        for row in transport_rows:
            metric = _terminal_metric_for(row, table_metrics)
            transport[str(row["sink_table"])] = {
                "source_count": int(metric.get("rows_read") or 0),
                "sink_count": int(metric.get("rows_written") or 0),
                "source_attributed": bool(metric.get("source_attributed")),
                "sink_attributed": bool(metric.get("sink_attributed")),
                "status": (
                    row["prior_status"]
                    if row["prior_status"] in _SETTLED_BEFORE_JOB
                    else classify_table_status(raw_terminal_status, metric)
                ),
                "seatunnel_job_id": seatunnel_job_id,
            }
        if transport:
            # Merged in one statement: earlier waves' entries stay, and nothing
            # else writing the run's metadata meanwhile is overwritten.
            await conn.execute(
                """
                UPDATE pipeline_runs
                SET metadata = jsonb_set(
                    COALESCE(metadata, '{}'::jsonb),
                    '{transport_reconciliation}',
                    COALESCE(metadata->'transport_reconciliation', '{}'::jsonb)
                        || $1::jsonb
                )
                WHERE id=$2::uuid
                """,
                json.dumps(transport, default=str),
                run_id,
            )
        if scope_metrics is not None:
            # Full loads only: an incremental range is swapped in at the end of
            # the run, so closing its table run here would stamp it fresh
            # before its data is visible.
            rows = [
                row for row in rows
                if row["prior_status"] not in _SETTLED_BEFORE_JOB
                and row["sync_mode"] == "full_load"
                and _metric_for(row, scope_metrics)
            ]
        if not rows:
            return raw_terminal_status

        full_targets = [
            (
                str(row["sink_table"])
                if int(row["sink_version"] or 1) <= 1
                else f"{row['sink_table']}_v{int(row['sink_version'])}"
            )
            for row in rows
            if row["sync_mode"] == "full_load"
        ]
        if full_targets:
            await conn.execute(
                """
                UPDATE batch_table_refresh_states
                SET state='verifying', state_changed_at=NOW()
                WHERE active_run_id=$1::uuid
                  AND target_table = ANY($2::text[])
                """,
                run_id,
                full_targets,
            )

        metrics = {
            row["id"]: _terminal_metric_for(row, table_metrics)
            for row in rows
        }
        # A table closed as failed before the job ran — left out at trigger
        # because the source could not read it — was never in the job; the
        # job's own outcome says nothing about it.
        statuses = {
            row["id"]: (
                row["prior_status"]
                if row["prior_status"] in _SETTLED_BEFORE_JOB
                else classify_table_status(raw_terminal_status, metrics[row["id"]])
            )
            for row in rows
        }
        actual_counts = await _full_load_counts(rows, statuses)
        owners = _error_owner_ids(rows, error_message)
        duration = max(0, int(time.time() - started_ts))
        now = datetime.now(timezone.utc)

        # Tables finished by an earlier wave are skipped below, so they would
        # never receive a job id — and `terminal_metrics_from_table_runs`
        # requires every row to carry one before it trusts the per-table sums.
        # Without this the run-level total falls back to the last wave alone:
        # a twelve-table load of 40,039,222 rows reported 1,957.
        if seatunnel_job_id and scope_metrics is None:
            await conn.execute(
                """
                UPDATE pipeline_table_runs
                SET seatunnel_job_id=$1
                WHERE run_id=$2::uuid AND seatunnel_job_id IS NULL
                """,
                seatunnel_job_id,
                run_id,
            )

        for row in rows:
            metric = metrics[row["id"]]
            status = statuses[row["id"]]
            if row["prior_status"] in _SETTLED_BEFORE_JOB:
                # Realtime completion already persisted the accurate count,
                # finish timestamp and duration.  Keep that audit snapshot
                # immutable when a later sibling is canceled or fails. The
                # same holds for a table the trigger already closed as failed.
                continue
            attempted = int(metric.get("rows_written") or 0)
            source_read = int(metric.get("rows_read") or attempted)
            committed = int(metric.get("rows_committed") or 0)
            if status == "success":
                written = attempted
            elif row["sync_mode"] == "full_load":
                # Exact target COUNT is bounded to catalog-small tables. On a
                # large interrupted full load, a full SingleStore scan can
                # stall terminalization for minutes; JDBC is auto-commit, so
                # the sink write counter is the safest cheap audit estimate.
                written = actual_counts.get(row["id"], attempted)
            else:
                # JDBC sink is explicitly auto_commit=true. SeaTunnel's
                # TableSinkCommittedCount is an XA/checkpoint counter and
                # remains zero for this non-XA job even while batches are
                # already visible in SingleStore. Record the write counter;
                # the next retry removes this tail before APPEND.
                written = attempted
            failed_rows = max(0, attempted - written)
            attempted_bytes = int(metric.get("bytes_written") or 0)
            if status == "success":
                written_bytes = attempted_bytes
            elif row["sync_mode"] == "full_load" and attempted > 0:
                written_bytes = round(attempted_bytes * written / attempted)
            else:
                written_bytes = int(metric.get("bytes_committed") or 0)

            table_error: Optional[str] = None
            if row["prior_status"] == "pending" and status in ("failed", "canceled"):
                # Its wave never started: the run stopped at an earlier one.
                table_error = (
                    "Chưa tới lượt nạp bảng này: run đã dừng ở một đợt trước. "
                    "Bảng đang phục vụ giữ nguyên dữ liệu lần nạp trước."
                )
            elif status == "canceled":
                table_error = error_message or "Canceled by user"
            elif status == "failed":
                if not owners or row["id"] in owners:
                    table_error = error_message
                else:
                    table_error = (
                        "Bảng chưa tải xong vì một bảng khác trong cùng "
                        "SeaTunnel job bị lỗi."
                    )

            await conn.execute(
                """
                UPDATE pipeline_table_runs
                SET status=$1, finished_at=$2, duration_seconds=$3,
                    rows_read=$4, rows_written=$5, rows_errored=$6,
                    bytes_written=$7, error_message=$8,
                    seatunnel_job_id=$9,
                    started_at=COALESCE(started_at, $10)
                WHERE id=$11
                """,
                status, now, duration, source_read, written, failed_rows,
                written_bytes or None,
                table_error, seatunnel_job_id,
                datetime.fromtimestamp(started_ts, tz=timezone.utc), row["id"],
            )
            if row["sync_mode"] == "full_load":
                version = int(row["sink_version"] or 1)
                physical = (
                    str(row["sink_table"])
                    if version <= 1
                    else f"{row['sink_table']}_v{version}"
                )
                refresh_state = "ready" if status == "success" else "failed"
                await conn.execute(
                    """
                    UPDATE batch_table_refresh_states
                    SET state=$1::varchar, state_changed_at=NOW(), active_run_id=NULL,
                        last_ready_run_id=CASE WHEN $1::varchar='ready'
                            THEN $2::uuid ELSE last_ready_run_id END,
                        error_message=CASE WHEN $1::varchar='ready'
                            THEN NULL ELSE $3::text END
                    WHERE target_table=$4 AND active_run_id=$2::uuid
                    """,
                    refresh_state,
                    run_id,
                    table_error,
                    physical,
                )

        succeeded = sum(status == "success" for status in statuses.values())
        failed = len(rows) - succeeded
        if scope_metrics is not None:
            return "success" if not failed else "partial_success"
        await conn.execute(
            "UPDATE pipeline_runs SET tables_succeeded=$1, tables_failed=$2 "
            "WHERE id=$3::uuid",
            succeeded, failed, run_id,
        )
    finally:
        await conn.close()

    if raw_terminal_status == "canceled":
        return "canceled"
    if succeeded == len(rows):
        return "success"
    return "partial_success" if succeeded else "failed"
