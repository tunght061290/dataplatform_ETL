"""Pipeline post-mortem service (Proposal 002 — partial-retry).

After a SeaTunnel batch ingest job reaches terminal state, this service
reconciles the in-DB `pipeline_table_runs` view against the Iceberg catalog
to determine which tables actually committed data vs which failed.

WHY this exists
---------------
SeaTunnel's Zeta engine rolls back the whole job atomically when ONE table
errors (it collapses `MultiTableSource → MultiTableSink` into a single
Pipeline because of the shuffle edge between them — see Proposal 002
research grounding). Iceberg commits, however, are per-table: when the job
fails on table #35, tables #1-34 may already have valid snapshots that
landed before the failure. The legacy `mark_table_runs_terminal()` in
`_pipeline_run_db.py` blindly marks all N tables as failed, losing that
signal and forcing the operator to re-run all N from scratch.

This service answers the question "which sink tables actually committed?"
by querying the Iceberg REST catalog for each sink's latest snapshot and
comparing its timestamp to `pipeline_runs.started_at`. The Iceberg snapshot
log is the source of truth for what landed; SeaTunnel's job status is only
a control-plane signal.

Contract
--------
- Idempotent. Re-running on a run whose `pipeline_table_runs` rows are
  already terminal (success/failed/canceled/skipped) skips them — those
  rows are included in the aggregate count but no UPDATE is issued.
- Side effects: updates each non-terminal `pipeline_table_runs` row's
  status + rows_written + error_message + finished_at + duration_seconds +
  seatunnel_job_id, plus `pipeline_runs.tables_succeeded` / `tables_failed`.
  Does NOT touch `pipeline_runs.status` / `error_message` / metrics —
  those stay the orchestrator's responsibility (via `mark_terminal()`).
- Returns the aggregate run status (success | failed | partial_success |
  canceled) for the orchestrator to pass to `mark_terminal()`.
- Failure-tolerant: if PyIceberg/Lakekeeper is unreachable for a specific
  table, that table is marked failed with the catalog error message; the
  whole post-mortem does not abort. If catalog init itself fails, the
  caller decides whether to fall back to legacy marking (the orchestrator
  in `seatunnel.py` does exactly this — wraps `evaluate_run` in try/except).

Threading
---------
PyIceberg's `RestCatalog.load_table()` is sync (httpx Session under the
hood). We run each table probe in `asyncio.to_thread()` and gather them
in parallel so the post-mortem of a 40-table run completes in ~200ms
instead of ~4s.

Gating
------
Caller checks `settings.BATCH_PARTIAL_SUCCESS_ENABLED` AND
`settings.USE_ICEBERG_SINK` before invoking. When either is off, the
legacy per-table marking path is used and `partial_success` never appears
as a run status (backward compat).
"""
from __future__ import annotations

import asyncio
import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

import asyncpg
import structlog
from pyiceberg.exceptions import NoSuchTableError


# The sink created the table but committed nothing: the source sent no row.
_EMPTY_TABLE_MSG = "Iceberg table tồn tại nhưng chưa có snapshot"
logger = structlog.get_logger(__name__)


# Statuses that are already terminal — post-mortem treats them as immutable
# and does not re-evaluate (idempotency contract). 'skipped' included because
# the future "retry failed tables" path will pre-create skipped rows for
# tables NOT being re-run, so post-mortem must respect that marker.
_TERMINAL_STATUSES = frozenset({"success", "failed", "canceled", "skipped"})

# Clock-drift tolerance between the SeaTunnel worker JVM (which writes the
# Iceberg snapshot timestamp) and the PG server (which sets started_at). A
# snapshot whose timestamp is < started_at by ≤ this window still counts as
# "after the run started". 5s is comfortably above NTP drift inside a single
# docker host while small enough that a leftover snapshot from yesterday
# can't masquerade as fresh.
_CLOCK_DRIFT_TOLERANCE = timedelta(seconds=5)
_SQL_FROM_TABLE_RE = re.compile(
    r"\bFROM\s+(\"[^\"]+\"|[A-Za-z0-9_$#]+)\s*\.\s*(\"[^\"]+\"|[A-Za-z0-9_$#]+)",
    re.IGNORECASE,
)


async def _staged_refs(conn, run_id: str) -> dict[str, tuple[str, int]]:
    """``{casefolded table: (branch, fork snapshot)}`` for this run's staged
    tables — their load lands on a branch, not on ``main``, until publish."""
    try:
        rows = await conn.fetch(
            """
            SELECT lower(base_table) AS t, candidate_table AS branch,
                   (detail->>'fork_snapshot_id')::bigint AS fork
            FROM batch_publish_intents
            WHERE run_id = $1::uuid AND phase = 'pending'
              AND detail ? 'fork_snapshot_id'
            """,
            run_id,
        )
    except asyncpg.UndefinedTableError:
        return {}
    return {r["t"]: (r["branch"], int(r["fork"])) for r in rows}


def _rows_since_fork(table: Any, head: Any, fork_snapshot_id: int) -> Optional[int]:
    """Records the load appended on its branch; None if the lineage is broken."""
    added, snapshot = 0, head
    for _ in range(100_000):
        if snapshot is None:
            return None
        if snapshot.snapshot_id == fork_snapshot_id:
            return added
        added += _coerce_int((snapshot.summary or {}).get("added-records"))
        parent = snapshot.parent_snapshot_id
        snapshot = table.snapshot_by_id(parent) if parent is not None else None
    return None


@dataclass(frozen=True)
class PostmortemResult:
    """Outcome summary returned to the orchestrator."""

    succeeded: int
    failed: int
    canceled: int
    skipped: int
    total: int
    # success | failed | partial_success | canceled
    aggregate_status: str
    # ordinal -> short error msg; only populated for newly-failed rows in
    # this post-mortem pass (already-terminal rows are not re-evaluated).
    errors: dict[int, str] = field(default_factory=dict)


@dataclass(frozen=True)
class CommittedRefreshResult:
    """In-flight refresh summary for the pipeline detail table grid."""

    committed: int
    pending: int
    total: int


def aggregate_status(
    *, succeeded: int, failed: int, canceled: int, total: int
) -> str:
    """Pure function — decide the run-level status from per-table counts.

    Rules (ordered, first match wins):
    - canceled > 0  → 'canceled' (user cancel always wins; even if some
      tables committed before the cancel reached the sink, the user's
      intent was to stop, so reporting partial_success would mislead).
    - total == 0    → 'success' (no per-table tracking — pre-D-028 run;
      caller should not have called us in this case but we don't fail).
    - succeeded == total → 'success'
    - failed == total → 'failed'
    - mixed (succeeded > 0 AND failed > 0) → 'partial_success'
    - else (e.g. all pending) → 'failed' (defensive — shouldn't reach this
      branch in practice since post-mortem evaluates every non-terminal row).
    """
    if canceled > 0:
        return "canceled"
    if total == 0:
        return "success"
    if succeeded == total:
        return "success"
    if failed == total:
        return "failed"
    if succeeded > 0 and failed > 0:
        return "partial_success"
    return "failed"


def _norm_ident(value: object) -> str:
    return str(value or "").strip().strip('"').upper()


def _source_refs_from_error(message: Optional[str]) -> set[tuple[str, str]]:
    """Extract source table refs from a SeaTunnel/JDBC SQL error message.

    SeaTunnel reports one job-level `errorMsg` even for multi-source jobs. When
    the message contains the failing SQL, use its `FROM schema.table` ref so
    post-mortem does not attach that root cause to unrelated tables.
    """
    if not message:
        return set()
    return {
        (_norm_ident(schema), _norm_ident(table))
        for schema, table in _SQL_FROM_TABLE_RE.findall(message)
    }


def _coerce_int(v: Any) -> int:
    """Iceberg snapshot.summary values are stringly-typed in PyIceberg.
    Coerce + return 0 on missing/malformed."""
    if v is None:
        return 0
    try:
        return int(v)
    except (ValueError, TypeError):
        return 0


def _row_count_mode_for_sync_mode(sync_mode: Optional[str]) -> str:
    return "replace" if (sync_mode or "").lower() == "full_load" else "append"


def _rows_from_snapshot_summary(summary: Any, mode: str) -> int:
    """Return the run-level rows for the table snapshot.

    Iceberg summaries expose both `added-records` and `total-records`. For
    incremental append jobs, `added-records` is the number this run wrote while
    `total-records` can be the cumulative table size. For full-load replace
    jobs, some writers report `added-records=0`, so total is the safer count.
    """
    added = _coerce_int(summary.get("added-records"))
    total = _coerce_int(summary.get("total-records"))
    if mode == "append":
        return added if summary.get("added-records") is not None else total
    if mode == "replace":
        return total or added
    return max(added, total)


def _detect_table_iceberg(
    namespace: str,
    table_name: str,
    run_started_at: datetime,
    *,
    row_count_mode: str = "auto",
    allow_delete_operation: bool = True,
    staged: Optional[tuple[str, int]] = None,
) -> tuple[str, int, str]:
    """Probe Iceberg for a single sink table.

    ``staged`` = (branch, fork snapshot) when the run writes this table
    through a write-audit-publish branch: the load is judged on the branch,
    where it actually is, and counted as what it appended since the fork.

    Returns:
        (outcome, rows_written, error_msg)
        outcome ∈ {"committed", "no_snapshot", "stale_snapshot", "catalog_error", "ignored_operation"}

    Sync function — caller wraps in `asyncio.to_thread()`.
    """
    # Lazy import keeps PyIceberg / httpx out of module-load path; matches the
    # pattern in iceberg_provision.py and avoids slowing down API cold start
    # for modules that never touch Iceberg.
    from app.integrations.iceberg_client import get_iceberg_catalog

    try:
        catalog = get_iceberg_catalog()
        table = catalog.load_table((namespace, table_name))
    except NoSuchTableError:
        # Sink never existed → SeaTunnel never reached the write phase for
        # this table, or the table was dropped between submit and post-mortem.
        return ("no_snapshot", 0, "Iceberg table chưa tồn tại — sink chưa từng commit")
    except Exception as exc:  # noqa: BLE001
        # Network / auth / unknown — bubble up as a per-table catalog error
        # so the run can still finish post-mortem on its other tables.
        # Truncate to keep the DB column tidy.
        msg = str(exc)[:200]
        logger.warning(
            "postmortem_catalog_error",
            namespace=namespace,
            table=table_name,
            error=msg,
        )
        return ("catalog_error", 0, f"Lỗi truy vấn Iceberg: {msg}")

    if staged is not None:
        branch, fork_snapshot_id = staged
        head = table.snapshot_by_name(branch)
        if head is None:
            return ("no_snapshot", 0, f"Không còn nhánh tạm {branch} của lần nạp")
        if head.snapshot_id == fork_snapshot_id and not allow_delete_operation:
            return ("ignored_operation", 0, "Nhánh tạm chưa nhận dòng nào")
        rows = _rows_since_fork(table, head, fork_snapshot_id)
        if rows is None:
            return ("catalog_error", 0, f"Nhánh {branch} không nối về điểm tách")
        return ("committed", rows, "")

    snapshot = table.current_snapshot()
    if snapshot is None:
        return ("no_snapshot", 0, _EMPTY_TABLE_MSG)

    # snapshot.timestamp_ms = milliseconds since epoch (Iceberg spec). Always
    # treat as UTC — PyIceberg returns absolute ms regardless of local tz.
    snap_ts = datetime.fromtimestamp(
        snapshot.timestamp_ms / 1000.0, tz=timezone.utc
    )
    if snap_ts + _CLOCK_DRIFT_TOLERANCE < run_started_at:
        return (
            "stale_snapshot",
            0,
            f"Iceberg snapshot cũ hơn run.started_at "
            f"({snap_ts.isoformat()} < {run_started_at.isoformat()})",
        )

    summary = snapshot.summary or {}
    
    # [2026-06-23] SeaTunnel's DROP_DATA (full_load) creates a DELETE snapshot 
    # immediately at job startup. If we don't ignore it during polling, the UI
    # will prematurely mark the table as success with 0 rows while data is still
    # being extracted.
    if not allow_delete_operation:
        op = summary.get("operation")
        op_str = str(op.value if hasattr(op, "value") else op).lower()
        if op_str == "delete":
            return ("ignored_operation", 0, "Bỏ qua DELETE snapshot (table đang bị truncate)")

    rows_written = _rows_from_snapshot_summary(summary, row_count_mode)
    return ("committed", rows_written, "")


class PipelinePostmortemService:
    """Async wrapper around per-table Iceberg detection + DB write-back."""

    def __init__(self, asyncpg_dsn: str):
        self._dsn = asyncpg_dsn

    async def evaluate_run(
        self,
        run_id: str,
        *,
        seatunnel_job_id: Optional[str] = None,
        fallback_error: Optional[str] = None,
        raw_terminal_status: Optional[str] = None,
        only_sink_tables: Optional[list[str]] = None,
    ) -> PostmortemResult:
        """Reconcile pipeline_table_runs against Iceberg catalog.

        Args:
            run_id: pipeline_runs.id (string UUID).
            seatunnel_job_id: SeaTunnel job id to persist on each table_run
                that was part of this submission. Optional; legacy callers
                that don't have the id pass None and the column stays NULL.
            fallback_error: SeaTunnel job-level errorMsg to use as the
                error_message for tables that have no Iceberg snapshot.
                Lets the UI surface "PSQLException: violates unique
                constraint" instead of just "no snapshot committed".
            raw_terminal_status: Terminal status reported by SeaTunnel. A
                failed job must not treat its startup DELETE snapshot as a
                successful empty full load.
            only_sink_tables: Judge only these tables (one finished wave);
                later waves' tables have not been loaded yet.

        Returns:
            PostmortemResult with per-status counts + aggregate run status.
            Caller is responsible for passing aggregate_status to
            mark_terminal() so the run row reflects the same decision.

        Raises:
            ValueError: run_id does not match a pipeline_runs row. The
                caller (orchestrator) should treat this as fatal and fall
                back to legacy marking.
        """
        conn = await asyncpg.connect(self._dsn)
        try:
            run = await conn.fetchrow(
                """
                SELECT id, pipeline_id, status, started_at, created_at
                FROM pipeline_runs WHERE id=$1::uuid
                """,
                run_id,
            )
            if run is None:
                raise ValueError(f"PipelineRun {run_id} not found")

            pipe = await conn.fetchrow(
                "SELECT sink_schema, sync_mode FROM pipelines WHERE id=$1::uuid",
                str(run["pipeline_id"]),
            )
            # Iceberg namespace = pipeline.sink_schema (matches the existing
            # watermark-read path in _pipeline_run_db._query_max_watermark_iceberg).
            # Per CLAUDE.md medallion 2-layer this is `raw` for batch but we
            # honour whatever the pipeline configured to avoid hard-coding.
            namespace = pipe["sink_schema"] if pipe else "raw"

            # [2026-06-01] PER-TABLE sync_mode nuance. Post-mortem was designed
            # for FULL-load (every table rewritten every run → an old snapshot =
            # that table failed to commit). But a pipeline MIXES modes per
            # table: dimension tables full_load (re-read all → fresh snapshot
            # every run) while fact tables incremental (only new rows via
            # watermark → NO new snapshot when there's no new data → snapshot
            # legitimately stays old). Marking an incremental table 'failed'
            # just because it had no new data is a false positive that repeats
            # every run (observed: mysql_cards_batch — cards/statements/
            # chargebacks are incremental, merchants/card_products full_load).
            #
            # So a stale/missing snapshot only counts as a real failure when the
            # TABLE is full_load (MUST be rewritten) OR the SeaTunnel job itself
            # failed (fallback_error set). Otherwise (incremental/CDC table +
            # job OK) → success rows_written=0 ("không có dữ liệu mới").
            # Granularity is PER-TABLE (pipeline_tables.sync_mode); pipeline-
            # level sync_mode is only a fallback for legacy rows. ⚠️ Dùng
            # pipeline-level ở đây là SAI — sẽ che lỗi thật của bảng full_load.
            pipeline_sync_mode = (
                (pipe["sync_mode"] if pipe else "full_load") or "full_load"
            )

            # Defensive: if started_at is NULL (run never reached 'running'),
            # use created_at as the cutoff. Avoids a NULL comparison crashing
            # the timestamp diff below.
            run_started_at: datetime = run["started_at"] or run["created_at"]

            # Per-table sync_mode via pipeline_table_id → pipeline_tables.
            # LEFT JOIN + COALESCE: legacy rows (no pipeline_table_id) fall back
            # to the pipeline-level mode, then to 'full_load' (strict default).
            table_rows = await conn.fetch(
                """
                SELECT ptr.id, ptr.sink_table, ptr.status, ptr.ordinal,
                       ptr.source_schema, ptr.source_table,
                       COALESCE(pt.sync_mode, $2, 'full_load') AS sync_mode,
                       pt.watermark_initial,
                       COALESCE((
                           SELECT prev_ptr.rows_written
                           FROM pipeline_table_runs prev_ptr
                           JOIN pipeline_runs prev_run
                             ON prev_run.id = prev_ptr.run_id
                           WHERE prev_run.pipeline_id = $3::uuid
                             AND prev_run.id <> ptr.run_id
                             AND prev_ptr.sink_table = ptr.sink_table
                             AND prev_ptr.status = 'success'
                           ORDER BY COALESCE(prev_run.started_at, prev_run.created_at) DESC
                           LIMIT 1
                       ), 0) AS previous_success_rows
                FROM pipeline_table_runs ptr
                LEFT JOIN pipeline_tables pt
                       ON pt.id = ptr.pipeline_table_id
                WHERE ptr.run_id=$1::uuid
                ORDER BY ptr.ordinal
                """,
                run_id,
                pipeline_sync_mode,
                str(run["pipeline_id"]),
            )
            if not table_rows:
                # Pre-D-028 run or single-table without pipeline_tables
                # backfill — nothing to post-mortem. Caller should fall back
                # to mark_terminal() with the raw zeta status.
                return PostmortemResult(0, 0, 0, 0, 0, "success", {})

            scope = (
                {t.casefold() for t in only_sink_tables}
                if only_sink_tables is not None else None
            )
            staged_refs = await _staged_refs(conn, run_id)
            # A staged table of a job that did not finish is never published:
            # its branch is dropped next and the table labelled failed or
            # canceled with the reason. A commit on that branch proves nothing.
            unfinished = (raw_terminal_status or "").lower() in ("failed", "canceled")
            to_evaluate = [
                r for r in table_rows
                if r["status"] not in _TERMINAL_STATUSES
                and (scope is None or str(r["sink_table"]).casefold() in scope)
                and not (unfinished and str(r["sink_table"]).casefold() in staged_refs)
            ]
            engine_failed = (raw_terminal_status or "").lower() == "failed"

            # Parallel Iceberg lookups — each call is a sync HTTP roundtrip
            # to Lakekeeper, so to_thread + gather brings 40 × 100ms down to
            # ~200ms total. asyncio.gather with return_exceptions=False is
            # OK here because _detect_table_iceberg catches everything per
            # table and returns a "catalog_error" outcome instead of raising.
            detections: list[tuple[str, int, str]] = []
            if to_evaluate:
                detections = await asyncio.gather(*[
                    asyncio.to_thread(
                        _detect_table_iceberg,
                        namespace,
                        r["sink_table"],
                        run_started_at,
                        row_count_mode=_row_count_mode_for_sync_mode(
                            r["sync_mode"]
                        ),
                        # DROP_DATA creates a fresh DELETE snapshot before the
                        # source opens. It is valid evidence for an empty table
                        # only after SeaTunnel itself finishes successfully.
                        allow_delete_operation=not engine_failed,
                        staged=staged_refs.get(str(r["sink_table"]).casefold()),
                    )
                    for r in to_evaluate
                ])

            now = datetime.now(timezone.utc)
            duration = max(0, int((now - run_started_at).total_seconds()))
            errors: dict[int, str] = {}
            updates: list[tuple] = []
            effective_fallback_error = fallback_error
            if engine_failed and not effective_fallback_error:
                effective_fallback_error = "SeaTunnel job FAILED"
            fallback_source_refs = _source_refs_from_error(
                effective_fallback_error
            )
            job_failed = engine_failed or bool(fallback_error)

            for r, (outcome, rows_written, err) in zip(to_evaluate, detections):
                row_source_ref = (
                    _norm_ident(r["source_schema"]),
                    _norm_ident(r["source_table"]),
                )
                row_fallback_error = None
                if effective_fallback_error:
                    if not fallback_source_refs or row_source_ref in fallback_source_refs:
                        row_fallback_error = effective_fallback_error

                if outcome == "committed":
                    previous_success_rows = int(r["previous_success_rows"] or 0)
                    if (
                        job_failed
                        and r["sync_mode"] == "full_load"
                        and int(rows_written or 0) == 0
                        and (row_fallback_error or previous_success_rows > 0)
                    ):
                        status = "failed"
                        err_msg = (
                            row_fallback_error
                            or "SeaTunnel job failed before this full-load table "
                               "committed rows"
                        )
                        if previous_success_rows > 0:
                            err_msg = (
                                f"{err_msg} | Full-load tạo snapshot 0 dòng "
                                f"trong run lỗi; lần success trước có "
                                f"{previous_success_rows} dòng"
                            )
                        else:
                            err_msg = (
                                f"{err_msg} | Snapshot 0 dòng trong run lỗi "
                                "không chứng minh full-load đã hoàn tất"
                            )
                        errors[r["ordinal"]] = err_msg
                    else:
                        status = "success"
                        err_msg = None
                elif (
                    outcome == "stale_snapshot"
                    and r["sync_mode"] != "full_load"
                    and not row_fallback_error
                ):
                    # Incremental/CDC TABLE + job OK + snapshot CŨ (bảng ĐÃ từng
                    # commit, chỉ là không có dữ liệu mới lần này) → success 0 rows.
                    # ⚠️ CHỈ 'stale_snapshot' (bảng tồn tại + có snapshot cũ) mới
                    # lenient. 'no_snapshot' (NoSuchTable / chưa có snapshot nào)
                    # = bảng CHƯA TỪNG ghi → vẫn failed dù incremental, để KHÔNG
                    # che lỗi first-run/watermark sai (bảng không bao giờ ingest).
                    # full_load stale cũng rơi xuống else = failed (đúng).
                    status = "success"
                    err_msg = None
                    rows_written = 0
                elif (
                    outcome == "no_snapshot"
                    and err == _EMPTY_TABLE_MSG
                    and r["sync_mode"] == "incremental"
                    and "{{" in str(r["watermark_initial"] or "")
                    and not row_fallback_error
                    and not job_failed
                ):
                    # A day/period slice or rolling window that holds no row
                    # yet (yesterday had no data). The slice is re-read on the
                    # next run — no cursor moves — so an empty first load is a
                    # result, not a failure. A cumulative `> cursor` first run
                    # that reads nothing still fails above: that is usually a
                    # wrong start value (QA 30/11/2026).
                    status = "success"
                    err_msg = None
                    rows_written = 0
                else:
                    status = "failed"
                    # Prefer the SeaTunnel job-level error (root cause) over
                    # the generic per-table reason. When both are missing,
                    # use whichever is set; when both are set, prefix the
                    # SeaTunnel root cause so operators see the real bug.
                    if row_fallback_error and err:
                        err_msg = f"{row_fallback_error} | {err}"
                    else:
                        err_msg = row_fallback_error or err
                    errors[r["ordinal"]] = err_msg or ""

                updates.append((
                    status,
                    now,
                    duration,
                    int(rows_written),
                    err_msg,
                    run_started_at,
                    seatunnel_job_id,
                    r["id"],
                ))

            if updates:
                await conn.executemany(
                    """
                    UPDATE pipeline_table_runs
                    SET status=$1,
                        finished_at=$2,
                        duration_seconds=$3,
                        rows_written=$4,
                        error_message=$5,
                        started_at = COALESCE(started_at, $6),
                        seatunnel_job_id = COALESCE(seatunnel_job_id, $7)
                    WHERE id=$8
                    """,
                    updates,
                )

            # Recount from DB to include rows skipped above (already-terminal)
            # plus the freshly-updated ones. Using a single aggregate query
            # is cheaper than mutating in-memory state and removes any drift
            # between our update + the aggregate.
            counts = await conn.fetchrow(
                """
                SELECT
                    SUM(CASE WHEN status='success'  THEN 1 ELSE 0 END) AS succeeded,
                    SUM(CASE WHEN status='failed'   THEN 1 ELSE 0 END) AS failed,
                    SUM(CASE WHEN status='canceled' THEN 1 ELSE 0 END) AS canceled,
                    SUM(CASE WHEN status='skipped'  THEN 1 ELSE 0 END) AS skipped,
                    COUNT(*) AS total
                FROM pipeline_table_runs
                WHERE run_id=$1::uuid
                """,
                run_id,
            )
            succeeded = int(counts["succeeded"] or 0)
            failed = int(counts["failed"] or 0)
            canceled = int(counts["canceled"] or 0)
            skipped = int(counts["skipped"] or 0)
            total = int(counts["total"] or 0)

            # If the orchestrator stamped the run as canceling/canceled before
            # calling us (user-initiated cancel), honour that. A partial set
            # of pre-cancel commits should still report 'canceled' so the
            # operator's intent is preserved in the audit trail.
            if run["status"] in ("canceling", "canceled"):
                aggregate = "canceled"
            else:
                aggregate = aggregate_status(
                    succeeded=succeeded,
                    failed=failed,
                    canceled=canceled,
                    total=total,
                )

            # Update the run-level multi-table counters. NOT the run.status —
            # that stays the orchestrator's job via mark_terminal() so the
            # notification/prometheus/audit hooks fire once with the right
            # status (which we return below).
            await conn.execute(
                """
                UPDATE pipeline_runs
                SET tables_succeeded=$1, tables_failed=$2
                WHERE id=$3::uuid
                """,
                succeeded,
                failed,
                run_id,
            )

            logger.info(
                "pipeline_postmortem_complete",
                run_id=run_id,
                succeeded=succeeded,
                failed=failed,
                canceled=canceled,
                skipped=skipped,
                total=total,
                aggregate=aggregate,
                evaluated=len(updates),
                already_terminal=total - len(updates),
                namespace=namespace,
            )

            return PostmortemResult(
                succeeded=succeeded,
                failed=failed,
                canceled=canceled,
                skipped=skipped,
                total=total,
                aggregate_status=aggregate,
                errors=errors,
            )
        finally:
            await conn.close()

    async def refresh_committed_tables(
        self,
        run_id: str,
        *,
        seatunnel_job_id: Optional[str] = None,
    ) -> CommittedRefreshResult:
        """Mark tables that have already committed while the job is running.

        This powers the Overview table grid: a table gets a green check as soon
        as Iceberg exposes a fresh snapshot for that sink table, instead of
        waiting for the whole SeaTunnel job to reach FINISHED.

        Non-committed tables stay non-terminal. We deliberately do NOT mark
        stale/missing snapshots as failed here because the job is still in
        flight; terminal failure handling remains `evaluate_run()`.
        """
        conn = await asyncpg.connect(self._dsn)
        try:
            run = await conn.fetchrow(
                """
                SELECT id, pipeline_id, status, started_at, created_at
                FROM pipeline_runs WHERE id=$1::uuid
                """,
                run_id,
            )
            if run is None:
                raise ValueError(f"PipelineRun {run_id} not found")
            if run["status"] not in (
                "pending",
                "running",
                "waiting_source",
                "canceling",
            ):
                total = await conn.fetchval(
                    "SELECT COUNT(*) FROM pipeline_table_runs WHERE run_id=$1::uuid",
                    run_id,
                )
                return CommittedRefreshResult(0, 0, int(total or 0))

            pipe = await conn.fetchrow(
                "SELECT sink_schema, sync_mode FROM pipelines WHERE id=$1::uuid",
                str(run["pipeline_id"]),
            )
            namespace = pipe["sink_schema"] if pipe else "raw"
            pipeline_sync_mode = (
                (pipe["sync_mode"] if pipe else "full_load") or "full_load"
            )
            run_started_at: datetime = run["started_at"] or run["created_at"]

            table_rows = await conn.fetch(
                """
                SELECT ptr.id, ptr.sink_table, ptr.status, ptr.ordinal,
                       COALESCE(pt.sync_mode, $2, 'full_load') AS sync_mode
                FROM pipeline_table_runs ptr
                LEFT JOIN pipeline_tables pt
                       ON pt.id = ptr.pipeline_table_id
                WHERE ptr.run_id=$1::uuid
                  AND ptr.status NOT IN ('success', 'failed', 'canceled', 'skipped')
                ORDER BY ptr.ordinal
                """,
                run_id,
                pipeline_sync_mode,
            )
            total = await conn.fetchval(
                "SELECT COUNT(*) FROM pipeline_table_runs WHERE run_id=$1::uuid",
                run_id,
            )
            # A staged table is not live until it is published at the end of
            # its wave; a green tick before that would claim data readers
            # cannot see yet.
            staged_refs = await _staged_refs(conn, run_id)
            table_rows = [
                r for r in table_rows
                if str(r["sink_table"]).casefold() not in staged_refs
            ]
            if not table_rows:
                return CommittedRefreshResult(0, 0, int(total or 0))

            detections = await asyncio.gather(*[
                asyncio.to_thread(
                    _detect_table_iceberg,
                    namespace,
                    r["sink_table"],
                    run_started_at,
                    row_count_mode=_row_count_mode_for_sync_mode(r["sync_mode"]),
                    allow_delete_operation=False, # Ignore SeaTunnel's initial truncate
                )
                for r in table_rows
            ])

            now = datetime.now(timezone.utc)
            duration = max(0, int((now - run_started_at).total_seconds()))
            updates: list[tuple] = []
            for r, (outcome, rows_written, _err) in zip(table_rows, detections):
                if outcome != "committed":
                    continue
                # [2026-06-23] Single-table re-run + dynamic watermark: snapshot
                # mới có thể chứa 0 rows tại thời điểm refresh poll (vd
                # backfill pre-delete tạo APPEND empty manifest TRƯỚC khi
                # SeaTunnel ghi data). Đánh dấu success=0 ở đây sẽ KHÓA row
                # khỏi re-evaluate ở evaluate_run → UI hiển thị 0 dòng vĩnh
                # viễn. Defer: chỉ commit khi đã thấy rows_written > 0; nếu
                # =0 → để evaluate_run cuối job probe lại snapshot mới nhất.
                # full_load không bị ảnh hưởng vì replace mode dùng
                # total-records (≥ data hiện có).
                if (
                    int(rows_written) == 0
                    and (r["sync_mode"] or "").lower() != "full_load"
                ):
                    continue
                updates.append((
                    now,
                    duration,
                    int(rows_written),
                    run_started_at,
                    seatunnel_job_id,
                    r["id"],
                ))

            if updates:
                await conn.executemany(
                    """
                    UPDATE pipeline_table_runs
                    SET status='success',
                        finished_at=$1,
                        duration_seconds=$2,
                        rows_read=$3,
                        rows_written=$3,
                        error_message=NULL,
                        started_at = COALESCE(started_at, $4),
                        seatunnel_job_id = COALESCE(seatunnel_job_id, $5)
                    WHERE id=$6
                      AND status NOT IN ('success', 'failed', 'canceled', 'skipped')
                    """,
                    updates,
                )
                counts = await conn.fetchrow(
                    """
                    SELECT
                        SUM(CASE WHEN status='success' THEN 1 ELSE 0 END) AS succeeded,
                        SUM(CASE WHEN status='failed' THEN 1 ELSE 0 END) AS failed
                    FROM pipeline_table_runs
                    WHERE run_id=$1::uuid
                    """,
                    run_id,
                )
                await conn.execute(
                    """
                    UPDATE pipeline_runs
                    SET tables_succeeded=$1, tables_failed=$2
                    WHERE id=$3::uuid
                    """,
                    int(counts["succeeded"] or 0),
                    int(counts["failed"] or 0),
                    run_id,
                )

            pending = max(0, len(table_rows) - len(updates))
            return CommittedRefreshResult(
                committed=len(updates),
                pending=pending,
                total=int(total or 0),
            )
        finally:
            await conn.close()
