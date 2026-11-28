"""Cross-pipeline reconciliation listing (added 2026-05-20).

The per-pipeline reconciliation grid lives on `/pipelines/{id}/reconciliation/logs`
(see `pipelines.py`). Operators asked for a top-level view that aggregates
across ALL pipelines + tables — useful when triaging "which sync broke
overnight" without clicking into each pipeline detail.

Mounted as a SEPARATE router (prefix `/reconciliation`) instead of being
added to the pipelines router because `/pipelines/reconciliation/logs`
would be shadowed by the existing `GET /pipelines/{pipeline_id}` route
(FastAPI matches by first registered + tries to parse 'reconciliation'
as a UUID, returning 422). Same reason `/pipelines/cdc/*` lives in its
own router file.
"""
from datetime import datetime, timedelta, timezone
from typing import Literal, Optional
from uuid import UUID

from fastapi import APIRouter, Depends, Query
from sqlalchemy import and_, case, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.permissions import require_roles
from app.models.pipeline import Pipeline
from app.models.pipeline_table import PipelineTable
from app.models.reconciliation_log import ReconciliationLog
from app.models.snapshot import SnapshotFile, SnapshotInstance
from app.models.user import User
from app.schemas.pipeline import (
    ReconciliationLogGlobalItem,
    ReconciliationLogGlobalListResponse,
    ReconciliationSummary,
)
from app.services.reconciliation_service import reconciliation_table_display_name

router = APIRouter(prefix="/reconciliation", tags=["reconciliation"])


# Status set kept narrow on purpose — anything outside this triple is a bug
# upstream (sensor must write one of these three). Validated at the query
# layer so a typo can't bypass the filter.
StatusFilter = Literal["MATCH", "UNMATCH", "ERROR"]


@router.get(
    "/logs",
    response_model=ReconciliationLogGlobalListResponse,
)
async def list_reconciliation_logs(
    pipeline_id: Optional[UUID] = Query(
        None,
        description="Restrict to one pipeline. Omit to list across all pipelines.",
    ),
    table: Optional[str] = Query(
        None,
        max_length=255,
        description="Substring match on table_name (case-insensitive).",
    ),
    status: Optional[StatusFilter] = Query(
        None,
        description="Only rows with this status. Set by KPI tile click.",
    ),
    pipeline_type: Optional[Literal["batch", "cdc", "snapshot"]] = Query(
        None,
        description="Restrict to Batch, CDC or Snapshot SSH. Omit to include all.",
    ),
    days: int = Query(
        30,
        ge=1,
        le=90,
        description="Lookback window in days. Capped at 90 (export pipeline_id-scoped CSV for longer ranges).",
    ),
    page: int = Query(1, ge=1),
    size: int = Query(50, ge=1, le=200),
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    """Cross-pipeline reconciliation log list + status summary counters.

    Returns a paginated slice of `reconciliation_log` rows joined with
    `pipelines.name` so the global grid can render the pipeline link
    inline. The summary counters are computed against the same filter
    window MINUS the `status` filter — so clicking a KPI tile only
    changes which rows render, not the tile values themselves
    (otherwise the active tile would always equal `total`).
    """
    cutoff = datetime.now(timezone.utc) - timedelta(days=days)

    # Build base predicates shared by both the items query and the summary
    # aggregation. Status filter is applied to items only — summary stays
    # invariant under tile clicks.
    base_preds = [ReconciliationLog.log_time >= cutoff]
    if pipeline_id is not None:
        base_preds.append(ReconciliationLog.pipeline_id == pipeline_id)
    if table:
        needle = table.lower()
        source_fqn = func.lower(
            func.concat(
                func.coalesce(PipelineTable.source_schema, ""),
                ".",
                PipelineTable.source_table,
            )
        )
        base_preds.append(
            or_(
                func.lower(ReconciliationLog.table_name).contains(needle),
                ReconciliationLog.pipeline_table_id.in_(
                    select(PipelineTable.id).where(
                        or_(
                            func.lower(PipelineTable.source_table).contains(needle),
                            func.lower(PipelineTable.sink_table).contains(needle),
                            func.lower(
                                func.coalesce(PipelineTable.source_schema, "")
                            ).contains(needle),
                            source_fqn.contains(needle),
                        )
                    )
                ),
            )
        )
    if pipeline_type and pipeline_type != "snapshot":
        # Restrict to pipelines of the requested type via subquery so the
        # filter applies to BOTH the summary aggregation and the items
        # list (same semantics as the existing `pipeline_id` filter).
        base_preds.append(
            ReconciliationLog.pipeline_id.in_(
                select(Pipeline.id).where(Pipeline.pipeline_type == pipeline_type)
            )
        )
    elif pipeline_type == "snapshot":
        # Snapshot reconciliation is stored per CSV in snapshot_files and is
        # merged below; suppress regular Batch/CDC rows for this filter.
        base_preds.append(ReconciliationLog.id.is_(None))

    # ── Regular Batch/CDC summary + items ───────────────────────────────
    item_preds = list(base_preds)
    if status is not None:
        item_preds.append(ReconciliationLog.status == status)

    regular_summary_row = (
        await db.execute(
            select(
                func.count().label("total"),
                func.count(case((ReconciliationLog.status == "MATCH", 1))).label(
                    "match"
                ),
                func.count(
                    case((ReconciliationLog.status == "UNMATCH", 1))
                ).label("unmatch"),
                func.count(case((ReconciliationLog.status == "ERROR", 1))).label(
                    "error"
                ),
            ).where(*base_preds)
        )
    ).one()
    regular_total = int(
        (
            await db.execute(
                select(func.count()).select_from(ReconciliationLog).where(*item_preds)
            )
        ).scalar_one()
        or 0
    )

    # To produce an exact page after merging two independently sorted stores,
    # it is sufficient to fetch the first page*size rows from each store.
    fetch_limit = page * size
    items_stmt = (
        select(ReconciliationLog, Pipeline, PipelineTable)
        .join(Pipeline, ReconciliationLog.pipeline_id == Pipeline.id)
        .outerjoin(
            PipelineTable,
            or_(
                ReconciliationLog.pipeline_table_id == PipelineTable.id,
                and_(
                    ReconciliationLog.pipeline_table_id.is_(None),
                    PipelineTable.pipeline_id == ReconciliationLog.pipeline_id,
                    PipelineTable.sink_table == ReconciliationLog.table_name,
                ),
            ),
        )
        .where(*item_preds)
        .order_by(ReconciliationLog.log_time.desc())
        .limit(fetch_limit)
    )
    rows = (await db.execute(items_stmt)).all()

    items: list[ReconciliationLogGlobalItem] = []
    for log_row, pipe, pt in rows:
        # [2026-06-25] sink_table = bảng đích Iceberg, hiển thị song song
        # với table_name (source) trong cột "Bảng" của UI global recon.
        sink_table = (
            pt.sink_table if pt is not None
            else pipe.sink_table
        )
        item = ReconciliationLogGlobalItem(
            id=log_row.id,
            log_time=log_row.log_time,
            system_name=log_row.system_name,
            table_name=reconciliation_table_display_name(
                pipe, pt, log_row.table_name
            ),
            sink_table=sink_table,
            pipeline_table_id=log_row.pipeline_table_id,
            count_source=log_row.count_source,
            count_dest=log_row.count_dest,
            diff_count=log_row.diff_count,
            status=log_row.status,
            error_message=log_row.error_message,
            flag_scheduled=log_row.flag_scheduled,
            flag_backfill=log_row.flag_backfill,
            duration_ms=log_row.duration_ms,
            comparison_mode=log_row.comparison_mode,
            pipeline_id=log_row.pipeline_id,
            pipeline_name=pipe.name,
            pipeline_type=pipe.pipeline_type or "batch",
        )
        items.append(item)

    # Snapshot SSH owns its reconciliation lifecycle and therefore does not
    # create reconciliation_log rows. Merge terminal per-file observations so
    # the global tab is truly the long-term audit view for every ingest kind.
    snapshot_items: list[ReconciliationLogGlobalItem] = []
    if pipeline_type in (None, "snapshot"):
        snapshot_base_preds = [
            SnapshotInstance.observed_at >= cutoff,
            SnapshotFile.state.in_(
                ("reconciled", "mismatch", "load_failed", "invalid", "missing")
            ),
        ]
        if pipeline_id is not None:
            snapshot_base_preds.append(SnapshotInstance.pipeline_id == pipeline_id)
        if table:
            snapshot_base_preds.append(
                func.lower(SnapshotFile.source_table).contains(table.lower())
            )
        snapshot_item_preds = list(snapshot_base_preds)
        if status == "MATCH":
            snapshot_item_preds.append(SnapshotFile.state == "reconciled")
        elif status == "UNMATCH":
            snapshot_item_preds.append(SnapshotFile.state == "mismatch")
        elif status == "ERROR":
            snapshot_item_preds.append(
                SnapshotFile.state.in_(("load_failed", "invalid", "missing"))
            )

        snapshot_summary_row = (
            await db.execute(
                select(
                    func.count().label("total"),
                    func.count(case((SnapshotFile.state == "reconciled", 1))).label(
                        "match"
                    ),
                    func.count(case((SnapshotFile.state == "mismatch", 1))).label(
                        "unmatch"
                    ),
                    func.count(
                        case(
                            (
                                SnapshotFile.state.in_(
                                    ("load_failed", "invalid", "missing")
                                ),
                                1,
                            )
                        )
                    ).label("error"),
                )
                .select_from(SnapshotFile)
                .join(
                    SnapshotInstance,
                    SnapshotFile.snapshot_id == SnapshotInstance.id,
                )
                .join(Pipeline, SnapshotInstance.pipeline_id == Pipeline.id)
                .where(*snapshot_base_preds)
            )
        ).one()
        snapshot_total = int(
            (
                await db.execute(
                    select(func.count())
                    .select_from(SnapshotFile)
                    .join(
                        SnapshotInstance,
                        SnapshotFile.snapshot_id == SnapshotInstance.id,
                    )
                    .join(Pipeline, SnapshotInstance.pipeline_id == Pipeline.id)
                    .where(*snapshot_item_preds)
                )
            ).scalar_one()
            or 0
        )
        snapshot_rows = (
            await db.execute(
                select(SnapshotFile, SnapshotInstance, Pipeline)
                .join(SnapshotInstance, SnapshotFile.snapshot_id == SnapshotInstance.id)
                .join(Pipeline, SnapshotInstance.pipeline_id == Pipeline.id)
                .where(*snapshot_item_preds)
                .order_by(SnapshotFile.updated_at.desc())
                .limit(fetch_limit)
            )
        ).all()
        status_map = {
            "reconciled": "MATCH",
            "mismatch": "UNMATCH",
            "load_failed": "ERROR",
            "invalid": "ERROR",
            "missing": "ERROR",
        }
        for file_row, snapshot_row, pipe in snapshot_rows:
            cfg = pipe.snapshot_config if isinstance(pipe.snapshot_config, dict) else {}
            source_code = str(cfg.get("source_code") or "SRC")
            sink_table = f"{source_code}_PUBLIC_{file_row.source_table.upper()}"
            item_status = status_map[file_row.state]
            current_rows = (file_row.file_metadata or {}).get("current_rows")
            count_dest = int(current_rows) if current_rows is not None else None
            diff_count = (
                int(file_row.row_count) - count_dest
                if file_row.row_count is not None and count_dest is not None
                else None
            )
            snapshot_items.append(
                ReconciliationLogGlobalItem(
                    id=file_row.id,
                    log_time=file_row.updated_at,
                    system_name="Snapshot SSH",
                    table_name=file_row.source_table,
                    sink_table=sink_table,
                    pipeline_table_id=None,
                    count_source=file_row.row_count,
                    count_dest=count_dest,
                    diff_count=diff_count,
                    status=item_status,
                    error_message=file_row.error_message,
                    flag_scheduled=False,
                    flag_backfill=False,
                    duration_ms=None,
                    comparison_mode="transport_count",
                    pipeline_id=snapshot_row.pipeline_id,
                    pipeline_name=pipe.name,
                    pipeline_type="snapshot",
                )
            )

    else:
        snapshot_summary_row = None
        snapshot_total = 0

    snapshot_summary = (
        {
            "total": int(snapshot_summary_row.total or 0),
            "match": int(snapshot_summary_row.match or 0),
            "unmatch": int(snapshot_summary_row.unmatch or 0),
            "error": int(snapshot_summary_row.error or 0),
        }
        if snapshot_summary_row
        else {"total": 0, "match": 0, "unmatch": 0, "error": 0}
    )
    summary = ReconciliationSummary(
        total=int(regular_summary_row.total or 0) + snapshot_summary["total"],
        match=int(regular_summary_row.match or 0) + snapshot_summary["match"],
        unmatch=int(regular_summary_row.unmatch or 0) + snapshot_summary["unmatch"],
        error=int(regular_summary_row.error or 0) + snapshot_summary["error"],
    )
    combined = items + snapshot_items
    combined.sort(key=lambda item: item.log_time, reverse=True)
    total = regular_total + snapshot_total
    start = (page - 1) * size
    items = combined[start : start + size]

    return ReconciliationLogGlobalListResponse(
        items=items,
        summary=summary,
        total=total,
        page=page,
        size=size,
    )
