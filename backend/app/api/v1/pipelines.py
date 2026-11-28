"""Pipeline endpoints: /pipelines (M2-B + M2-D Phase 3.1).

RBAC theo docs/03_RBAC_VA_API_CONTRACT.md (M2 row):
- Admin: full CRUD + Trigger + Delete
- DE:    CRUD + Trigger
- DA / Business: 403 (toàn bộ)
"""
from datetime import datetime, timezone
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request, status
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.database import get_db
from app.core.exceptions import NotFoundException, ValidationException
from app.core.permissions import require_roles
from app.integrations.dagster_client import DagsterClientError
from app.middleware.rate_limit import limiter
from app.models.user import User
from app.repositories.catalog_repository import SourceTableCacheRepository
from app.repositories.connection_repository import ConnectionRepository
from app.repositories.pipeline_repository import PipelineRepository
from app.repositories.pipeline_run_repository import PipelineRunRepository
from app.repositories.pipeline_table_repository import (
    PipelineTableRepository,
    PipelineTableRunRepository,
)
from app.repositories.snapshot_repository import SnapshotRepository
from app.schemas.pipeline import (
    BatchSchemaDriftAcceptRequest,
    BatchSchemaDriftChangeResponse,
    BatchSchemaDriftReviewResponse,
    DetectIncrementalRequest,
    ProbeWatermarkRequest,
    ProbeWatermarkResponse,
    DetectIncrementalResponse,
    ExpandedTable,
    ExpandPatternRequest,
    ExpandPatternResponse,
    GlobalRunItem,
    GlobalRunListResponse,
    MappingPreviewRow,
    PipelineCreate,
    PipelineListResponse,
    PipelineMetricsResponse,
    PipelineResponse,
    PipelineRunListResponse,
    PipelineRunLogsResponse,
    PipelineRunResponse,
    PipelineSourceCountResponse,
    PipelineSubRunListResponse,
    PipelineSubRunSummary,
    PipelineTableLastStatus,
    PipelineTableResponse,
    PipelineTableRunResponse,
    PipelineTablesLastStatusResponse,
    PipelineTriggerRequest,
    PipelineTriggerResponse,
    PipelineTriggerTablesRequest,
    PipelineUpdate,
    SchedulePreviewRequest,
    PreviewMappingRequest,
    PreviewMappingResponse,
    ReconciliationLogItem,
    ReconciliationLogListResponse,
    ReconRuleCreate,
    ReconRuleListResponse,
    ReconRuleOut,
    ReconRuleTestRequest,
    ReconRuleTestResult,
    ReconRuleUpdate,
    SinkCollisionItem,
    SinkCollisionResponse,
)
from app.schemas.snapshot import (
    SnapshotFileResponse,
    SnapshotListResponse,
    SnapshotObservationCreate,
    SnapshotResponse,
    SnapshotRunRequest,
    SnapshotRunResponse,
    SnapshotSummaryResponse,
)
from app.services.incremental_detector import IncrementalDetector
from app.services.oracle_index_health import ensure_index_health
from app.services.batch_drift_service import BatchDriftReview, BatchDriftService
from app.modules.audit.service import AuditService
from app.services.mapping_rules import preview_mapping as apply_preview_mapping
from app.services.pipeline_metrics_service import PipelineMetricsService
from app.services.pipeline_run_service import PipelineRunService
from app.services.pipeline_service import PipelineService
from app.services.pipeline_source_inspector import PipelineSourceInspector
from app.services.snapshot_service import SnapshotService

router = APIRouter(prefix="/pipelines", tags=["pipelines"])


@router.post("/schedule-preview")
async def preview_schedule(
    payload: SchedulePreviewRequest,
    _: User = Depends(require_roles("admin", "de")),
):
    from app.services.batch_schedule import next_occurrences
    return {"timezone": settings.APP_TIMEZONE, "occurrences": next_occurrences(payload.cron_expression)}


def _svc(db: AsyncSession) -> PipelineService:
    return PipelineService(
        PipelineRepository(db),
        ConnectionRepository(db),
    )


def _enrich_pipe(pipe, latest_run, tables=None) -> PipelineResponse:
    """[D-031][D-028] Build PipelineResponse từ ORM + inject latest_run_* + tables.

    `tables`: list[PipelineTable] ORM rows (caller fetch sẵn — single hoặc bulk).
    None → tables=[] (chỉ dùng cho legacy/test path không cần multi-table).
    """
    base = PipelineResponse.model_validate(pipe)
    updates: dict = {}
    if latest_run is not None:
        updates["latest_run_id"] = latest_run.id
        updates["latest_run_status"] = latest_run.status
        updates["latest_run_started_at"] = latest_run.started_at
    if tables is not None:
        updates["tables"] = [PipelineTableResponse.model_validate(t) for t in tables]
    if not updates:
        return base
    return base.model_copy(update=updates)


def _run_svc(db: AsyncSession) -> PipelineRunService:
    return PipelineRunService(
        PipelineRunRepository(db),
        PipelineRepository(db),
        ConnectionRepository(db),
        table_repo=PipelineTableRepository(db),
        table_run_repo=PipelineTableRunRepository(db),
        # [D-033] Lazy pipeline trigger cần cache repo để expand pattern.
        cache_repo=SourceTableCacheRepository(db),
    )


def _snapshot_svc(db: AsyncSession) -> SnapshotService:
    return SnapshotService(
        SnapshotRepository(db),
        PipelineRepository(db),
        ConnectionRepository(db),
    )


def _snapshot_response(snapshot, files) -> SnapshotResponse:
    return SnapshotResponse.model_validate(snapshot).model_copy(
        update={
            "files": [SnapshotFileResponse.model_validate(item) for item in files]
        }
    )


def _batch_drift_response(
    pipe, review: BatchDriftReview
) -> BatchSchemaDriftReviewResponse:
    changes: list[BatchSchemaDriftChangeResponse] = []
    for change in review.changes:
        table = change.table
        version = int(table.sink_version or 1)
        current_target = (
            table.sink_table
            if version <= 1
            else f"{table.sink_table}_v{version}"
        )
        next_target = f"{table.sink_table}_v{version + 1}"
        physical_target = (
            next_target
            if next_target in review.versioned_targets
            else current_target
        )
        changes.append(
            BatchSchemaDriftChangeResponse(
                table_id=table.id,
                source_schema=table.source_schema,
                source_table=table.source_table,
                sink_table=table.sink_table,
                physical_sink_table=physical_target,
                sync_mode=table.sync_mode,
                change_type=change.change_type,
                column_name=change.column_name,
                severity=change.severity,
                from_type=change.from_type,
                to_type=change.to_type,
                message=change.message,
            )
        )
    return BatchSchemaDriftReviewResponse(
        pipeline_id=pipe.id,
        has_pending=review.has_pending,
        pipeline_status=pipe.status,
        checked_at=review.checked_at,
        fingerprint=review.fingerprint,
        changes=changes,
        can_accept=review.can_accept,
        blockers=review.blockers,
        versioned_targets=review.versioned_targets,
        requires_rebuild=bool(review.rebuild_table_ids),
        message=review.message,
    )


@router.get("", response_model=PipelineListResponse)
async def list_pipelines(
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=200),
    status_filter: str | None = Query(
        None, alias="status", pattern="^(draft|active|inactive)$"
    ),
    search: str | None = Query(None, max_length=200),
    # [D-053 2026-05-14] Advanced filters: sync_mode + source connection.
    # 'cdc' giữ trong regex (D-022) dù backend tạm reject — list filter cho
    # phép browse pipeline cũ nếu sau này hỗ trợ.
    sync_mode: str | None = Query(
        None, pattern="^(full_load|incremental|cdc)$"
    ),
    source_connection_id: str | None = Query(None),
    # Trạng thái lượt chạy gần nhất — ô "Đang chạy" / "Lỗi" trên danh sách.
    run_state: str | None = Query(None, pattern="^(running|failed)$"),
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    # [2026-05-20] Hard-code pipeline_type='batch'. Endpoint `/pipelines` chỉ
    # phục vụ tab Batch trên FE; CDC pipelines có endpoint riêng
    # `/pipelines/cdc`. Trước đây không filter nên cdc_accounts_stream lẫn
    # vào batch tab.
    items, total = await _svc(db).list(
        skip=(page - 1) * page_size,
        limit=page_size,
        status=status_filter,
        search=search,
        sync_mode=sync_mode,
        source_connection_id=source_connection_id,
        pipeline_type="batch",
        run_state=run_state,
    )
    pages = (total + page_size - 1) // page_size if total else 0
    pids = [p.id for p in items]
    # [D-031] Enrich latest_run_* qua 1 bulk query (DISTINCT ON).
    latest_map = await PipelineRunRepository(db).get_latest_map(pids)
    # [D-028] Bulk fetch tables (1 query).
    tables_map = await PipelineTableRepository(db).list_for_pipelines(pids)
    # [PERF 2026-06-10 audit] Strip `seatunnel_job_config` từ list response —
    # field này 5-10KB HOCON đã render mỗi pipeline (chứa toàn bộ source/sink
    # config). FE không bao giờ đọc trên list view (chỉ trên detail). Tránh
    # bloat O(N × 10KB) khi list 100+ pipelines.
    enriched = [
        _enrich_pipe(p, latest_map.get(p.id), tables_map.get(p.id, [])).model_copy(
            update={"seatunnel_job_config": None}
        )
        for p in items
    ]
    return PipelineListResponse(items=enriched, total=total, page=page, pages=pages)


@router.post("", response_model=PipelineResponse, status_code=status.HTTP_201_CREATED)
async def create_pipeline(
    body: PipelineCreate,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(require_roles("admin", "de")),
):
    pipe = await _svc(db).create(body, user.id)
    from app.services.pipeline_operations import record_revision
    await record_revision(db, pipe)
    # [D-028] Newly-created pipeline có tables (backfill 1-row hoặc N rows
    # nếu multi-table — service 3.5b sẽ insert nhiều).
    tables = await PipelineTableRepository(db).list_by_pipeline(pipe.id)
    return _enrich_pipe(pipe, None, tables)


# [D-053 P5 Phase 3.8 / 2026-05-14] Cross-pipeline sink collision pre-flight.
# Đặt TRƯỚC `/{pipeline_id}` để FastAPI không cố parse "sink-collisions" thành
# UUID. FE preflight and save/expand guards share the physical namespace.
# Ownership conflicts block saving, including claims by inactive pipelines.
@router.get("/sink-collisions", response_model=SinkCollisionResponse)
async def check_sink_collisions(
    sink_schema: str = Query(..., min_length=1, max_length=63),
    names: str = Query(
        ..., description="Comma-separated sink_table names (max 500 chars total)", max_length=8000
    ),
    exclude: UUID | None = Query(
        None, description="Pipeline ID để loại khỏi check (edit mode → self)"
    ),
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    """Check xem N sink_table tên đó đã được pipeline nào khác claim chưa.

    Idempotent + read-only. Empty `collisions[]` = an toàn deploy. FE wizard
    dùng cùng namespace vật lý với create/update. Xung đột quyền sở hữu
    chặn lưu cấu hình; không có tùy chọn ghi đè bảng của pipeline khác.
    """
    if settings.DATALAKE_DIALECT.lower() == "singlestore":
        from app.core.lakehouse_dsn import managed_lakehouse_database
        sink_schema = managed_lakehouse_database()
    name_list = [n.strip() for n in names.split(",") if n.strip()]
    # Dedup để query không phình to ở case pipeline có 100 bảng cùng tên repeated.
    name_list = list(dict.fromkeys(name_list))
    if not name_list:
        return SinkCollisionResponse(sink_schema=sink_schema, collisions=[])
    rows = await PipelineRepository(db).find_sink_collisions(
        sink_schema, name_list, exclude_pipeline_id=exclude
    )
    return SinkCollisionResponse(
        sink_schema=sink_schema,
        collisions=[
            SinkCollisionItem(sink_table=s, pipeline_id=pid, pipeline_name=pname)
            for s, pid, pname in rows
        ],
    )


# [D-056 / 2026-05-14 / Phase 3.7d] Smart Auto Incremental — detect + expand.
# Đặt TRƯỚC `/{pipeline_id}` để FastAPI không cố parse "detect-incremental" /
# "expand-pattern" thành UUID.
@router.post(
    "/detect-incremental", response_model=DetectIncrementalResponse
)
async def detect_incremental(
    body: DetectIncrementalRequest,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    """Gợi ý sync_mode + watermark per-table dựa trên metadata cache.

    Đọc `source_table_cache`. Bảng chưa crawl → trả `unknown_tables[]` để FE
    banner yêu cầu Crawl trước. [2026-10-13] Oracle tables the crawl has never
    index-checked (it checks only tables pipelines read) get one bounded
    index probe first, so the read plan shown is the one a run will use.
    """
    conn = await ConnectionRepository(db).get_by_id(body.connection_id)
    if conn is not None:
        await ensure_index_health(
            db, conn, [(t.source_schema, t.source_table) for t in body.tables],
            never_verified_only=True, budget_sec=10,
        )
    detector = IncrementalDetector(SourceTableCacheRepository(db))
    return await detector.detect(body)


@router.post("/probe-watermark", response_model=ProbeWatermarkResponse)
async def probe_watermark(
    body: ProbeWatermarkRequest,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    """Read a bounded sample of one candidate column and say what it is.

    Unlike `/detect-incremental`, which is pure metadata, this does touch the
    source — deliberately, because the question it answers cannot be answered
    from a name. It is the operator's own click, one column, capped at a few
    thousand rows with a hard timeout, so it stays nothing like the multi-minute
    scan the numeric guard is careful to keep off the Run button.

    Never raises on a source problem: a failed probe returns `ok: False` and the
    wizard carries on with its name-based suggestion.
    """
    from app.core.security import decrypt_password
    from app.services.codegen.watermark_probe import probe_watermark_column

    conn = await ConnectionRepository(db).get_by_id(body.connection_id)
    if not conn:
        raise HTTPException(404, "Kết nối không tồn tại")
    cached_tables = await SourceTableCacheRepository(db).list_by_pairs(
        body.connection_id, [(body.source_schema, body.source_table)],
    )
    cached_column = next(
        (
            col for cache in cached_tables for col in (cache.columns or [])
            if str(col.get("name", "")).casefold() == body.column.casefold()
        ),
        None,
    )
    return ProbeWatermarkResponse(
        **await probe_watermark_column(
            db_type=conn.db_type,
            params={
                "host": conn.host or "",
                "port": conn.port or 0,
                "service": conn.database_name,
                "database": conn.database_name,
                "user": conn.username or "",
                "password": decrypt_password(
                    conn.encrypted_password, conn.password_iv
                ),
            },
            schema=body.source_schema,
            table=body.source_table,
            column=body.column,
            cached_column=cached_column,
        )
    )


@router.post("/expand-pattern", response_model=ExpandPatternResponse)
async def expand_pattern(
    body: ExpandPatternRequest,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    """Pre-expand glob pattern → list bảng cụ thể (D-038 Step 5 pre-expand).

    Wizard pattern mode gọi trước Deploy để chạy detect-incremental trên
    list bảng concrete. Hard-cap 500 items (UI hiển thị banner 'sample
    only' nếu vượt).
    """
    rows = await SourceTableCacheRepository(db).match_pattern(
        body.connection_id,
        schema=body.schema_name,
        pattern=body.pattern,
        exclude=body.exclude,
    )
    # Cap 500 — pattern khớp 10K bảng thì FE không hiển thị nổi anyway, và
    # detect downstream cũng bị giới hạn (DetectIncrementalRequest max 500).
    # [Module4 P1-15 / 2026-05-19] Trả `truncated` + `cap` để FE hiển thị
    # banner "sample only" thay vì so sánh total > items.length (mơ hồ khi
    # cap thay đổi).
    cap = 500
    items = [
        ExpandedTable(schema_name=r.schema_name, table_name=r.table_name)
        for r in rows[:cap]
    ]
    return ExpandPatternResponse(
        items=items,
        total=len(rows),
        truncated=len(rows) > cap,
        cap=cap,
    )


class SourceSetPreviewRequest(BaseModel):
    connection_id: UUID
    source_set: dict
    sink_table: str | None = None
    period: str | None = None


# [OpenSpec 011] Before a source set is saved: which member tables the
# source has for one month, how they differ, and the column list the target
# gets. Đặt TRƯỚC `/{pipeline_id}`.
@router.post("/source-set/preview")
async def preview_source_set(
    body: SourceSetPreviewRequest,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    from app.services.source_set.preview import preview_source_set as run_preview

    conn = await ConnectionRepository(db).get_by_id(body.connection_id)
    if conn is None:
        raise NotFoundException("Kết nối nguồn không tồn tại")
    return await run_preview(conn, body.source_set, sink_table=body.sink_table, period=body.period)


class SourceSetMembersRequest(BaseModel):
    add: list[str] = []
    remove: list[str] = []
    # Never load these and stop warning about them (a schema that copies
    # others, CCS_KHD 22/10/2026).
    exclude: list[str] = []
    expected_empty: list[str] | None = None


@router.post("/{pipeline_id}/tables/{table_id}/source-set/members")
async def update_source_set_members(
    pipeline_id: UUID,
    table_id: UUID,
    body: SourceSetMembersRequest,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    """"Đưa vào" or "Bỏ qua" a schema the source added, without the wizard."""
    from app.services.source_set.config import edit_members

    table = await PipelineTableRepository(db).get_by_id(table_id)
    if table is None or table.pipeline_id != pipeline_id or not table.source_set:
        raise NotFoundException("Không tìm thấy bảng gộp trong pipeline này")
    try:
        table.source_set = edit_members(
            table.source_set, add=body.add, remove=body.remove, exclude=body.exclude,
            expected_empty=body.expected_empty,
        )
    except ValueError as exc:
        raise ValidationException(str(exc)) from exc
    await db.commit()
    return {"id": str(table.id), "source_set": table.source_set}


@router.post("/{pipeline_id}/tables/{table_id}/source-set/unblock")
async def unblock_source_set(
    pipeline_id: UUID,
    table_id: UUID,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin")),
):
    """Someone checked the serving table after an unknown publish outcome."""
    from app.models.pipeline_table import PipelineTable

    table = await db.get(PipelineTable, table_id)
    if table is None or table.pipeline_id != pipeline_id or not table.source_set:
        raise NotFoundException("Không tìm thấy bảng gộp trong pipeline này")
    state = dict(table.source_set_state or {})
    blocked = state.pop("blocked", None)
    if blocked:
        state.setdefault("unblocked", []).append({**blocked, "cleared_at": datetime.now(timezone.utc).isoformat()})
    table.source_set_state = state
    await db.commit()
    return {"id": str(table.id), "cleared": bool(blocked)}


# [D-038 Phase 3.7b] Preview mapping rules — KHÔNG cần pipeline tồn tại
# (gọi từ wizard Step 4 trước khi save). Đặt TRƯỚC `/{pipeline_id}` để
# FastAPI không cố parse "preview-mapping" thành UUID.
@router.post("/preview-mapping", response_model=PreviewMappingResponse)
async def preview_mapping_rules(
    body: PreviewMappingRequest,
    _: User = Depends(require_roles("admin", "de")),
):
    """Apply rules lên `source_tables[]` → trả max 5 cặp {source, sink}.

    Pure function — không hit DB, không hit source. Service tự skip rule
    malformed hoặc regex không hợp lệ (để live preview không vỡ khi user
    đang gõ dở)."""
    rules_dicts = [r.model_dump() for r in body.rules]
    rows = apply_preview_mapping(body.source_tables, rules_dicts, max_rows=5)
    return PreviewMappingResponse(
        previews=[MappingPreviewRow(**r) for r in rows],
        sink_schema=body.sink_schema,
    )


# [2026-06-23] Preview dynamic watermark expression (Jinja {{ run_date... }})
# — Step3Sync hiển thị live giá trị resolved cho user trước khi save. Literal
# path; register BEFORE `/{pipeline_id}`.
@router.post("/preview-watermark")
async def preview_watermark_expression(
    body: dict,
    _: User = Depends(require_roles("admin", "de")),
):
    """Resolve biểu thức watermark Jinja với run_date = today (server tz) →
    {is_dynamic, resolved, error}. Pure function; không hit DB."""
    from app.services.watermark_template import preview_watermark

    expression = (body or {}).get("expression") or ""
    return preview_watermark(expression)


# ─── Plan A D5: Global firehose — list runs across all pipelines ────────
# IMPORTANT: literal path; must register BEFORE `/{pipeline_id}` (else
# FastAPI tries to parse "runs" as a UUID).
@router.get("/runs", response_model=GlobalRunListResponse)
async def list_all_pipeline_runs(
    limit: int = Query(50, ge=1, le=200),
    cursor: str | None = Query(None, max_length=200),
    status_filter: str | None = Query(
        None,
        alias="status",
        description="Comma-separated list of statuses to filter "
        "(e.g. 'success,failed'). Empty → all statuses.",
    ),
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    """Cross-pipeline runs feed. Keyset cursor pagination — pass back
    `next_cursor` from the previous response to get the next page.

    Replaces the legacy hack of fetching `/pipelines` (page_size=200) and
    reading `latest_run_*` fields client-side, which only surfaced 1 run
    per pipeline. Operator's monitoring view now sees a true firehose.
    """
    statuses: list[str] | None = None
    if status_filter:
        statuses = [s.strip() for s in status_filter.split(",") if s.strip()]

    svc = _run_svc(db)
    try:
        rows, next_cursor = await svc.list_all_runs(
            limit=limit, cursor=cursor, statuses=statuses
        )
        # ISS-30: authoritative counters over the full filtered set so
        # the FE chips don't drift while operator pages the firehose.
        # Single GROUP BY query — cheap thanks to idx_runs_status_started
        # (migration 044). Done before aclose() so the same engine/session
        # is reused.
        status_counts = await svc.count_all_runs_by_status(statuses=statuses)
    finally:
        await svc.aclose()

    items = [
        GlobalRunItem(
            **PipelineRunResponse.model_validate(run).model_dump(),
            pipeline_name=name,
            pipeline_type=ptype,
        )
        for run, name, ptype in rows
    ]
    return GlobalRunListResponse(
        items=items, next_cursor=next_cursor, status_counts=status_counts
    )


@router.get("/{pipeline_id}", response_model=PipelineResponse)
async def get_pipeline(
    pipeline_id: UUID,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    pipe = await _svc(db).get(pipeline_id)
    latest = await PipelineRunRepository(db).get_latest_one(pipe.id)
    tables = await PipelineTableRepository(db).list_by_pipeline(pipe.id)
    return _enrich_pipe(pipe, latest, tables)


@router.get(
    "/{pipeline_id}/schema-drift",
    response_model=BatchSchemaDriftReviewResponse,
)
async def get_batch_schema_drift(
    pipeline_id: UUID,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    """Return the pending audit summary without touching the source DB."""
    pipe = await _svc(db).get(pipeline_id)
    tables = await PipelineTableRepository(db).list_by_pipeline(pipe.id)
    review = await BatchDriftService(db).pending_review(pipe, tables)
    return _batch_drift_response(pipe, review)


@router.post(
    "/{pipeline_id}/schema-drift/recheck",
    response_model=BatchSchemaDriftReviewResponse,
)
async def recheck_batch_schema_drift(
    pipeline_id: UUID,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    """Re-crawl only affected source tables and refresh the live diff."""
    pipe = await _svc(db).get(pipeline_id)
    conn = await ConnectionRepository(db).get_by_id(pipe.source_connection_id)
    if conn is None:
        raise NotFoundException("Connection nguồn của pipeline không tồn tại")
    tables = await PipelineTableRepository(db).list_by_pipeline(pipe.id)
    review = await BatchDriftService(db).recheck_pending(pipe, conn, tables)
    await db.flush()
    return _batch_drift_response(pipe, review)


@router.post(
    "/{pipeline_id}/schema-drift/accept",
    response_model=BatchSchemaDriftReviewResponse,
)
async def accept_batch_schema_drift(
    pipeline_id: UUID,
    body: BatchSchemaDriftAcceptRequest,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(require_roles("admin", "de")),
):
    """Accept the reviewed schema and resume without dropping old sink data."""
    pipe = await _svc(db).get(pipeline_id)
    conn = await ConnectionRepository(db).get_by_id(pipe.source_connection_id)
    if conn is None:
        raise NotFoundException("Connection nguồn của pipeline không tồn tại")
    tables = await PipelineTableRepository(db).list_by_pipeline(pipe.id)
    review = await BatchDriftService(db, AuditService(db)).accept_pending(
        pipe,
        conn,
        tables,
        expected_fingerprint=body.fingerprint,
        user_id=user.id,
    )
    await db.flush()
    response = _batch_drift_response(pipe, review)

    # A guarded rebuild is one operator action.  Once the exact live
    # fingerprint is accepted, automatically launch only the affected
    # full-load tables; the worker builds `_vN`, validates it and promotes it
    # without touching the serving table beforehand. Trigger persists an
    # auditable failed run if Dagster cannot launch; the accepted candidate
    # version then remains retryable through the existing failed-table flow.
    if review.rebuild_table_ids:
        rebuild_ids = set(review.rebuild_table_ids)
        rebuild_ordinals = sorted(
            table.ordinal for table in tables if table.id in rebuild_ids
        )
        if not rebuild_ordinals:
            raise ValidationException(
                "Không xác định được bảng cần tạo lại sau khi duyệt schema."
            )
        run_svc = _run_svc(db)
        launch_error: str | None = None
        try:
            try:
                run = await run_svc.enqueue(
                    pipe.id,
                    user.id,
                    reason="guarded schema rebuild",
                    triggered_by="manual",
                    table_ordinals=rebuild_ordinals,
                    table_ids=sorted(rebuild_ids),
                )
            except DagsterClientError as exc:
                # trigger() has crossed its durability boundary in this case:
                # acceptance and a failed audit run are already committed.
                # Returning a truthful 200 response prevents the UI from
                # claiming that schema acceptance failed when only launch did.
                run = await PipelineRunRepository(db).get_latest_one(pipe.id)
                if run is None or run.status != "failed":
                    raise
                launch_error = exc.message
        finally:
            await run_svc.aclose()
        if launch_error:
            message = (
                "Đã duyệt schema mới nhưng chưa khởi động được lần tạo lại. "
                "Lần chạy lỗi đã được lưu; mở tab Lần chạy và chọn “Chạy lại "
                "bảng lỗi”. Bảng đang phục vụ vẫn giữ nguyên."
            )
        else:
            message = (
                "Đã duyệt schema mới và bắt đầu tạo lại an toàn "
                f"{len(rebuild_ordinals)} bảng bị ảnh hưởng. Bảng đang "
                "phục vụ vẫn được giữ nguyên cho tới khi đối soát đạt."
            )
        response = response.model_copy(
            update={
                "rebuild_run_id": run.id,
                "rebuild_run_status": run.status,
                "message": message,
            }
        )
    return response


@router.get(
    "/{pipeline_id}/snapshots", response_model=SnapshotListResponse
)
async def list_snapshot_observations(
    pipeline_id: UUID,
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
    state: str | None = Query(None, max_length=32),
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    """List direct Snapshot SSH synchronization outcomes, newest first, one page."""
    items, total, files_map = await _snapshot_svc(db).list(
        pipeline_id, limit=limit, offset=offset, state=state
    )
    return SnapshotListResponse(
        items=[_snapshot_response(x, files_map.get(x.id, [])) for x in items],
        total=total,
    )


@router.post(
    "/{pipeline_id}/snapshots/observations",
    response_model=SnapshotResponse,
)
async def upsert_snapshot_observation(
    pipeline_id: UUID,
    body: SnapshotObservationCreate,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    """Idempotently record a snapshot outcome (also kept for legacy reporter compatibility)."""
    snapshot, files = await _snapshot_svc(db).upsert_observation(
        pipeline_id, body
    )
    return _snapshot_response(snapshot, files)


@router.post(
    "/{pipeline_id}/snapshots/run",
    response_model=SnapshotRunResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
async def run_snapshot_direct(
    pipeline_id: UUID,
    body: SnapshotRunRequest,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(require_roles("admin", "de")),
):
    """Queue a worker on .97 to read the selected Snapshot SSH source."""
    job_id, message = await _snapshot_svc(db).queue_run(
        pipeline_id,
        snapshot_key=body.snapshot_key,
        force=body.force,
        source_tables=body.source_tables,
        user_id=user.id,
    )
    return SnapshotRunResponse(job_id=job_id, message=message)


@router.get(
    "/{pipeline_id}/snapshot-summary", response_model=SnapshotSummaryResponse
)
async def get_snapshot_summary(
    pipeline_id: UUID,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    from app.services.hrm_notifications import hrm_telegram_ready
    from app.schemas.snapshot import SnapshotLatestRunResponse

    (
        latest,
        files,
        total,
        counts,
        conn,
        latest_run,
        config,
    ) = await _snapshot_svc(db).summary(pipeline_id)
    elapsed_seconds = 0
    records_per_second = 0.0
    if latest_run and latest_run.started_at:
        ended_at = latest_run.finished_at or datetime.now(timezone.utc)
        elapsed_seconds = max(
            0, int((ended_at - latest_run.started_at).total_seconds())
        )
        if elapsed_seconds:
            records_per_second = round(
                max(latest_run.rows_read or 0, latest_run.rows_written or 0)
                / elapsed_seconds,
                1,
            )
    return SnapshotSummaryResponse(
        pipeline_id=pipeline_id,
        target_database=config.target_database,
        raw_database=config.raw_database or config.target_database,
        raw_table_name_mode=config.raw_table_name_mode,
        source_code=config.source_code,
        total=total,
        by_state=counts,
        connection_ready=bool(
            conn.encrypted_password
            and conn.password_iv
            and conn.last_test_status == "success"
        ),
        connection_status=conn.last_test_status,
        # A pipeline that does not notify has nothing to wait for.
        telegram_ready=(not config.notify_telegram) or await hrm_telegram_ready(db),
        latest_run=(
            SnapshotLatestRunResponse(
                id=latest_run.id,
                run_number=latest_run.run_number,
                status=latest_run.status,
                triggered_by=latest_run.triggered_by,
                started_at=latest_run.started_at,
                finished_at=latest_run.finished_at,
                heartbeat_at=latest_run.heartbeat_at,
                elapsed_seconds=elapsed_seconds,
                records_per_second=records_per_second,
                rows_read=latest_run.rows_read or 0,
                rows_written=latest_run.rows_written or 0,
                rows_errored=latest_run.rows_errored or 0,
                total_tables=latest_run.total_tables or 0,
                tables_succeeded=latest_run.tables_succeeded or 0,
                tables_failed=latest_run.tables_failed or 0,
                error_message=latest_run.error_message,
                details=latest_run.run_metadata or {},
            )
            if latest_run
            else None
        ),
        latest=_snapshot_response(latest, files) if latest else None,
    )


@router.get("/{pipeline_id}/watermark-current")
async def get_current_watermark(
    pipeline_id: UUID,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    """[2026-06-11] MAX(watermark_column) hiện tại ở bảng đích cho mỗi bảng
    incremental — FE auto-điền "Mốc bắt đầu" khi chuyển full_load→incremental
    (đặt = MAX hiện có → lần đầu chỉ nạp ngày mới, không nhân đôi). Read-only.

    [2026-06-23] Trả thêm `status` per sink: missing/empty/present/unknown để
    FE phân biệt "bảng chưa tạo" vs "bảng rỗng" và gợi ý dynamic preset thay
    vì chỉ báo "không đọc được MAX".

    [2026-06-24] Trả thêm `value_kind` (yyyymmdd/yyyymm/iso_date/iso_datetime/
    integer/unknown) + `suggested_backfill_from` — FE backfill dialog dùng để
    default ô "Từ" ĐÚNG format watermark từng bảng (KHÔNG còn hardcode YYYYMMDD
    sai cho MO_KEY/timestamp). Ưu tiên current_max; fallback resolve
    `watermark_initial` (literal hoặc Jinja); cuối cùng heuristic theo
    `value_kind` + run_date.
    """
    from app.services.starrocks_watermark import (
        default_value_for_kind,
        detect_value_kind,
        query_watermark_with_status,
    )
    from app.services.watermark_template import (
        is_dynamic_watermark,
        parse_watermark_window,
        render_watermark,
    )
    from app.templating.sql_render import SqlRenderError

    pipe = await _svc(db).get(pipeline_id)
    tables = await PipelineTableRepository(db).list_by_pipeline(pipe.id)
    eligible_tables = [
        t for t in tables
        if (t.sync_mode or pipe.sync_mode) == "incremental" and t.watermark_column
    ]
    sink_ns = pipe.sink_database or pipe.sink_schema or "raw"
    targets = [
        (sink_ns, t.sink_table, t.watermark_column)
        for t in eligible_tables
    ]
    results = await query_watermark_with_status(targets)
    sync_state = pipe.last_sync_state if isinstance(pipe.last_sync_state, dict) else {}
    committed_tables = sync_state.get("tables", {})
    if not isinstance(committed_tables, dict):
        committed_tables = {}

    def _resolve_initial(expr: str | None) -> str | None:
        """Render watermark_initial → giá trị literal (point hoặc lo của
        range). None nếu không resolve được / không set."""
        if not expr:
            return None
        try:
            rng = parse_watermark_window(expr)
            if rng is not None:
                return rng[0]  # lo của range
            if is_dynamic_watermark(expr):
                return render_watermark(expr)
            return expr
        except (SqlRenderError, ValueError):
            return None

    out_tables = []
    for t in eligible_tables:
        r = results.get(t.sink_table, {})
        current_max = r.get("current_max")
        status = r.get("status", "unknown")
        committed_entry = committed_tables.get(t.sink_table, {})
        committed_checkpoint = (
            committed_entry.get("last_watermark")
            if isinstance(committed_entry, dict)
            else None
        )
        if committed_checkpoint is not None:
            committed_checkpoint = str(committed_checkpoint)
        # The last run landed rows but could not read MAX() back, so this
        # checkpoint is older than the data. The next run deletes the overlap
        # before reloading it; surfacing the reason keeps that from looking
        # like an unexplained re-read.
        cursor_commit_error = (
            committed_entry.get("watermark_error")
            if isinstance(committed_entry, dict)
            else None
        )
        kind = detect_value_kind(current_max, t.watermark_column)
        # Default cho ô "Từ" (single-point backfill phổ biến nhất):
        #   1. current_max nếu sink có data → user re-do partition mới nhất
        #   2. resolve(watermark_initial) nếu sink rỗng + có mốc bắt đầu
        #   3. heuristic theo value_kind + run_date
        suggested = current_max
        if not suggested:
            suggested = _resolve_initial(getattr(t, "watermark_initial", None))
        if not suggested:
            suggested = default_value_for_kind(kind) or None
        # A physical target can be dropped/emptied without clearing the
        # control-plane checkpoint. A normal incremental run would still use
        # ``> committed_checkpoint`` and silently write zero rows. Expose the
        # inconsistency explicitly so the UI can block the misleading normal
        # run and prefill a bounded recovery backfill.
        recovery_required = bool(
            committed_checkpoint and status in {"missing", "empty"}
        )
        initial = getattr(t, "watermark_initial", None)
        if committed_checkpoint:
            effective_next_condition = (
                f"{t.watermark_column} > {committed_checkpoint}"
            )
        elif initial:
            effective_next_condition = f"{t.watermark_column} >= {initial}"
        else:
            effective_next_condition = None
        out_tables.append({
            "sink_table": t.sink_table,
            "source_table": t.source_table,
            "watermark_column": t.watermark_column,
            "current_max": current_max,
            "status": status,
            # NEW [2026-06-24]
            "value_kind": kind,
            "suggested_backfill_from": suggested,
            "suggested_backfill_to": (
                committed_checkpoint if recovery_required else None
            ),
            "watermark_initial": initial,
            "committed_checkpoint": committed_checkpoint,
            "effective_next_condition": effective_next_condition,
            "recovery_required": recovery_required,
            "cursor_commit_error": cursor_commit_error,
        })
    return {"tables": out_tables}


@router.put("/{pipeline_id}", response_model=PipelineResponse)
async def update_pipeline(
    pipeline_id: UUID,
    body: PipelineUpdate,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    pipe = await _svc(db).update(pipeline_id, body)
    latest = await PipelineRunRepository(db).get_latest_one(pipe.id)
    tables = await PipelineTableRepository(db).list_by_pipeline(pipe.id)
    return _enrich_pipe(pipe, latest, tables)


@router.delete("/{pipeline_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_pipeline(
    pipeline_id: UUID,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    await _svc(db).delete(pipeline_id)
    return None


# ─── Phase 3.8 (D-053 Amended): Detail Overview metrics ──────────────────
@router.get("/{pipeline_id}/metrics", response_model=PipelineMetricsResponse)
async def get_pipeline_metrics(
    pipeline_id: UUID,
    window: str = Query("7d", description="Window: 1d | 7d | 30d"),
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    """Aggregate metrics cho 4 MetricCards trên Tab Overview Pipeline Detail.

    Returns success_rate / last_success / avg_duration + trend / next_run.
    Pipeline chưa có run nào → trả 0/null, không 404."""
    svc = PipelineMetricsService(
        PipelineRepository(db),
        PipelineRunRepository(db),
    )
    return await svc.get_metrics(pipeline_id, window)


# ─── M2-D: Trigger + Runs + Logs ─────────────────────────────────────────
@router.post(
    "/{pipeline_id}/trigger",
    response_model=PipelineTriggerResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
async def trigger_pipeline(
    pipeline_id: UUID,
    body: PipelineTriggerRequest = PipelineTriggerRequest(),
    db: AsyncSession = Depends(get_db),
    user: User = Depends(require_roles("admin", "de")),
):
    """Queue pipeline preparation in Dagster and return the durable run row.

    Source metadata, drift/profile checks and HOCON generation execute in the
    worker; the HTTP path returns while the run is still ``queued``.
    """
    svc = _run_svc(db)
    try:
        run = await svc.enqueue(
            pipeline_id,
            user.id,
            reason=body.reason,
            backfill_from=body.backfill_from,
            backfill_to=body.backfill_to,
            backfill_tables=body.backfill_tables,
        )
    finally:
        await svc.aclose()
    return PipelineTriggerResponse(
        run_id=run.id,
        dagster_run_id=run.dagster_run_id,
        status=run.status,
    )


@router.post(
    "/{pipeline_id}/trigger-tables",
    response_model=PipelineTriggerResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
async def trigger_pipeline_tables(
    pipeline_id: UUID,
    body: PipelineTriggerTablesRequest,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(require_roles("admin", "de")),
):
    """Submit a run for only the selected current pipeline_tables rows.

    Unlike watermark backfill, this works for full_load tables too. The run
    service already owns subset HOCON generation via `table_ordinals`; this
    endpoint just validates table ownership and maps stable table IDs to
    ordinals.
    """
    table_repo = PipelineTableRepository(db)
    tables = await table_repo.list_by_pipeline(pipeline_id)
    by_id = {t.id: t for t in tables}
    requested_ids = list(dict.fromkeys(body.table_ids))
    missing = [tid for tid in requested_ids if tid not in by_id]
    if missing:
        raise ValidationException(
            "Một hoặc nhiều bảng không thuộc pipeline hiện tại: "
            + ", ".join(str(tid) for tid in missing[:5])
        )
    selected = [by_id[tid] for tid in requested_ids]
    if not selected:
        raise ValidationException("Chọn ít nhất một bảng để chạy lại.")

    svc = _run_svc(db)
    try:
        run = await svc.enqueue(
            pipeline_id,
            user.id,
            reason=body.reason or "manual selected table run",
            triggered_by="manual",
            table_ordinals=sorted({t.ordinal for t in selected}),
            table_ids=[t.id for t in selected],
        )
    finally:
        await svc.aclose()
    return PipelineTriggerResponse(
        run_id=run.id,
        dagster_run_id=run.dagster_run_id,
        status=run.status,
    )


@router.get("/{pipeline_id}/runs", response_model=PipelineRunListResponse)
async def list_pipeline_runs(
    pipeline_id: UUID,
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=200),
    status_filter: str | None = Query(None, alias="status"),
    since: datetime | None = Query(None),
    until: datetime | None = Query(None),
    order: str = Query("desc", pattern="^(asc|desc)$"),
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    """List runs (no sub-runs eagerly loaded).

    Per-table drill-down phải gọi `/runs/{run_id}/sub-runs/summary` riêng khi
    user expand. Tránh N×M payload với pipeline 100K bảng × 20 runs/page.
    """
    from app.schemas.pipeline import RUN_STATUSES

    if status_filter is not None and status_filter not in RUN_STATUSES:
        raise ValidationException("Trạng thái lần chạy không hợp lệ.")
    if any(value is not None and value.tzinfo is None for value in (since, until)):
        raise ValidationException("Thời gian lọc phải có múi giờ.")
    if since and until and since >= until:
        raise ValidationException("Thời gian bắt đầu phải trước thời gian kết thúc.")
    items, total = await _run_svc(db).list_runs(
        pipeline_id, skip=(page - 1) * page_size, limit=page_size,
        status=status_filter, since=since, until=until, oldest_first=order == "asc",
    )
    pages = (total + page_size - 1) // page_size if total else 0
    return PipelineRunListResponse(
        items=[PipelineRunResponse.model_validate(r) for r in items],
        total=total,
        page=page,
        pages=pages,
    )


@router.get(
    "/{pipeline_id}/runs/{run_id}/sub-runs/summary",
    response_model=PipelineSubRunSummary,
)
async def get_run_sub_runs_summary(
    pipeline_id: UUID,
    run_id: UUID,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    """Aggregate counts per status + top 10 failures cho 1 run.

    UI fetch lazy khi user expand chevron. Bounded payload (≤ 10 failures +
    dict counts) — không bị bloat ở scale 1K+ tables.
    """
    if not await PipelineRunRepository(db).get_scoped(pipeline_id, run_id):
        raise NotFoundException(
            f"Run {run_id} không thuộc pipeline {pipeline_id}"
        )
    payload = await PipelineTableRunRepository(db).summary_for_run(run_id)
    return PipelineSubRunSummary(
        run_id=payload["run_id"],
        total=payload["total"],
        by_status=payload["by_status"],
        top_failures=[
            PipelineTableRunResponse.model_validate(f)
            for f in payload["top_failures"]
        ],
    )


@router.get(
    "/{pipeline_id}/runs/{run_id}/sub-runs",
    response_model=PipelineSubRunListResponse,
)
async def list_run_sub_runs(
    pipeline_id: UUID,
    run_id: UUID,
    status_filter: str | None = Query(
        None,
        alias="status",
        pattern="^(pending|running|success|failed|partial_success|canceling|canceled)$",
    ),
    page: int = Query(1, ge=1),
    page_size: int = Query(100, ge=1, le=500),
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    """Paginated browse sub-runs cho dedicated page (virtual scroll).

    Hard-cap page_size=500. FE virtual scroll dùng cursor `page`.
    """
    if not await PipelineRunRepository(db).get_scoped(pipeline_id, run_id):
        raise NotFoundException(
            f"Run {run_id} không thuộc pipeline {pipeline_id}"
        )
    items, total = await PipelineTableRunRepository(db).list_paginated(
        run_id,
        status=status_filter,
        skip=(page - 1) * page_size,
        limit=page_size,
    )
    pages = (total + page_size - 1) // page_size if total else 0
    return PipelineSubRunListResponse(
        items=[PipelineTableRunResponse.model_validate(s) for s in items],
        total=total,
        page=page,
        pages=pages,
    )


@router.get(
    "/{pipeline_id}/tables-last-status",
    response_model=PipelineTablesLastStatusResponse,
)
async def get_pipeline_tables_last_status(
    pipeline_id: UUID,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    """Per-ordinal last terminal status across all runs of pipeline.

    [2026-06-23] FE TablesSyncList dùng để hiển thị row-count/status cũ
    của các bảng KHÔNG nằm trong run hiện tại (vd re-run 1 bảng → 3 bảng
    còn lại vẫn giữ ✓ + số dòng từ run thành công gần nhất, KHÔNG về
    pending). Endpoint nhẹ — 1 query DISTINCT ON, cap N = số bảng.
    """
    rows = await PipelineTableRunRepository(db).latest_terminal_per_ordinal(
        pipeline_id
    )
    return PipelineTablesLastStatusResponse(
        items=[PipelineTableLastStatus(**r) for r in rows]
    )


@router.get(
    "/{pipeline_id}/runs/{run_id}/logs",
    response_model=PipelineRunLogsResponse,
)
async def get_pipeline_run_logs(
    pipeline_id: UUID,
    run_id: UUID,
    cursor: str | None = Query(None, max_length=200),
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    """Trả Dagster events (timestamp/level/message) + cursor cho phân trang."""
    svc = _run_svc(db)
    try:
        payload = await svc.get_run_logs(pipeline_id, run_id, cursor=cursor)
    finally:
        await svc.aclose()
    return PipelineRunLogsResponse(**payload)


# ─── Phase 3.4: Cancel + Source Count ────────────────────────────────────
@router.post(
    "/{pipeline_id}/runs/{run_id}/cancel",
    response_model=PipelineRunResponse,
)
async def cancel_pipeline_run(
    pipeline_id: UUID,
    run_id: UUID,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    """Mark run status='canceling' + best-effort terminate Dagster run.
    Asset poll loop detect sentinel → stop SeaTunnel → status='canceled'."""
    svc = _run_svc(db)
    try:
        run = await svc.cancel_run(pipeline_id, run_id)
    finally:
        await svc.aclose()
    return PipelineRunResponse.model_validate(run)


# ─── Proposal 002: retry only failed tables ─────────────────────────────
@router.post(
    "/{pipeline_id}/runs/{run_id}/retry-failed-tables",
    response_model=PipelineRunResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
@limiter.limit("5/minute")
async def retry_failed_tables(
    pipeline_id: UUID,
    run_id: UUID,
    request: Request,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(require_roles("admin", "de")),
):
    """Trigger a new run that re-processes ONLY failed/skipped tables.

    Source: the parent run's `pipeline_table_runs` rows. Failed + skipped
    ordinals are collected → new run is launched via `trigger(table_ordinals=...)`
    + `parent_run_id=run_id` so the FE can render the retry breadcrumb.

    409 contracts (so the FE can show actionable Vietnamese messages):
    - `run_not_terminal`: parent still pending/running/canceling → must wait.
    - `nothing_to_retry`: parent succeeded → no failed tables to retry.

    Rate-limited 5/min per slowapi `request.client.host` because each call
    spawns a new SeaTunnel job → preventing accidental retry-spam from a
    stuck UI button.
    """
    from app.modules.audit.schemas import CreateAuditLog
    from app.modules.audit.service import AuditService

    run_repo = PipelineRunRepository(db)
    run = await run_repo.get_scoped(pipeline_id, run_id)
    if not run:
        raise NotFoundException(
            f"Run {run_id} không thuộc pipeline {pipeline_id}"
        )

    # Terminal-only — block re-runs against a run that hasn't decided itself.
    if run.status not in ("failed", "partial_success", "canceled"):
        raise ValidationException(
            f"Run đang ở trạng thái '{run.status}' — chỉ retry được sau khi "
            f"run kết thúc (failed / partial_success / canceled)."
        )

    table_run_repo = PipelineTableRunRepository(db)
    table_runs = await table_run_repo.list_by_run(run_id)
    from app.core.exceptions import ConflictException
    from app.services.batch_retry_scope import still_owed
    from app.services.batch_run_contract import (
        resolve_retry_tables,
        retry_windows,
        unknown_slices,
    )

    pipe = await _svc(db).get(pipeline_id)
    current_tables = await PipelineTableRepository(db).list_by_pipeline(pipeline_id)
    retry_tables = resolve_retry_tables(pipe, current_tables, run, table_runs)
    unknown = unknown_slices(pipe, run, retry_tables)
    if unknown:
        raise ConflictException(
            "Không xác định được lát dữ liệu run gốc đã nạp cho "
            + ", ".join(t.source_table for t in unknown)
            + ". Hãy dùng 'Nạp lại dữ liệu' và chọn đúng lát cần nạp."
        )
    # A table a later run has already reloaded (the same slice) is not run again.
    retry_tables = await still_owed(db, pipe, run, retry_tables)
    # Reload the slices the parent was loading, not the ones today resolves to.
    parent_windows = retry_windows(pipe, run, retry_tables)
    failed_ordinals = sorted({table.ordinal for table in retry_tables})
    failed_tables = [table.sink_table for table in retry_tables]
    if not failed_ordinals:
        raise ValidationException(
            "Run này không có bảng nào ở trạng thái failed/skipped/canceled — "
            "không có gì để retry."
        )

    svc = _run_svc(db)
    try:
        new_run = await svc.enqueue(
            pipeline_id,
            user.id,
            reason=f"retry failed tables of run {run.run_number}",
            triggered_by="manual",
            table_ordinals=failed_ordinals,
            retry_table_ids=[table.id for table in retry_tables],
            parent_run_id=run_id,
            backfill_tables=parent_windows or None,
        )
    finally:
        await svc.aclose()

    # Audit + Prometheus — fire post-trigger so a failed Dagster launch
    # doesn't leave an orphan audit row. (trigger() raises on Dagster fail
    # and we deliberately do NOT catch — the global exception handler turns
    # it into 502 for the client.)
    try:
        from app.core.metrics import pipeline_retry_failed_tables_total
        pipeline_retry_failed_tables_total.labels(
            pipeline_id=str(pipeline_id)
        ).inc()
    except Exception:
        pass

    try:
        await AuditService(db).log(CreateAuditLog(
            user_id=user.id,
            username=user.username,
            event_type="PIPELINE_RUN_RETRY_FAILED_TABLES",
            resource_type="pipeline_run",
            resource_id=str(new_run.id),
            resource_name=f"run#{new_run.run_number}",
            message=(
                f"Retry {len(failed_ordinals)} bảng lỗi từ run "
                f"#{run.run_number}"
            ),
            metadata={
                "parent_run_id": str(run_id),
                "parent_run_number": run.run_number,
                "retried_ordinals": failed_ordinals,
                "retried_tables": failed_tables,
                "new_run_number": new_run.run_number,
            },
        ))
    except Exception:
        # Audit failure must not block the retry — the run is already
        # launched at Dagster. structlog captures the issue via service.
        pass

    return PipelineRunResponse.model_validate(new_run)


@router.get(
    "/{pipeline_id}/source/count",
    response_model=PipelineSourceCountResponse,
)
async def get_pipeline_source_count(
    pipeline_id: UUID,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    """COUNT(*) trên source table (timeout 5s). FE dùng để hiển thị progress bar."""
    inspector = PipelineSourceInspector(
        PipelineRepository(db),
        ConnectionRepository(db),
        PipelineTableRepository(db),
    )
    payload = await inspector.count_source_rows(pipeline_id)
    return PipelineSourceCountResponse(**payload)


# ─── I3 Reconciliation grid (v1.1) ───────────────────────────────────────
# Thin read endpoint dedicated to the 30-day grid UI. Lives on the
# pipeline router instead of a new module — reconciliation_log is
# always queried by pipeline_id and the existing role-gate matches
# (admin/de). Index `ix_reconciliation_log_pipeline_time` from migration
# 049 backs the `WHERE pipeline_id = ? AND log_time > ? ORDER BY
# log_time DESC` shape exactly.


# Per-table resync sống tại /pipelines/cdc/{id}/tables/.../resync
# (xem app/modules/cdc_oracle/api.py). Route cũ ở đây sai prefix (thiếu /cdc) →
# FE 404 — đã chuyển sang module CDC tháng 6/2026.


@router.post(
    "/{pipeline_id}/reconciliation/run",
    response_model=list[ReconciliationLogItem],
    status_code=status.HTTP_201_CREATED,
)
async def run_pipeline_reconciliation_now(
    pipeline_id: UUID,
    ngay: str | None = Query(
        None,
        description=(
            "Business day to reconcile in YYYY-MM-DD. Defaults to yesterday "
            "in APP_TIMEZONE (T+1 = bank convention)."
        ),
        pattern=r"^\d{4}-\d{2}-\d{2}$",
    ),
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    """Run reconciliation for one pipeline on demand.

    For CDC pipelines this is the manual counterpart of
    `cdc_reconciliation_schedule_sensor` (24h cadence) — operators want
    a "run now" button after fixing a divergence rather than waiting
    for next tick. For batch pipelines it lets ops re-check a historical
    business day without re-triggering ingest.

    Always writes a `reconciliation_log` row (success → MATCH/UNMATCH,
    failure → ERROR). Returns the created row.
    """
    from datetime import datetime as _dt, timedelta as _td, timezone as _tz
    from zoneinfo import ZoneInfo

    from app.core.config import settings
    from app.core.exceptions import NotFoundException, ValidationException
    from app.models.pipeline import Pipeline as _Pipeline
    from app.services.reconciliation_service import run_reconciliation

    pipe = await db.get(_Pipeline, pipeline_id)
    if pipe is None:
        raise NotFoundException("Pipeline không tồn tại")
    if not pipe.reconciliation_enabled:
        raise ValidationException("Pipeline chưa bật reconciliation")

    # Default = yesterday in APP_TIMEZONE (T+1 bank reconciliation pattern).
    if not ngay:
        tz = ZoneInfo(settings.APP_TIMEZONE)
        ngay = (_dt.now(tz) - _td(days=1)).date().isoformat()

    # Per-table refactor (migration 061): returns ONE log row per enabled
    # rule (or 1 fallback row for pre-061 pipelines without rules).
    log_rows = await run_reconciliation(
        db, pipe,
        ngay=ngay,
        flag_scheduled=False,  # manual trigger
        flag_backfill=False,
    )
    # Update watermark for CDC pipelines so the scheduled sensor doesn't
    # re-run this within the cadence window. Batch pipelines also benefit
    # (cosmetic).
    pipe.last_reconciled_at = _dt.now(_tz.utc)
    await db.commit()
    for r in log_rows:
        await db.refresh(r)
    return [ReconciliationLogItem.model_validate(r) for r in log_rows]


@router.get(
    "/{pipeline_id}/reconciliation/logs",
    response_model=ReconciliationLogListResponse,
)
async def list_pipeline_reconciliation_logs(
    pipeline_id: UUID,
    days: int = Query(30, ge=1, le=90),
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    """List 30-day reconciliation log rows for one pipeline (newest first).

    `days` capped at 90 — beyond that operators should be querying the
    underlying table directly or exporting CSV (not built v1.1).
    """
    from datetime import datetime, timedelta, timezone

    from sqlalchemy import and_, or_, select

    from app.models.pipeline import Pipeline as _Pipeline
    from app.models.pipeline_table import PipelineTable as _PT
    from app.models.reconciliation_log import ReconciliationLog
    from app.services.reconciliation_service import reconciliation_table_display_name

    pipe = await db.get(_Pipeline, pipeline_id)
    if pipe is None:
        raise NotFoundException("Pipeline không tồn tại")
    cutoff = datetime.now(timezone.utc) - timedelta(days=days)
    stmt = (
        select(ReconciliationLog, _PT)
        .outerjoin(
            _PT,
            or_(
                ReconciliationLog.pipeline_table_id == _PT.id,
                and_(
                    ReconciliationLog.pipeline_table_id.is_(None),
                    _PT.pipeline_id == ReconciliationLog.pipeline_id,
                    _PT.sink_table == ReconciliationLog.table_name,
                ),
            ),
        )
        .where(ReconciliationLog.pipeline_id == pipeline_id)
        .where(ReconciliationLog.log_time >= cutoff)
        .order_by(ReconciliationLog.log_time.desc())
    )
    rows = (await db.execute(stmt)).all()
    items = []
    for log_row, pt in rows:
        # [2026-06-25] sink_table = bảng đích Iceberg. Lấy từ join
        # pipeline_tables; fall back về pipeline.sink_table (legacy single-table).
        sink_table = (
            pt.sink_table if pt is not None
            else pipe.sink_table
        )
        item = ReconciliationLogItem.model_validate(log_row).model_copy(
            update={
                "table_name": reconciliation_table_display_name(
                    pipe, pt, log_row.table_name
                ),
                "sink_table": sink_table,
                "pipeline_table_id": log_row.pipeline_table_id,
                "comparison_mode": log_row.comparison_mode,
            }
        )
        items.append(item)
    return ReconciliationLogListResponse(
        days=days,
        items=items,
    )


# ─── Per-table reconciliation rules (migration 061) ──────────────────────
# CRUD on `pipeline_reconciliation_rules`. Each rule binds ONE pipeline
# table to ONE count comparison spec (mode='auto' derives SQL from
# pipeline_tables; mode='custom' uses operator-supplied SQL strings).
# Mounted under the pipelines router because every rule belongs to a
# pipeline and shares the same admin/de role gate.


def _enrich_rule(
    rule, pt, pipeline, source_db_type: str = "postgresql",
):
    """Compose ReconRuleOut: ORM rule + denormalized pt fields + auto-mode
    preview. Auto-mode preview is rendered at fetch time (not stored) so
    that the UI shows the SAME SQL the service would execute.

    Preview reflects rule.comparison_mode — count vs checksum vs sampled —
    so the operator sees the exact SQL the scheduler will run, including
    md5 aggregate / sample predicate.
    """
    from app.services.recon_auto_sql import (
        derive_checksum_sql,
        derive_condition,
        derive_sampled_checksum_sql,
        derive_source_sql,
        validate_checksum_dialect,
    )

    resolved_src = None
    resolved_cond = None
    cmode = getattr(rule, "comparison_mode", None) or "count"
    cols = rule.checksum_columns if isinstance(rule.checksum_columns, list) else None
    if rule.mode == "auto" and pt is not None:
        try:
            if cmode == "checksum":
                validate_checksum_dialect(cmode, source_db_type)
                resolved_src = derive_checksum_sql(pt, source_db_type, cols)
            elif cmode == "sampled_checksum" and rule.sample_percent is not None:
                validate_checksum_dialect(cmode, source_db_type)
                resolved_src = derive_sampled_checksum_sql(
                    pt, rule.sample_percent, source_db_type, cols
                )
            else:
                resolved_src = derive_source_sql(pt, source_db_type)
            resolved_cond = derive_condition(pt)
        except Exception as e:  # noqa: BLE001 — render failure must not 500
            resolved_src = f"-- ERROR rendering auto SQL: {e}"
            resolved_cond = f"-- ERROR rendering auto SQL: {e}"

    return ReconRuleOut(
        id=rule.id,
        pipeline_id=rule.pipeline_id,
        pipeline_table_id=rule.pipeline_table_id,
        source_table=pt.source_table if pt is not None else None,
        sink_table=pt.sink_table if pt is not None else None,
        sync_mode=pt.sync_mode if pt is not None else None,
        watermark_column=pt.watermark_column if pt is not None else None,
        mode=rule.mode,
        comparison_mode=cmode,
        sample_percent=rule.sample_percent,
        checksum_columns=cols,
        count_source_sql=rule.count_source_sql,
        count_condition=rule.count_condition,
        tolerance_seconds=rule.tolerance_seconds,
        enabled=rule.enabled,
        resolved_source_sql=resolved_src,
        resolved_condition=resolved_cond,
        created_at=rule.created_at,
        updated_at=rule.updated_at,
    )


def _validate_comparison_payload(comparison_mode, sample_percent, checksum_columns):
    """Raise ValidationException if the mode/sample/columns triple is invalid.

    DB CHECK constraints already enforce the core invariant; we re-check
    in the API so the operator gets a 422 with the offending field rather
    than an opaque 500 from the driver.
    """
    from app.core.exceptions import ValidationException

    if comparison_mode not in ("count", "checksum", "sampled_checksum"):
        raise ValidationException(
            f"comparison_mode không hợp lệ: {comparison_mode!r}"
        )
    if comparison_mode == "sampled_checksum":
        if sample_percent is None:
            raise ValidationException(
                "sampled_checksum yêu cầu sample_percent (0, 100]"
            )
    else:
        if sample_percent is not None:
            raise ValidationException(
                "sample_percent chỉ áp dụng cho sampled_checksum"
            )
    if comparison_mode == "count" and checksum_columns:
        raise ValidationException(
            "checksum_columns chỉ áp dụng cho checksum / sampled_checksum"
        )


def _normalize_comparison_payload(
    comparison_mode,
    sample_percent,
    checksum_columns,
):
    """Return a DB-safe comparison triple.

    Count mode must store SQL NULL for both optional checksum fields. This is
    stricter than merely validating because old/front-end payloads may include
    explicit nulls, and JSONB null is not the same as SQL NULL.
    """
    comparison_mode = comparison_mode or "count"
    if comparison_mode == "count":
        return comparison_mode, None, None
    if comparison_mode == "checksum":
        return comparison_mode, None, checksum_columns or None
    return comparison_mode, sample_percent, checksum_columns or None


@router.get(
    "/{pipeline_id}/recon-rules",
    response_model=ReconRuleListResponse,
)
async def list_recon_rules(
    pipeline_id: UUID,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    """List all per-table reconciliation rules for a pipeline.

    Includes disabled rows so the UI can render an "Enabled" toggle.
    """
    from app.core.exceptions import NotFoundException
    from app.models.pipeline import Pipeline as _Pipeline
    from app.models.pipeline_table import PipelineTable as _PT
    from app.repositories.recon_rule_repository import ReconRuleRepository

    pipe = await db.get(_Pipeline, pipeline_id)
    if pipe is None:
        raise NotFoundException("Pipeline không tồn tại")

    rules = await ReconRuleRepository(db).list_by_pipeline(pipeline_id)
    # Bulk-load referenced pipeline_tables in one round trip.
    pt_ids = list({r.pipeline_table_id for r in rules})
    pt_map: dict = {}
    if pt_ids:
        from sqlalchemy import select as _select

        result = await db.execute(_select(_PT).where(_PT.id.in_(pt_ids)))
        for row in result.scalars().all():
            pt_map[row.id] = row

    # Load source connection once so we can pick the right SQL dialect for
    # auto-mode previews. Default to 'postgresql' if connection is missing —
    # rules still render, just may not match the actual scheduler dialect.
    from app.models.connection import Connection as _Conn

    conn = await db.get(_Conn, pipe.source_connection_id) if pipe.source_connection_id else None
    src_db_type = conn.db_type if conn is not None else "postgresql"

    return ReconRuleListResponse(
        items=[
            _enrich_rule(r, pt_map.get(r.pipeline_table_id), pipe, src_db_type)
            for r in rules
        ]
    )


@router.post(
    "/{pipeline_id}/recon-rules",
    response_model=ReconRuleOut,
    status_code=status.HTTP_201_CREATED,
)
async def create_recon_rule(
    pipeline_id: UUID,
    payload: ReconRuleCreate,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    """Create a per-table rule. Validates SQL when mode='custom'.

    UNIQUE(pipeline_id, pipeline_table_id) at DB level → 409 if rule
    already exists for that table.
    """
    from sqlalchemy.exc import IntegrityError

    from app.core.exceptions import (
        ConflictException,
        NotFoundException,
        ValidationException,
    )
    from app.models.pipeline import Pipeline as _Pipeline
    from app.models.pipeline_reconciliation_rule import (
        PipelineReconciliationRule,
    )
    from app.models.connection import Connection
    from app.models.pipeline_table import PipelineTable as _PT
    from app.repositories.recon_rule_repository import ReconRuleRepository
    from app.services.recon_auto_sql import validate_checksum_dialect
    from app.services.reconciliation_validator import (
        validate_count_condition,
        validate_count_source_sql,
    )

    pipe = await db.get(_Pipeline, pipeline_id)
    if pipe is None:
        raise NotFoundException("Pipeline không tồn tại")

    pt = await db.get(_PT, payload.pipeline_table_id)
    if pt is None or pt.pipeline_id != pipeline_id:
        raise ValidationException("pipeline_table_id không thuộc pipeline này")

    if payload.mode not in ("auto", "custom"):
        raise ValidationException(f"mode không hợp lệ: {payload.mode}")

    if payload.mode == "custom":
        if not (payload.count_source_sql and payload.count_condition):
            raise ValidationException(
                "mode='custom' yêu cầu count_source_sql + count_condition"
            )
        # Custom mode is count-only by design — operator wrote SQL, no
        # checksum/sample wrappers applied. Reject combinations that would
        # silently be ignored at execute time.
        if payload.comparison_mode != "count":
            raise ValidationException(
                "mode='custom' chỉ hỗ trợ comparison_mode='count' "
                "(SQL do operator viết, không apply checksum wrapper)"
            )
        # Validate before INSERT so we never leave invalid rows in DB.
        validate_count_source_sql(payload.count_source_sql)
        validate_count_condition(payload.count_condition)

    comparison_mode, sample_percent, checksum_columns = _normalize_comparison_payload(
        payload.comparison_mode, payload.sample_percent, payload.checksum_columns
    )
    _validate_comparison_payload(
        comparison_mode, sample_percent, checksum_columns
    )
    source_conn = await db.get(Connection, pipe.source_connection_id)
    if source_conn is None:
        raise ValidationException("source connection không tồn tại")
    validate_checksum_dialect(comparison_mode, source_conn.db_type)

    repo = ReconRuleRepository(db)
    existing = await repo.get_by_pipeline_table(pipeline_id, payload.pipeline_table_id)
    if existing is not None:
        raise ConflictException("Đã có rule cho bảng này (mỗi bảng chỉ 1 rule)")

    rule = PipelineReconciliationRule(
        pipeline_id=pipeline_id,
        pipeline_table_id=payload.pipeline_table_id,
        mode=payload.mode,
        comparison_mode=comparison_mode,
        sample_percent=sample_percent,
        checksum_columns=checksum_columns,
        count_source_sql=(
            payload.count_source_sql if payload.mode == "custom" else None
        ),
        count_condition=(
            payload.count_condition if payload.mode == "custom" else None
        ),
        tolerance_seconds=payload.tolerance_seconds,
        enabled=payload.enabled,
    )
    try:
        rule = await repo.create(rule)
    except IntegrityError as exc:
        await db.rollback()
        raise ValidationException(
            "Recon rule không hợp lệ. Vui lòng kiểm tra mode/checksum/sample."
        ) from exc
    await db.commit()
    await db.refresh(rule)

    from app.models.connection import Connection as _Conn
    conn = await db.get(_Conn, pipe.source_connection_id) if pipe.source_connection_id else None
    src_db_type = conn.db_type if conn is not None else "postgresql"
    return _enrich_rule(rule, pt, pipe, src_db_type)


@router.patch(
    "/{pipeline_id}/recon-rules/{rule_id}",
    response_model=ReconRuleOut,
)
async def update_recon_rule(
    pipeline_id: UUID,
    rule_id: UUID,
    payload: ReconRuleUpdate,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    """PATCH update — service merges only the fields present in payload.

    Mode flips require a coherent payload: switching to 'custom' must
    include both SQL strings; switching to 'auto' clears them.
    """
    from sqlalchemy.exc import IntegrityError

    from app.core.exceptions import NotFoundException, ValidationException
    from app.models.connection import Connection
    from app.models.pipeline import Pipeline as _Pipeline
    from app.models.pipeline_table import PipelineTable as _PT
    from app.repositories.recon_rule_repository import ReconRuleRepository
    from app.services.recon_auto_sql import validate_checksum_dialect
    from app.services.reconciliation_validator import (
        validate_count_condition,
        validate_count_source_sql,
    )

    pipe = await db.get(_Pipeline, pipeline_id)
    if pipe is None:
        raise NotFoundException("Pipeline không tồn tại")

    repo = ReconRuleRepository(db)
    rule = await repo.get_by_id(rule_id)
    if rule is None or rule.pipeline_id != pipeline_id:
        raise NotFoundException("Rule không tồn tại")

    # Apply patch fields
    new_mode = payload.mode if payload.mode is not None else rule.mode
    if new_mode not in ("auto", "custom"):
        raise ValidationException(f"mode không hợp lệ: {new_mode}")

    new_src = (
        payload.count_source_sql
        if payload.count_source_sql is not None
        else rule.count_source_sql
    )
    new_cond = (
        payload.count_condition
        if payload.count_condition is not None
        else rule.count_condition
    )

    if new_mode == "auto":
        # Switching to auto clears stored SQL — service derives at runtime.
        new_src = None
        new_cond = None
    else:  # custom
        if not (new_src and new_cond):
            raise ValidationException(
                "mode='custom' yêu cầu count_source_sql + count_condition"
            )
        validate_count_source_sql(new_src)
        validate_count_condition(new_cond)

    # Resolve comparison_mode / sample_percent / checksum_columns with PATCH
    # semantics. Sentinel: payload sample_percent / checksum_columns of None
    # means "untouched" because Pydantic strips unset fields — UI sends an
    # explicit `null` to clear (Pydantic still surfaces as None; we rely on
    # FE never sending a partial-clear without flipping mode).
    new_cmode = (
        payload.comparison_mode
        if payload.comparison_mode is not None
        else (rule.comparison_mode or "count")
    )
    new_sample = (
        payload.sample_percent
        if payload.sample_percent is not None
        else rule.sample_percent
    )
    new_cols = (
        payload.checksum_columns
        if payload.checksum_columns is not None
        else rule.checksum_columns
    )
    new_cmode, new_sample, new_cols = _normalize_comparison_payload(
        new_cmode, new_sample, new_cols
    )
    if new_mode == "custom" and new_cmode != "count":
        raise ValidationException(
            "mode='custom' chỉ hỗ trợ comparison_mode='count'"
        )
    _validate_comparison_payload(new_cmode, new_sample, new_cols)
    source_conn = await db.get(Connection, pipe.source_connection_id)
    if source_conn is None:
        raise ValidationException("source connection không tồn tại")
    validate_checksum_dialect(new_cmode, source_conn.db_type)

    rule.mode = new_mode
    rule.comparison_mode = new_cmode
    rule.sample_percent = new_sample
    rule.checksum_columns = new_cols
    rule.count_source_sql = new_src
    rule.count_condition = new_cond
    if payload.tolerance_seconds is not None:
        rule.tolerance_seconds = payload.tolerance_seconds
    if payload.enabled is not None:
        rule.enabled = payload.enabled

    try:
        await db.flush()
    except IntegrityError as exc:
        await db.rollback()
        raise ValidationException(
            "Recon rule không hợp lệ. Vui lòng kiểm tra mode/checksum/sample."
        ) from exc
    await db.commit()
    # Re-fetch row to pick up onupdate=func.now() server-side trigger
    # (otherwise rule.updated_at in the response is the pre-patch value;
    # see memory feedback_sa_refresh_after_func_now).
    await db.refresh(rule)

    pt = await db.get(_PT, rule.pipeline_table_id)

    from app.models.connection import Connection as _Conn
    conn = await db.get(_Conn, pipe.source_connection_id) if pipe.source_connection_id else None
    src_db_type = conn.db_type if conn is not None else "postgresql"
    return _enrich_rule(rule, pt, pipe, src_db_type)


@router.delete(
    "/{pipeline_id}/recon-rules/{rule_id}",
    status_code=status.HTTP_204_NO_CONTENT,
)
async def delete_recon_rule(
    pipeline_id: UUID,
    rule_id: UUID,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    """Delete a per-table rule. Pipeline falls back to legacy single-SQL
    path (or no-op) once all rules are removed."""
    from app.core.exceptions import AppException
    from app.repositories.recon_rule_repository import ReconRuleRepository

    repo = ReconRuleRepository(db)
    rule = await repo.get_by_id(rule_id)
    if rule is None or rule.pipeline_id != pipeline_id:
        raise NotFoundException("Rule không tồn tại")
    await repo.delete(rule)
    await db.commit()


@router.post(
    "/{pipeline_id}/recon-rules/{rule_id}/test",
    response_model=ReconRuleTestResult,
)
async def test_recon_rule(
    pipeline_id: UUID,
    rule_id: UUID,
    payload: ReconRuleTestRequest,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(require_roles("admin", "de")),
):
    """Dry-run a single rule against a business day. Does NOT write a
    reconciliation_log row — purely informational so operators can sanity
    check before enabling the rule on the schedule.

    Defaults `ngay` to T-1 in APP_TIMEZONE (same default as the manual
    "Run now" endpoint).
    """
    import asyncio
    import time as _time
    from datetime import datetime as _dt, timedelta as _td
    from zoneinfo import ZoneInfo

    from app.core.config import settings
    from app.core.exceptions import NotFoundException, ValidationException
    from app.models.connection import Connection
    from app.models.pipeline import Pipeline as _Pipeline
    from app.models.pipeline_table import PipelineTable as _PT
    from app.repositories.recon_rule_repository import ReconRuleRepository
    from app.services.reconciliation_service import (
        QUERY_TIMEOUT_SEC,
        _classify_full,
        _probe_dest,
        _probe_source,
        _render_sql_pair,
        _resolve_checksum_cols,
    )
    from app.services.reconciliation_validator import (
        bind_ngay, validate_count_condition, validate_count_source_sql,
    )

    pipe = await db.get(_Pipeline, pipeline_id)
    if pipe is None:
        raise NotFoundException("Pipeline không tồn tại")

    repo = ReconRuleRepository(db)
    rule = await repo.get_by_id(rule_id)
    if rule is None or rule.pipeline_id != pipeline_id:
        raise NotFoundException("Rule không tồn tại")

    pt = await db.get(_PT, rule.pipeline_table_id)
    if pt is None:
        raise ValidationException("pipeline_table không tồn tại (rule orphan?)")

    ngay = payload.ngay
    if not ngay:
        tz = ZoneInfo(settings.APP_TIMEZONE)
        ngay = (_dt.now(tz) - _td(days=1)).date().isoformat()

    conn = await db.get(Connection, pipe.source_connection_id)
    if conn is None:
        raise ValidationException("source connection không tồn tại")

    cmode = rule.comparison_mode or "count"
    cols = _resolve_checksum_cols(rule.checksum_columns, pt)
    source_sql, cond_sql = _render_sql_pair(
        pipe, pt, rule, conn.db_type, cmode,
        rule.sample_percent if cmode == "sampled_checksum" else None,
        cols,
    )

    validate_count_source_sql(source_sql)
    validate_count_condition(cond_sql)
    rendered_src = bind_ngay(source_sql, ngay)
    rendered_cond = bind_ngay(cond_sql, ngay)

    started = _time.monotonic()
    src_probe = None
    dest_probe = None
    err: str | None = None
    status_str = "ERROR"
    wants_checksum = cmode in ("checksum", "sampled_checksum")
    try:
        src_probe = await asyncio.wait_for(
            _probe_source(conn, rendered_src, wants_checksum=wants_checksum),
            timeout=QUERY_TIMEOUT_SEC,
        )
        dest_probe = await asyncio.wait_for(
            _probe_dest(
                pipe, pt, rendered_cond, cmode,
                rule.sample_percent if cmode == "sampled_checksum" else None,
                cols,
            ),
            timeout=QUERY_TIMEOUT_SEC,
        )
        status_str = _classify_full(pipe, rule, src_probe, dest_probe, cmode)
    except asyncio.TimeoutError:
        err = f"timeout sau {QUERY_TIMEOUT_SEC}s"
    except Exception as e:  # noqa: BLE001
        err = f"{type(e).__name__}: {e}"

    duration_ms = int((_time.monotonic() - started) * 1000)
    src_count = src_probe.count if src_probe is not None else None
    dest_count = dest_probe.count if dest_probe is not None else None
    diff = (
        src_count - dest_count
        if (src_count is not None and dest_count is not None)
        else None
    )
    src_hash = (
        str(src_probe.checksum)
        if (src_probe is not None and src_probe.checksum is not None)
        else None
    )
    dest_hash = (
        str(dest_probe.checksum)
        if (dest_probe is not None and dest_probe.checksum is not None)
        else None
    )
    checksum_match = (
        (src_hash == dest_hash) if (src_hash is not None and dest_hash is not None) else None
    )
    return ReconRuleTestResult(
        rule_id=rule.id,
        ngay=ngay,
        rendered_source_sql=rendered_src,
        rendered_condition=rendered_cond,
        count_source=src_count,
        count_dest=dest_count,
        diff_count=diff,
        comparison_mode=cmode,
        sample_percent_used=(
            rule.sample_percent if cmode == "sampled_checksum" else None
        ),
        source_checksum=src_hash,
        dest_checksum=dest_hash,
        checksum_match=checksum_match,
        status=status_str,
        error_message=err,
        duration_ms=duration_ms,
    )

# Subroutes share the parent pipeline permissions and namespace.
from app.api.v1.pipeline_operations import router as operations_router
from app.api.v1.pipeline_backfills import router as backfills_router
router.include_router(operations_router)
router.include_router(backfills_router)
