"""FastAPI routes /api/v1/monitoring/* — Sprint E1."""
from __future__ import annotations

import uuid as _uuid
from uuid import UUID

import structlog
from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.permissions import get_current_user, require_roles
from app.models.user import User
from app.modules.monitoring.prom_client import PromError
from app.modules.monitoring.schemas import (
    AlertIncidentOut,
    AlertRuleCreate,
    AlertRuleOut,
    AlertRuleUpdate,
    DashboardFailingTable,
    DashboardRecentRun,
    MetricPoint,
    MetricRangeRequest,
    MetricSeries,
    OverviewKpis,
    OverviewToday,
    PromTargetOut,
)
from app.modules.monitoring.service import MonitoringService

router = APIRouter(prefix="/monitoring", tags=["monitoring"])
log = structlog.get_logger(__name__)


# ── Alert Rules CRUD ──────────────────────────────────────────────────

@router.post(
    "/rules",
    response_model=AlertRuleOut,
    status_code=201,
    dependencies=[Depends(require_roles("admin", "de"))],
)
async def create_rule(
    data: AlertRuleCreate,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    svc = MonitoringService(db)
    return await svc.create_rule(data.model_dump(), user.id)


@router.get(
    "/rules",
    response_model=list[AlertRuleOut],
    dependencies=[Depends(require_roles("admin", "de"))],
)
async def list_rules(
    enabled: bool | None = None,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(get_current_user),
):
    svc = MonitoringService(db)
    return await svc.list_rules(enabled=enabled)


@router.get(
    "/rules/{rule_id}",
    response_model=AlertRuleOut,
    dependencies=[Depends(require_roles("admin", "de"))],
)
async def get_rule(
    rule_id: UUID,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(get_current_user),
):
    svc = MonitoringService(db)
    return await svc.get_rule(rule_id)


@router.patch(
    "/rules/{rule_id}",
    response_model=AlertRuleOut,
    dependencies=[Depends(require_roles("admin", "de"))],
)
async def update_rule(
    rule_id: UUID,
    data: AlertRuleUpdate,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    svc = MonitoringService(db)
    return await svc.update_rule(
        rule_id, data.model_dump(exclude_unset=True), user.id
    )


@router.delete(
    "/rules/{rule_id}",
    status_code=204,
    dependencies=[Depends(require_roles("admin", "de"))],
)
async def delete_rule(
    rule_id: UUID,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(get_current_user),
):
    svc = MonitoringService(db)
    await svc.delete_rule(rule_id)


# ── Incidents ─────────────────────────────────────────────────────────

@router.get(
    "/incidents",
    response_model=list[AlertIncidentOut],
    dependencies=[Depends(require_roles("admin", "de"))],
)
async def list_incidents(
    rule_id: UUID | None = None,
    unresolved_only: bool = False,
    limit: int = Query(50, ge=1, le=500),
    db: AsyncSession = Depends(get_db),
    _: User = Depends(get_current_user),
):
    svc = MonitoringService(db)
    return await svc.list_incidents(
        rule_id=rule_id, unresolved_only=unresolved_only, limit=limit
    )


@router.post(
    "/incidents/{incident_id}/acknowledge",
    response_model=AlertIncidentOut,
    dependencies=[Depends(require_roles("admin", "de"))],
)
async def acknowledge_incident(
    incident_id: UUID,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    svc = MonitoringService(db)
    return await svc.acknowledge_incident(incident_id, user.id)


# ── PromQL proxy ──────────────────────────────────────────────────────

@router.get(
    "/metrics/instant",
    dependencies=[Depends(require_roles("admin", "de"))],
)
async def query_instant(
    q: str,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(get_current_user),
):
    svc = MonitoringService(db)
    try:
        return await svc.query_instant(q)
    except PromError as exc:
        # [Module8 P0-1 / 2026-05-19] Sanitize external error — never leak
        # internal Prometheus URL/auth/query-structure to client. Log full
        # detail server-side, return only error_id correlation token.
        error_id = _uuid.uuid4().hex[:8]
        log.warning(
            "promql_error",
            endpoint="metrics_instant",
            error_id=error_id,
            error=str(exc),
            query=(q or "")[:200],
        )
        raise HTTPException(400, f"PromQL không hợp lệ — error_id={error_id}")


@router.post(
    "/metrics/range",
    response_model=list[MetricSeries],
    dependencies=[Depends(require_roles("admin", "de"))],
)
async def query_range(
    body: MetricRangeRequest,
    db: AsyncSession = Depends(get_db),
    _: User = Depends(get_current_user),
):
    svc = MonitoringService(db)
    try:
        raw = await svc.query_range(
            body.promql, body.start_minutes_ago, body.step_seconds
        )
    except PromError as exc:
        # [Module8 P0-1 / 2026-05-19] Sanitize external error — same pattern
        # as /metrics/instant above.
        error_id = _uuid.uuid4().hex[:8]
        log.warning(
            "promql_error",
            endpoint="metrics_range",
            error_id=error_id,
            error=str(exc),
            query=(body.promql or "")[:200],
        )
        raise HTTPException(400, f"PromQL không hợp lệ — error_id={error_id}")
    return [
        MetricSeries(
            labels=r["labels"],
            points=[
                MetricPoint(timestamp=ts, value=val)
                for ts, val in r["values"]
            ],
        )
        for r in raw
    ]


# ── Dashboard prebuilt queries ────────────────────────────────────────

@router.get(
    "/dashboard/overview",
    response_model=OverviewKpis,
    dependencies=[Depends(require_roles("admin", "de"))],
)
async def overview_kpis(
    db: AsyncSession = Depends(get_db),
    _: User = Depends(get_current_user),
):
    svc = MonitoringService(db)
    return await svc.get_overview_kpis()


@router.get(
    "/dashboard/overview-today",
    response_model=OverviewToday,
    dependencies=[Depends(get_current_user)],
)
async def overview_today(
    db: AsyncSession = Depends(get_db),
):
    """Dashboard home KPIs — calendar-day (APP_TIMEZONE), batch/cdc split."""
    svc = MonitoringService(db)
    return await svc.get_overview_today()


@router.get(
    "/dashboard/recent-runs",
    response_model=list[DashboardRecentRun],
    dependencies=[Depends(require_roles("admin", "de", "da"))],
)
async def recent_runs(
    limit: int = Query(5, ge=1, le=20),
    status: str | None = Query(None, pattern="^(success|failed|running|error)$"),
    distinct_pipelines: bool = Query(
        False,
        description="Collapse to latest run per pipeline (panel 'Cần chú ý' "
        "tránh 1 pipeline fail N lần chiếm N dòng).",
    ),
    db: AsyncSession = Depends(get_db),
):
    """Top-N runs by started_at desc, optionally filtered by status."""
    svc = MonitoringService(db)
    return await svc.get_recent_runs(
        limit=limit, status=status, distinct_pipelines=distinct_pipelines,
    )


@router.get(
    "/dashboard/failing-tables",
    response_model=list[DashboardFailingTable],
    dependencies=[Depends(require_roles("admin", "de", "da"))],
)
async def failing_tables(
    limit: int = Query(8, ge=1, le=50),
    days_back: int | None = Query(
        None, ge=0, le=7, description="Bỏ trống = trạng thái mới nhất; 0 = phát sinh hôm nay"
    ),
    db: AsyncSession = Depends(get_db),
):
    """Tables that failed, each tagged with its pipeline — dashboard triage."""
    svc = MonitoringService(db)
    return await svc.get_failing_tables(limit=limit, days_back=days_back)


@router.get(
    "/dashboard/timeline",
    dependencies=[Depends(get_current_user)],
)
async def aggregate_timeline(
    days: int = Query(7, ge=1, le=90),
    pipeline_id: UUID | None = None,
    pipeline_type: str | None = Query(None, pattern="^(batch|cdc)$"),
    db: AsyncSession = Depends(get_db),
):
    """Daily success/failed counts from pipeline_runs, optionally filtered."""
    from datetime import datetime, timedelta
    from zoneinfo import ZoneInfo

    from sqlalchemy import func, select

    from app.core.config import settings
    from app.models.pipeline import Pipeline
    from app.models.pipeline_run import PipelineRun
    from app.modules.monitoring.service import _calendar_day_cutoff_utc

    # [Module8 P0-4 / 2026-05-19] Calendar-day cutoff in APP_TIMEZONE
    # (was rolling 24h*days UTC). Aligns with overview KPIs.
    # [Module8 P1-5 / 2026-05-19] Use func.date() instead of cast(..., Date)
    # for dialect portability (StarRocks/MySQL don't accept generic Date cast).
    cutoff = _calendar_day_cutoff_utc(days_back=days - 1)
    stmt = (
        select(
            func.date(func.timezone(settings.APP_TIMEZONE, PipelineRun.started_at)).label("day"),
            PipelineRun.status,
            func.count().label("cnt"),
        )
        .where(PipelineRun.started_at >= cutoff)
        .where(PipelineRun.status.in_(["success", "failed"]))
        .group_by("day", PipelineRun.status)
        .order_by("day")
    )
    if pipeline_id:
        stmt = stmt.where(PipelineRun.pipeline_id == pipeline_id)
    if pipeline_type:
        stmt = stmt.join(Pipeline, Pipeline.id == PipelineRun.pipeline_id).where(
            Pipeline.pipeline_type == pipeline_type
        )
    rows = (await db.execute(stmt)).all()

    by_day: dict[str, dict[str, int]] = {}
    for r in rows:
        d = r.day.isoformat() if r.day else "unknown"
        if d not in by_day:
            by_day[d] = {"success": 0, "failed": 0}
        by_day[d][r.status] = r.cnt

    # [Module8 P0-4 / 2026-05-19] Iterate days in APP_TIMEZONE so the day
    # labels align with `cutoff` (calendar-day in VN tz, not UTC).
    today = datetime.now(ZoneInfo(settings.APP_TIMEZONE)).date()
    result = []
    for i in range(days - 1, -1, -1):
        d = (today - timedelta(days=i)).isoformat()
        entry = by_day.get(d, {"success": 0, "failed": 0})
        result.append({"date": d, "success": entry["success"], "failed": entry["failed"]})

    return result


@router.get(
    "/dashboard/pipelines/{pipeline_id}/timeline",
    dependencies=[Depends(require_roles("admin", "de"))],
)
async def pipeline_timeline(
    pipeline_id: UUID,
    days: int = Query(30, ge=1, le=90),
    db: AsyncSession = Depends(get_db),
    _: User = Depends(get_current_user),
):
    svc = MonitoringService(db)
    return await svc.get_pipeline_timeline(pipeline_id, days)


@router.get(
    "/system/targets",
    response_model=list[PromTargetOut],
    dependencies=[Depends(require_roles("admin", "de"))],
)
async def system_targets(
    db: AsyncSession = Depends(get_db),
    _: User = Depends(get_current_user),
):
    svc = MonitoringService(db)
    try:
        raw = await svc.get_targets_health()
    except PromError:
        # [2026-06-01] Prometheus là OPTIONAL/không có trong stack company →
        # get_targets() raise PromError (name-resolution fail). Degrade êm: trả
        # danh sách target rỗng thay vì 500 (giống /metrics/* trả lỗi có kiểm soát).
        return []
    out = []
    for t in raw:
        out.append(
            PromTargetOut(
                labels=t.get("labels", {}),
                scrape_url=t.get("scrapeUrl", ""),
                health=t.get("health", "unknown"),
                last_scrape=t.get("lastScrape", ""),
                last_error=t.get("lastError", ""),
            )
        )
    return out


@router.get(
    "/system/health",
    dependencies=[Depends(require_roles("admin", "de"))],
)
async def system_health(
    _: User = Depends(get_current_user),
):
    """Cached infrastructure metrics — read-only đọc Redis snapshot.

    [2026-06-09 audit] KHÔNG nhận `db` dependency — endpoint chỉ đọc Redis
    cache nên không cần (và không nên chiếm) session pool app-api. Cold-start
    collect dùng pool monitoring riêng (db=None).

    [2026-06-09] Refactor: endpoint KHÔNG còn collect live. Arq cron
    `health_check_cron` chạy mỗi 60s ghi snapshot vào Redis; endpoint chỉ
    deserialize + tính tuổi. Trả về:
      {
        "metrics": {...},
        "collected_at": ISO8601,
        "collection_ms": int,
        "age_seconds": float,
        "is_stale": bool,    # True nếu age > 75s (1.25× chu kỳ cron)
        "source": "cron" | "api_cold_start" | null
      }

    Cold-start fallback: nếu Redis chưa có snapshot (worker chưa boot/cron
    chưa chạy lần đầu), endpoint tự collect ĐÚNG MỘT LẦN và ghi vào cache.

    [2026-06-09 audit] Cold-start collect với db=None → mỗi collector PG/CDC
    mở session RIÊNG từ MonitoringSessionLocal. KHÔNG dùng request session:
    nếu 1 query PG abort transaction, các collector PG/CDC sau dùng chung
    session sẽ fail dây chuyền (aborted-transaction). Pool monitoring (2+1)
    bound concurrency cold-start.
    """
    import time as _time

    from app.modules.monitoring.health_collector import collect_health_metrics
    from app.modules.monitoring.health_snapshot import (
        build_response,
        read_snapshot,
        write_snapshot,
    )

    snapshot = await read_snapshot()
    if snapshot is None:
        t0 = _time.perf_counter()
        metrics = await collect_health_metrics(None)
        collection_ms = int((_time.perf_counter() - t0) * 1000)
        await write_snapshot(metrics, collection_ms, source="api_cold_start")
        snapshot = await read_snapshot()
    return build_response(snapshot)


@router.get('/dashboard/activity', dependencies=[Depends(get_current_user)])
async def dashboard_activity(
    hours: int = Query(24, ge=1, le=168), db: AsyncSession = Depends(get_db),
):
    from app.modules.monitoring.dashboard_service import activity
    return await activity(db, hours)


@router.get('/dashboard/issues', dependencies=[Depends(require_roles('admin', 'de', 'da'))])
async def dashboard_issues(
    page: int = Query(1, ge=1, le=100000),
    page_size: int = Query(6, ge=1, le=50),
    search: str = Query('', max_length=200),
    kind: str = Query('all', pattern='^(all|table|pipeline)$'),
    db: AsyncSession = Depends(get_db),
):
    from app.modules.monitoring.dashboard_service import issues
    return await issues(db, page=page, page_size=page_size, search=search, kind=kind)


@router.get('/dashboard/incidents', dependencies=[Depends(require_roles('admin', 'de'))])
async def dashboard_incidents(db: AsyncSession = Depends(get_db)):
    from app.modules.monitoring.dashboard_service import incidents
    result = await incidents(db)
    return {**result, 'items': [AlertIncidentOut.model_validate(row) for row in result['items']]}


@router.get('/dashboard/portfolio', dependencies=[Depends(require_roles('admin', 'de', 'da'))])
async def pipeline_portfolio(
    dimension: str = Query('system', pattern='^(system|connection|db_type|pipeline_type|sync_mode|schedule_type)$'),
    system: str = Query('', max_length=100),
    pipeline_type: str = Query('', pattern='^(|batch|cdc)$'),
    db_type: str = Query('', max_length=30),
    hours: int = Query(0, ge=0, le=720),
    entity: str = Query('pipeline', pattern='^(pipeline|table)$'),
    state: str = Query('', pattern='^(|success|failed|partial_success|running|waiting|finalizing|canceled|not_run|no_activity|unknown|cdc_configured)$'),
    group: str = Query('', max_length=255),
    page: int = Query(1, ge=1, le=100000),
    page_size: int = Query(10, ge=1, le=50),
    db: AsyncSession = Depends(get_db),
):
    from app.modules.monitoring.pipeline_portfolio import portfolio
    return await portfolio(db, dimension=dimension, system=system, pipeline_type=pipeline_type,
                           db_type=db_type, hours=hours, entity=entity, state=state,
                           group=group, page=page, page_size=page_size)
