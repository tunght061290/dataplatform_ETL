"""Read-only dashboard projections. Queries touch platform metadata, never sources.

Latest attempt state is independent of the selected history window. We report
run failures, not data correctness or an inferred root cause. No per-pipeline
external probes, source COUNT, or mutation belongs on the overview request.
"""
from datetime import datetime, timedelta, timezone
import json

from sqlalchemy import func, select, text

from app.core.config import settings
from app.models.pipeline import Pipeline
from app.models.pipeline_run import PipelineRun
from app.modules.monitoring.models import AlertIncident
from app.modules.monitoring.service import MonitoringService


ISSUES_CTE = """
WITH latest_tables AS (
  SELECT DISTINCT ON (r.pipeline_id, t.source_schema, t.source_table)
    t.id, t.run_id, r.pipeline_id, p.name pipeline_name,
    p.pipeline_type, COALESCE(u.full_name, u.username) owner,
    t.source_schema, t.source_table, t.sink_table, t.ordinal, t.status,
    t.error_message, t.rows_written,
    COALESCE(t.finished_at, t.started_at, t.created_at) observed_at
  FROM pipeline_table_runs t
  JOIN pipeline_runs r ON r.id = t.run_id
  JOIN pipelines p ON p.id = r.pipeline_id
  LEFT JOIN users u ON u.id = p.created_by
  -- Only tables the pipeline still loads: a table dropped at the source and
  -- removed from the pipeline kept its last failure on the home page forever.
  WHERE EXISTS (
    SELECT 1 FROM pipeline_tables pt
    WHERE pt.pipeline_id = r.pipeline_id
      AND pt.source_table = t.source_table
      AND COALESCE(pt.source_schema, '') = COALESCE(t.source_schema, '')
  )
  ORDER BY r.pipeline_id, t.source_schema, t.source_table,
           r.created_at DESC, r.run_number DESC, t.created_at DESC, t.id DESC
), table_issues AS (
  SELECT id, 'table'::text kind, run_id, pipeline_id, pipeline_name,
    pipeline_type, owner, source_schema, source_table, sink_table, ordinal,
    LEFT(error_message, 2000) error_message, rows_written, observed_at
  FROM latest_tables WHERE status = 'failed'
), latest_runs AS (
  SELECT DISTINCT ON (r.pipeline_id)
    r.id, r.pipeline_id, p.name pipeline_name, p.pipeline_type,
    COALESCE(u.full_name, u.username) owner, r.status, r.error_message,
    r.rows_written, COALESCE(r.finished_at,r.started_at,r.created_at) observed_at
  FROM pipeline_runs r JOIN pipelines p ON p.id = r.pipeline_id
  LEFT JOIN users u ON u.id = p.created_by
  ORDER BY r.pipeline_id, r.created_at DESC, r.run_number DESC, r.id DESC
), issues AS (
  SELECT * FROM table_issues
  UNION ALL
  SELECT r.id, 'pipeline'::text, r.id, r.pipeline_id, r.pipeline_name,
    r.pipeline_type, r.owner, NULL::text, NULL::text, NULL::text, NULL::integer,
    LEFT(r.error_message, 2000), r.rows_written, r.observed_at
  FROM latest_runs r WHERE r.status IN ('failed','partial_success')
    AND NOT EXISTS (SELECT 1 FROM table_issues t WHERE t.run_id = r.id)
), filtered AS (
  SELECT * FROM issues WHERE (:kind = 'all' OR kind = :kind)
    AND (:search = '' OR
      CONCAT_WS(' ',pipeline_name,source_schema,source_table,sink_table,owner)
      ILIKE :pattern)
)
"""


async def issues(session, *, page=1, page_size=6, search='', kind='all'):
    await session.execute(text("SET LOCAL statement_timeout = '8s'"))
    # Bind all values. Escape LIKE wildcards so search means literal text.
    escaped = search.replace('\\', '\\\\').replace('%', '\\%').replace('_', '\\_')
    result = (await session.execute(text(ISSUES_CTE + """
SELECT (SELECT count(*) FROM filtered) total,
       (SELECT count(*) FROM issues) unfiltered_total,
       COALESCE((SELECT json_agg(item) FROM (
         SELECT * FROM filtered ORDER BY observed_at DESC, id DESC
         LIMIT :limit OFFSET :offset
       ) item), '[]'::json) items
"""), {'kind': kind, 'search': search, 'pattern': f'%{escaped}%',
       'limit': page_size, 'offset': (page - 1) * page_size})).mappings().one()
    items = result['items']
    return {**result, 'items': json.loads(items) if isinstance(items, str) else items,
            'page': page, 'page_size': page_size,
            'observed_at': datetime.now(timezone.utc)}


async def activity(session, hours=24):
    await session.execute(text("SET LOCAL statement_timeout = '8s'"))
    now = datetime.now(timezone.utc)
    since = now - timedelta(hours=hours)
    # Current stock and historical flow are explicit and independently named.
    stocks = (await session.execute(select(
        func.count().filter(Pipeline.pipeline_type == 'batch').label('batch_enabled'),
        func.count().filter(Pipeline.pipeline_type == 'cdc').label('cdc_enabled'),
    ).where(Pipeline.status == 'active'))).mappings().one()
    runs = (await session.execute(select(
        func.count().filter(PipelineRun.status == 'running').label('batch_running'),
        func.count().filter(PipelineRun.status.in_(['queued','pending','waiting_source'])).label('batch_waiting'),
    ).join(Pipeline, Pipeline.id == PipelineRun.pipeline_id)
      .where(Pipeline.pipeline_type == 'batch'))).mappings().one()
    terminal = (await session.execute(select(
        PipelineRun.status, func.count().label('n'),
    ).where(PipelineRun.finished_at >= since, PipelineRun.finished_at <= now,
            PipelineRun.status.in_(['success','failed','partial_success','canceled']))
      .group_by(PipelineRun.status))).all()
    counts = {name: 0 for name in ['success','failed','partial_success','canceled']}
    counts.update({row.status: row.n for row in terminal})
    return {**stocks, **runs, 'outcomes': counts,
            'completed': sum(counts.values()), 'window_start': since,
            'window_end': now, 'observed_at': now, 'timezone': settings.APP_TIMEZONE}


async def incidents(session):
    await session.execute(text("SET LOCAL statement_timeout = '8s'"))
    rows = await MonitoringService(session).list_incidents(unresolved_only=True, limit=4)
    total = await session.scalar(select(func.count()).select_from(AlertIncident)
                                 .where(AlertIncident.resolved_at.is_(None)))
    return {'items': rows, 'total': total or 0, 'observed_at': datetime.now(timezone.utc)}
