"""Lake Sync Status Views — expose ingest + transform sync as PG VIEWs.

Revision ID: 060_lake_sync_status_views
Revises: 059_transform_subjects
Create Date: 2026-05-22

Background
----------
Downstream consumers (BI, dashboards, next-stage pipelines) often ask:
"Bảng X đã sync hôm nay chưa?" Trước đây phải gọi REST API hoặc cross-join
pipelines × pipeline_runs ad-hoc. Migration này expose 3 SQL-queryable VIEW
trong public schema để consumer query trực tiếp.

Views
-----
1. v_pipeline_sync_status   — per sink_table, ingest (batch + CDC).
2. v_transform_sync_status  — per model, transform.
3. v_lake_sync_status       — UNION ALL của 2 view trên (consumer-facing).

Đặc thù
-------
- BATCH: cờ = pipeline_table_runs.status='success' + finished_at hôm nay (VN tz).
- CDC:   cờ = cdc_stream_metrics.observed_at trong 2 phút gần đây
         (CDC run KHÔNG bao giờ finish — stay status='running', heartbeat
         qua bảng cdc_stream_metrics polled mỗi ~30s).
- TRANSFORM (materialization='view'): luôn is_today_closed=1 (SQL view stateless).
- TRANSFORM (materialization='table'|'incremental'): cờ = transform_runs.status='success'
         + finished_at hôm nay.
- Chỉ tính pipelines.status='active' / transform_models.status='active'
  — bỏ qua draft / inactive / archived để consumer thấy view "sạch".

Index
-----
idx_ptr_sink_finished trên pipeline_table_runs(sink_table, finished_at DESC)
giúp LATERAL subquery nhanh khi join theo sink_table. Indexes hiện có
(idx_cdc_metrics_recent, ix_transform_runs_model_created) đã đủ.

Pattern-based pipelines (sink_table NULL ở level pipelines) không xuất hiện
trong view nếu chưa trigger lần nào — vì JOIN pipeline_tables (rỗng). Đây
là đúng behavior, không lừa dối "đã sync".

Tz
--
finished_at + observed_at đều DateTime(timezone=True) — convert sang
'Asia/Ho_Chi_Minh' để xác định "hôm nay" theo business calendar VN.
"""
from typing import Sequence, Union

from alembic import op


revision: str = "060_lake_sync_status_views"
down_revision: Union[str, None] = "059_transform_subjects"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


VIEW_PIPELINE_SQL = """
CREATE OR REPLACE VIEW public.v_pipeline_sync_status AS
SELECT
    p.id                                              AS pipeline_id,
    p.name                                            AS pipeline_name,
    p.pipeline_type                                   AS job_kind,
    pt.source_schema,
    pt.source_table,
    pt.sink_table,
    p.sink_database || '.' || p.sink_schema || '.' || pt.sink_table AS sink_fqn,
    p.sink_database,
    p.sink_schema,
    CASE
        WHEN p.pipeline_type = 'batch' THEN btr.status
        WHEN p.pipeline_type = 'cdc'   THEN
            CASE WHEN cdc_hb.observed_at IS NOT NULL
                      AND cdc_hb.observed_at >= NOW() - INTERVAL '2 minutes'
                 THEN 'streaming'
                 WHEN cdc_hb.observed_at IS NOT NULL
                 THEN 'stalled'
                 ELSE 'no_heartbeat'
            END
    END                                               AS last_status,
    CASE WHEN p.pipeline_type = 'batch'
         THEN btr.started_at
         ELSE cdc_hb.observed_at
    END                                               AS last_event_at,
    CASE WHEN p.pipeline_type = 'batch'
         THEN btr.finished_at
         ELSE cdc_hb.observed_at
    END                                               AS last_finished_at,
    CASE WHEN p.pipeline_type = 'batch'
         THEN btr.rows_written
         ELSE cdc_hb.rows_written_total
    END                                               AS last_rows_written,
    DATE(
        COALESCE(btr.finished_at, cdc_hb.observed_at)
            AT TIME ZONE 'Asia/Ho_Chi_Minh'
    )                                                 AS last_sync_date_vn,
    CASE
        WHEN p.pipeline_type = 'batch'
             AND btr.status = 'success'
             AND DATE(btr.finished_at AT TIME ZONE 'Asia/Ho_Chi_Minh')
                 = (CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Ho_Chi_Minh')::date
        THEN 1
        WHEN p.pipeline_type = 'cdc'
             AND cdc_hb.observed_at IS NOT NULL
             AND cdc_hb.observed_at >= NOW() - INTERVAL '2 minutes'
        THEN 1
        ELSE 0
    END                                               AS is_today_closed
FROM public.pipelines p
JOIN public.pipeline_tables pt ON pt.pipeline_id = p.id
LEFT JOIN LATERAL (
    SELECT ptr.status, ptr.started_at, ptr.finished_at, ptr.rows_written
    FROM public.pipeline_table_runs ptr
    JOIN public.pipeline_runs r ON r.id = ptr.run_id
    WHERE r.pipeline_id = p.id
      AND ptr.sink_table = pt.sink_table
      AND p.pipeline_type = 'batch'
    ORDER BY ptr.finished_at DESC NULLS LAST, ptr.started_at DESC NULLS LAST
    LIMIT 1
) btr ON true
LEFT JOIN LATERAL (
    SELECT observed_at, rows_written_total
    FROM public.cdc_stream_metrics
    WHERE pipeline_id = p.id
      AND p.pipeline_type = 'cdc'
    ORDER BY observed_at DESC
    LIMIT 1
) cdc_hb ON true
WHERE p.status = 'active';
"""

VIEW_PIPELINE_COMMENT = """
COMMENT ON VIEW public.v_pipeline_sync_status IS
'Per-table sync status for ingest pipelines (batch + CDC). '
'Batch: last pipeline_table_runs.status=success today (VN tz). '
'CDC: cdc_stream_metrics.observed_at within 2 minutes = streaming. '
'Filters status=active only. Pattern pipelines without pipeline_tables rows are excluded.';
"""

VIEW_TRANSFORM_SQL = """
CREATE OR REPLACE VIEW public.v_transform_sync_status AS
SELECT
    m.id                                              AS model_id,
    m.model_name,
    m.target_database || '.' || m.target_schema || '.' || m.model_name AS sink_fqn,
    m.target_database,
    m.target_schema,
    m.model_name                                      AS sink_table,
    m.materialization,
    'transform'                                       AS job_kind,
    CASE
        WHEN m.materialization = 'view' THEN 'always_fresh'
        ELSE r.status
    END                                               AS last_status,
    r.started_at                                      AS last_event_at,
    r.finished_at                                     AS last_finished_at,
    r.rows_written                                    AS last_rows_written,
    CASE WHEN m.materialization = 'view'
         THEN (CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Ho_Chi_Minh')::date
         ELSE DATE(r.finished_at AT TIME ZONE 'Asia/Ho_Chi_Minh')
    END                                               AS last_sync_date_vn,
    CASE
        WHEN m.materialization = 'view' THEN 1
        WHEN r.status = 'success'
             AND DATE(r.finished_at AT TIME ZONE 'Asia/Ho_Chi_Minh')
                 = (CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Ho_Chi_Minh')::date
        THEN 1
        ELSE 0
    END                                               AS is_today_closed
FROM public.transform_models m
LEFT JOIN LATERAL (
    SELECT status, started_at, finished_at, rows_written
    FROM public.transform_runs
    WHERE model_id = m.id AND status = 'success'
    ORDER BY finished_at DESC NULLS LAST
    LIMIT 1
) r ON true
WHERE m.status = 'active';
"""

VIEW_TRANSFORM_COMMENT = """
COMMENT ON VIEW public.v_transform_sync_status IS
'Per-model sync status for transform models. '
'materialization=view: always_fresh (stateless SQL view). '
'materialization=table/incremental: last transform_runs.status=success today (VN tz).';
"""

VIEW_LAKE_SQL = """
CREATE OR REPLACE VIEW public.v_lake_sync_status AS
SELECT
    pipeline_id::text AS entity_id,
    pipeline_name     AS entity_name,
    job_kind,
    sink_database, sink_schema, sink_table, sink_fqn,
    last_status, last_event_at, last_finished_at,
    last_rows_written, last_sync_date_vn, is_today_closed
FROM public.v_pipeline_sync_status
UNION ALL
SELECT
    model_id::text,
    model_name,
    job_kind,
    target_database, target_schema, sink_table, sink_fqn,
    last_status, last_event_at, last_finished_at,
    last_rows_written, last_sync_date_vn, is_today_closed
FROM public.v_transform_sync_status;
"""

VIEW_LAKE_COMMENT = """
COMMENT ON VIEW public.v_lake_sync_status IS
'Unified sync status across ingest + transform. '
'Query by sink_fqn (e.g. ''bronze.raw.transactions'') or sink_table to ask: '
'"is this lake table synced today?". is_today_closed=1 means yes (VN business day).';
"""


def upgrade() -> None:
    # Index hỗ trợ LATERAL theo sink_table + finished_at DESC.
    # CONCURRENTLY=False vì migration chạy trong transaction;
    # bảng pipeline_table_runs hiện size nhỏ, không cần lock-free.
    op.create_index(
        "idx_ptr_sink_finished",
        "pipeline_table_runs",
        ["sink_table", "finished_at"],
        postgresql_ops={"finished_at": "DESC NULLS LAST"},
    )

    op.execute(VIEW_PIPELINE_SQL)
    op.execute(VIEW_PIPELINE_COMMENT)
    op.execute(VIEW_TRANSFORM_SQL)
    op.execute(VIEW_TRANSFORM_COMMENT)
    op.execute(VIEW_LAKE_SQL)
    op.execute(VIEW_LAKE_COMMENT)


def downgrade() -> None:
    # Drop in reverse dependency order (UNION view first, then base views,
    # then index).
    op.execute("DROP VIEW IF EXISTS public.v_lake_sync_status")
    op.execute("DROP VIEW IF EXISTS public.v_transform_sync_status")
    op.execute("DROP VIEW IF EXISTS public.v_pipeline_sync_status")
    op.drop_index("idx_ptr_sink_finished", table_name="pipeline_table_runs")
