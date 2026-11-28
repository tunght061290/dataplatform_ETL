"""Pipeline/table inventory with latest-attempt outcomes, aggregated in SQL.

No source probes. Counts are inventory entries, never counts of retries. CDC
configuration is counted but cannot establish stream health. Source-system
labels come from the configured connection prefix, not parsed pipeline names.
"""
from datetime import datetime, timedelta, timezone
import json

from sqlalchemy import text

DIMENSIONS = {'system', 'connection', 'db_type', 'pipeline_type', 'sync_mode', 'schedule_type'}
STATES = ('success', 'failed', 'partial_success', 'running', 'waiting',
          'finalizing', 'canceled', 'not_run', 'no_activity', 'unknown', 'cdc_configured')

BASE = """
WITH scope AS MATERIALIZED (
 SELECT p.id pipeline_id,p.name pipeline_name,p.pipeline_type,p.source_connection_id,
   c.name connection,COALESCE(NULLIF(upper(trim(c.sink_table_prefix)),''),c.slug) system,
   c.db_type,p.schedule_type,p.status configuration_status,p.source_schema,p.source_table,
   p.sink_table,p.cdc_config,p.sync_mode root_sync_mode,
   CASE WHEN p.pipeline_type='cdc' THEN 'cdc'
        WHEN modes.n>1 THEN 'mixed' ELSE COALESCE(modes.mode,p.sync_mode) END sync_mode
 FROM pipelines p JOIN connections c ON c.id=p.source_connection_id
 LEFT JOIN LATERAL (SELECT count(DISTINCT sync_mode) n,min(sync_mode) mode
                    FROM pipeline_tables WHERE pipeline_id=p.id) modes ON true
 WHERE (:system='' OR COALESCE(NULLIF(upper(trim(c.sink_table_prefix)),''),c.slug)=:system)
   AND (:pipeline_type='' OR p.pipeline_type=:pipeline_type)
   AND (:db_type='' OR c.db_type=:db_type)
), inventory_raw AS (
 SELECT p.pipeline_id,t.id::text entity_id,t.source_schema,t.source_table,
   CASE WHEN COALESCE(t.sink_version,1)>1 THEN t.sink_table||'_v'||t.sink_version::text ELSE t.sink_table END sink_table
 FROM scope p JOIN pipeline_tables t ON t.pipeline_id=p.pipeline_id WHERE p.pipeline_type<>'cdc'
 UNION ALL
 SELECT p.pipeline_id,p.pipeline_id::text||'/legacy',p.source_schema,p.source_table,p.sink_table
 FROM scope p WHERE p.pipeline_type<>'cdc' AND p.source_table IS NOT NULL
   AND NOT EXISTS (SELECT 1 FROM pipeline_tables t WHERE t.pipeline_id=p.pipeline_id)
 UNION ALL
 SELECT p.pipeline_id,p.pipeline_id::text||'/cdc/'||x.ordinality::text,
   x.item->>'source_schema',x.item->>'source_table',x.item->>'sink_table'
 FROM scope p CROSS JOIN LATERAL jsonb_array_elements(
   CASE WHEN jsonb_typeof(p.cdc_config->'_tables')='array' THEN p.cdc_config->'_tables' ELSE '[]'::jsonb END
 ) WITH ORDINALITY x(item,ordinality)
 WHERE p.pipeline_type='cdc' AND x.item->>'source_table' IS NOT NULL
), inventory AS (
 SELECT DISTINCT ON (pipeline_id,source_schema,source_table,sink_table) *
 FROM inventory_raw ORDER BY pipeline_id,source_schema,source_table,sink_table,entity_id
), latest_runs AS MATERIALIZED (
 SELECT DISTINCT ON(r.pipeline_id) r.id,r.pipeline_id,r.status,r.finished_at,r.started_at,r.created_at,r.error_message,
   r.metadata->'verification'->>'status' verification_status
 FROM pipeline_runs r JOIN scope p ON p.pipeline_id=r.pipeline_id
 ORDER BY r.pipeline_id,r.created_at DESC,r.run_number DESC,r.id DESC
), table_attempts AS (
 SELECT DISTINCT ON(i.entity_id) i.entity_id,t.run_id,t.status,t.error_message,
   COALESCE(t.finished_at,t.started_at,t.created_at) observed_at,r.status run_status
 FROM inventory i JOIN pipeline_table_runs t ON t.source_table=i.source_table
   AND t.source_schema IS NOT DISTINCT FROM i.source_schema AND t.sink_table=i.sink_table
 JOIN pipeline_runs r ON r.id=t.run_id AND r.pipeline_id=i.pipeline_id
 ORDER BY i.entity_id,r.created_at DESC,r.run_number DESC,t.created_at DESC,t.id DESC
), pipeline_entities AS (
 SELECT p.pipeline_id,p.pipeline_name,p.pipeline_type,p.source_connection_id,p.connection,p.system,
   p.db_type,p.schedule_type,p.configuration_status,p.sync_mode,p.pipeline_id::text entity_id,'pipeline'::text entity_kind,
   NULL::text table_schema,NULL::text table_name,NULL::text target_table,
   r.id run_id,COALESCE(r.finished_at,r.started_at,r.created_at) observed_at,
   LEFT(r.error_message,1000) error_message,
   CASE WHEN p.pipeline_type='cdc' THEN 'cdc_configured'
        WHEN r.id IS NULL THEN 'not_run'
        WHEN r.status IN ('success','failed','partial_success','running','canceled') THEN r.status
        WHEN r.status IN ('pending','queued','waiting_source') THEN 'waiting'
        ELSE 'unknown' END raw_state,
   (p.pipeline_type<>'cdc' AND r.status='success' AND upper(r.verification_status)='MATCH') verified
 FROM scope p LEFT JOIN latest_runs r ON r.pipeline_id=p.pipeline_id
), table_entities AS (
 SELECT p.pipeline_id,p.pipeline_name,p.pipeline_type,p.source_connection_id,p.connection,p.system,
   p.db_type,p.schedule_type,p.configuration_status,p.sync_mode,i.entity_id,'table'::text entity_kind,i.source_schema table_schema,
   i.source_table table_name,i.sink_table target_table,
   CASE WHEN rs.state IN ('maintenance','loading','verifying','failed')
                  AND rs.active_run_id IS DISTINCT FROM t.run_id THEN NULL ELSE t.run_id END run_id,
   CASE WHEN rs.state IN ('maintenance','loading','verifying','failed') THEN rs.state_changed_at ELSE t.observed_at END observed_at,
   LEFT(COALESCE(rs.error_message,t.error_message),1000) error_message,
   CASE WHEN p.pipeline_type='cdc' THEN 'cdc_configured'
        WHEN rs.state IN ('maintenance','loading','verifying') THEN 'finalizing'
        WHEN rs.state='failed' THEN 'failed'
        WHEN t.run_id IS NULL THEN 'not_run'
        WHEN t.status='success' AND t.run_status NOT IN ('success','partial_success') THEN 'finalizing'
        WHEN t.status IN ('success','failed','partial_success','running','canceled') THEN t.status
        WHEN t.status IN ('pending','queued','waiting_source') THEN 'waiting'
        ELSE 'unknown' END raw_state,
   false verified
 FROM inventory i JOIN scope p ON p.pipeline_id=i.pipeline_id
 LEFT JOIN table_attempts t ON t.entity_id=i.entity_id
 LEFT JOIN batch_table_refresh_states rs ON rs.target_table=i.sink_table AND p.pipeline_type<>'cdc'
), entities AS MATERIALIZED (
 SELECT *,CASE WHEN CAST(:since AS timestamptz) IS NOT NULL AND raw_state IN ('success','failed','partial_success','canceled','unknown')
                    AND observed_at<CAST(:since AS timestamptz) THEN 'no_activity' ELSE raw_state END state
 FROM (SELECT * FROM pipeline_entities UNION ALL SELECT * FROM table_entities) combined
)
"""


def _decode(value):
    return json.loads(value) if isinstance(value, str) else value


async def portfolio(session, *, dimension='system', system='', pipeline_type='', db_type='',
                    hours=0, entity='pipeline', state='', group='', page=1, page_size=10):
    if dimension not in DIMENSIONS:
        raise ValueError('Invalid grouping dimension')
    now = datetime.now(timezone.utc)
    await session.execute(text("SET LOCAL statement_timeout = '8s'"))
    # Only the allowlisted column is interpolated; all user values are bound.
    counts = ','.join(f"count(*) FILTER (WHERE state='{name}') AS {name}" for name in STATES)
    statement = BASE + f"""
, totals AS (
 SELECT entity_kind,count(*) total,{counts},count(*) FILTER (WHERE verified AND state='success') verified
 FROM entities GROUP BY entity_kind
), grouped AS (
 SELECT COALESCE({dimension},'unknown') group_key,entity_kind,count(*) total,{counts},
   count(*) FILTER (WHERE verified AND state='success') verified
 FROM entities GROUP BY group_key,entity_kind
), details AS (
 SELECT entity_id,entity_kind,pipeline_id,pipeline_name,pipeline_type,system,connection,db_type,sync_mode,
   table_schema,table_name,target_table,run_id,observed_at,error_message,state,configuration_status,verified
 FROM entities WHERE entity_kind=:entity AND (:state='' OR state=:state)
   AND (:group='' OR COALESCE({dimension},'unknown')=:group)
)
SELECT json_build_object(
 'systems',(SELECT json_agg(v ORDER BY v) FROM (SELECT DISTINCT COALESCE(NULLIF(upper(trim(c.sink_table_prefix)),''),c.slug) v FROM connections c JOIN pipelines p ON p.source_connection_id=c.id) f),
 'db_types',(SELECT json_agg(v ORDER BY v) FROM (SELECT DISTINCT c.db_type v FROM connections c JOIN pipelines p ON p.source_connection_id=c.id) f)
 ) facets,
 COALESCE((SELECT json_agg(x) FROM totals x),'[]'::json) totals,
 COALESCE((SELECT json_agg(x ORDER BY group_key,entity_kind) FROM grouped x),'[]'::json) groups,
 (SELECT count(*) FROM details) detail_total,
 COALESCE((SELECT json_agg(x) FROM (SELECT * FROM details
   ORDER BY CASE WHEN state IN ('failed','partial_success') THEN 0 ELSE 1 END,
            pipeline_name,table_schema,table_name,entity_id LIMIT :limit OFFSET :offset) x),'[]'::json) items,
 (SELECT count(*) FROM scope p WHERE NOT EXISTS(SELECT 1 FROM inventory i WHERE i.pipeline_id=p.pipeline_id)) pipelines_without_table_inventory,
 (SELECT count(DISTINCT (p.source_connection_id,i.source_schema,i.source_table))
   FROM inventory i JOIN scope p ON p.pipeline_id=i.pipeline_id) distinct_source_tables
"""
    params = {'system':system, 'pipeline_type':pipeline_type, 'db_type':db_type,
              'since':now-timedelta(hours=hours) if hours else None,
              'entity':entity, 'state':state, 'group':group, 'limit':page_size,
              'offset':(page-1)*page_size}
    result = (await session.execute(text(statement), params)).mappings().one()
    decoded = {key:_decode(result[key]) for key in ('totals','groups','items','facets')}
    found = {row['entity_kind']:row for row in decoded['totals']}
    decoded['totals'] = [found.get(kind, {'entity_kind':kind, 'total':0, 'verified':0,
                                      **{state:0 for state in STATES}})
                         for kind in ('pipeline','table')]
    return {**result, **decoded,
            'observed_at':now, 'hours':hours, 'dimension':dimension,'page':page,'page_size':page_size}
