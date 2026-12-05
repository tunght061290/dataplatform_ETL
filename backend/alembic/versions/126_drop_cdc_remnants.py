"""Drop the CDC and dbt remnants left after the platform became batch-only.

The CDC module (capture, Kafka job B, bulk snapshot, table operations, drift
inbox) and the dbt staging generator were removed from the code earlier; their
tables and columns stayed behind, always empty, and kept CDC branches alive in
monitoring, reconciliation and the UI (2026-12-05):

- tables `cdc_table_operations`, `cdc_stream_metrics`, `cdc_schema_drifts`
- `pipelines`: `cdc_config`, `cdc_tolerance_seconds`, `seatunnel_job_id_b`,
  `seatunnel_job_config_b`, `bulk_state`, `last_reconciled_at` (CDC
  reconciliation cadence watermark), `dbt_model_name`
- `pipeline_tables.backfill_*` (CDC target completeness and its waiver)
- `pipeline_reconciliation_rules.tolerance_seconds` (CDC lag tolerance)
- CDC alert rows in `subscription_matrix`
- `pipelines.pipeline_type` may only be 'batch' from now on
- the consumer-facing view `v_pipeline_sync_status` (read through
  `v_lake_sync_status`) keeps its columns but loses the CDC heartbeat branch
  that read `cdc_stream_metrics`

The upgrade refuses to run while any CDC pipeline still exists, so an install
that somehow kept one is told instead of losing its configuration. Downgrade
recreates the structure (empty); the dropped values are not restorable.
"""
from __future__ import annotations

from alembic import op

revision = "126_drop_cdc_remnants"
down_revision = "125_source_set_patterns"
branch_labels = None
depends_on = None

_CDC_EVENTS = ("CDC_LAG_WARNING", "CDC_LAG_ERROR", "CDC_PIPELINE_FAILED", "CDC_DRIFT_STALE")

# Same columns, names and types as before (CREATE OR REPLACE VIEW requires
# it, and v_lake_sync_status selects from this view).
_SYNC_VIEW_BATCH = """
CREATE OR REPLACE VIEW public.v_pipeline_sync_status AS
SELECT p.id AS pipeline_id,
    p.name AS pipeline_name,
    p.pipeline_type AS job_kind,
    pt.source_schema,
    pt.source_table,
    pt.sink_table,
    (((p.sink_database::text || '.'::text) || p.sink_schema::text) || '.'::text)
        || pt.sink_table::text AS sink_fqn,
    p.sink_database,
    p.sink_schema,
    btr.status::character varying AS last_status,
    btr.started_at AS last_event_at,
    btr.finished_at AS last_finished_at,
    btr.rows_written AS last_rows_written,
    date(btr.finished_at AT TIME ZONE 'Asia/Ho_Chi_Minh'::text) AS last_sync_date_vn,
    CASE
        WHEN btr.status::text = 'success'::text
         AND date(btr.finished_at AT TIME ZONE 'Asia/Ho_Chi_Minh'::text)
             = (CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Ho_Chi_Minh'::text)::date THEN 1
        ELSE 0
    END AS is_today_closed
FROM pipelines p
JOIN pipeline_tables pt ON pt.pipeline_id = p.id
LEFT JOIN LATERAL (
    SELECT ptr.status, ptr.started_at, ptr.finished_at, ptr.rows_written
    FROM pipeline_table_runs ptr
    JOIN pipeline_runs r ON r.id = ptr.run_id
    WHERE r.pipeline_id = p.id AND ptr.sink_table::text = pt.sink_table::text
    ORDER BY ptr.finished_at DESC NULLS LAST, ptr.started_at DESC NULLS LAST
    LIMIT 1
) btr ON true
WHERE p.status::text = 'active'::text;
COMMENT ON VIEW public.v_pipeline_sync_status IS
'Per-table sync status for batch ingest pipelines: last pipeline_table_runs.status=success today (VN tz). Filters status=active only. Pattern pipelines without pipeline_tables rows are excluded.';
"""

# The definition 060 created, as PostgreSQL printed it before this revision.
_SYNC_VIEW_WITH_CDC = """
CREATE OR REPLACE VIEW public.v_pipeline_sync_status AS
SELECT p.id AS pipeline_id,
    p.name AS pipeline_name,
    p.pipeline_type AS job_kind,
    pt.source_schema,
    pt.source_table,
    pt.sink_table,
    (((p.sink_database::text || '.'::text) || p.sink_schema::text) || '.'::text)
        || pt.sink_table::text AS sink_fqn,
    p.sink_database,
    p.sink_schema,
    CASE
        WHEN p.pipeline_type::text = 'batch'::text THEN btr.status
        WHEN p.pipeline_type::text = 'cdc'::text THEN
            CASE
                WHEN cdc_hb.observed_at IS NOT NULL
                 AND cdc_hb.observed_at >= (now() - '00:02:00'::interval) THEN 'streaming'::text
                WHEN cdc_hb.observed_at IS NOT NULL THEN 'stalled'::text
                ELSE 'no_heartbeat'::text
            END::character varying
        ELSE NULL::character varying
    END AS last_status,
    CASE WHEN p.pipeline_type::text = 'batch'::text THEN btr.started_at
         ELSE cdc_hb.observed_at END AS last_event_at,
    CASE WHEN p.pipeline_type::text = 'batch'::text THEN btr.finished_at
         ELSE cdc_hb.observed_at END AS last_finished_at,
    CASE WHEN p.pipeline_type::text = 'batch'::text THEN btr.rows_written
         ELSE cdc_hb.rows_written_total END AS last_rows_written,
    date(COALESCE(btr.finished_at, cdc_hb.observed_at) AT TIME ZONE 'Asia/Ho_Chi_Minh'::text)
        AS last_sync_date_vn,
    CASE
        WHEN p.pipeline_type::text = 'batch'::text AND btr.status::text = 'success'::text
         AND date(btr.finished_at AT TIME ZONE 'Asia/Ho_Chi_Minh'::text)
             = (CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Ho_Chi_Minh'::text)::date THEN 1
        WHEN p.pipeline_type::text = 'cdc'::text AND cdc_hb.observed_at IS NOT NULL
         AND cdc_hb.observed_at >= (now() - '00:02:00'::interval) THEN 1
        ELSE 0
    END AS is_today_closed
FROM pipelines p
JOIN pipeline_tables pt ON pt.pipeline_id = p.id
LEFT JOIN LATERAL (
    SELECT ptr.status, ptr.started_at, ptr.finished_at, ptr.rows_written
    FROM pipeline_table_runs ptr
    JOIN pipeline_runs r ON r.id = ptr.run_id
    WHERE r.pipeline_id = p.id AND ptr.sink_table::text = pt.sink_table::text
      AND p.pipeline_type::text = 'batch'::text
    ORDER BY ptr.finished_at DESC NULLS LAST, ptr.started_at DESC NULLS LAST
    LIMIT 1
) btr ON true
LEFT JOIN LATERAL (
    SELECT cdc_stream_metrics.observed_at, cdc_stream_metrics.rows_written_total
    FROM cdc_stream_metrics
    WHERE cdc_stream_metrics.pipeline_id = p.id AND p.pipeline_type::text = 'cdc'::text
    ORDER BY cdc_stream_metrics.observed_at DESC
    LIMIT 1
) cdc_hb ON true
WHERE p.status::text = 'active'::text;
COMMENT ON VIEW public.v_pipeline_sync_status IS
'Per-table sync status for ingest pipelines (batch + CDC). Batch: last pipeline_table_runs.status=success today (VN tz). CDC: cdc_stream_metrics.observed_at within 2 minutes = streaming. Filters status=active only. Pattern pipelines without pipeline_tables rows are excluded.';
"""


def _execute_each(sql: str) -> None:
    """asyncpg runs one command per call; split a script on statement ends."""
    for statement in sql.split(";\n"):
        if statement.strip():
            op.execute(statement)


def upgrade() -> None:
    op.execute(
        """
        DO $$
        BEGIN
            IF EXISTS (SELECT 1 FROM pipelines WHERE pipeline_type = 'cdc') THEN
                RAISE EXCEPTION
                    'CDC pipelines still exist; delete them before upgrading '
                    '(CDC is no longer part of this platform)';
            END IF;
        END $$;
        """
    )

    # The view read cdc_stream_metrics; rewrite it before the table goes.
    _execute_each(_SYNC_VIEW_BATCH)

    op.execute("DROP TABLE IF EXISTS cdc_table_operations")
    op.execute("DROP TABLE IF EXISTS cdc_stream_metrics")
    op.execute("DROP TABLE IF EXISTS cdc_schema_drifts")

    op.execute("DROP INDEX IF EXISTS ux_pipelines_cdc_binlog_server_id")
    op.execute("DROP INDEX IF EXISTS idx_pipelines_cdc_recon_due")
    op.execute("DROP INDEX IF EXISTS idx_pipelines_bulk_phase")
    op.execute("DROP INDEX IF EXISTS idx_pipeline_tables_backfill_state")

    for col in (
        "cdc_config",
        "cdc_tolerance_seconds",
        "seatunnel_job_id_b",
        "seatunnel_job_config_b",
        "bulk_state",
        "last_reconciled_at",
        "dbt_model_name",
    ):
        op.execute(f"ALTER TABLE pipelines DROP COLUMN IF EXISTS {col}")
    for col in (
        "backfill_state",
        "backfill_state_at",
        "backfill_source_position",
        "backfill_target_fingerprint",
        "backfill_waived_at",
        "backfill_waived_by",
        "backfill_waived_reason",
    ):
        op.execute(f"ALTER TABLE pipeline_tables DROP COLUMN IF EXISTS {col}")
    op.execute(
        "ALTER TABLE pipeline_reconciliation_rules DROP COLUMN IF EXISTS tolerance_seconds"
    )

    events = ", ".join(f"'{e}'" for e in _CDC_EVENTS)
    op.execute(f"DELETE FROM subscription_matrix WHERE event_type IN ({events})")

    op.execute("ALTER TABLE pipelines DROP CONSTRAINT IF EXISTS ck_pipelines_pipeline_type")
    op.execute(
        "ALTER TABLE pipelines ADD CONSTRAINT ck_pipelines_pipeline_type "
        "CHECK (pipeline_type = 'batch')"
    )


def downgrade() -> None:
    op.execute("ALTER TABLE pipelines DROP CONSTRAINT IF EXISTS ck_pipelines_pipeline_type")
    op.execute(
        "ALTER TABLE pipelines ADD CONSTRAINT ck_pipelines_pipeline_type "
        "CHECK (pipeline_type IN ('batch', 'cdc'))"
    )

    _execute_each(
        """
        ALTER TABLE pipelines
            ADD COLUMN IF NOT EXISTS cdc_config jsonb,
            ADD COLUMN IF NOT EXISTS cdc_tolerance_seconds integer,
            ADD COLUMN IF NOT EXISTS seatunnel_job_id_b varchar(100),
            ADD COLUMN IF NOT EXISTS seatunnel_job_config_b text,
            ADD COLUMN IF NOT EXISTS bulk_state jsonb,
            ADD COLUMN IF NOT EXISTS last_reconciled_at timestamptz,
            ADD COLUMN IF NOT EXISTS dbt_model_name varchar(255);
        ALTER TABLE pipeline_tables
            ADD COLUMN IF NOT EXISTS backfill_state varchar(20) NOT NULL DEFAULT 'not_applicable',
            ADD COLUMN IF NOT EXISTS backfill_state_at timestamptz,
            ADD COLUMN IF NOT EXISTS backfill_source_position jsonb,
            ADD COLUMN IF NOT EXISTS backfill_target_fingerprint varchar(32),
            ADD COLUMN IF NOT EXISTS backfill_waived_at timestamptz,
            ADD COLUMN IF NOT EXISTS backfill_waived_by uuid,
            ADD COLUMN IF NOT EXISTS backfill_waived_reason text;
        ALTER TABLE pipeline_reconciliation_rules
            ADD COLUMN IF NOT EXISTS tolerance_seconds integer;

        CREATE UNIQUE INDEX IF NOT EXISTS ux_pipelines_cdc_binlog_server_id
            ON pipelines ((cdc_config ->> 'server_id'))
            WHERE pipeline_type = 'cdc' AND cdc_config ->> 'capture_method' = 'binlog'
              AND cdc_config ->> 'server_id' IS NOT NULL;
        CREATE INDEX IF NOT EXISTS idx_pipelines_cdc_recon_due
            ON pipelines (last_reconciled_at NULLS FIRST)
            WHERE pipeline_type = 'cdc' AND reconciliation_enabled = true;
        CREATE INDEX IF NOT EXISTS idx_pipelines_bulk_phase
            ON pipelines ((bulk_state ->> 'phase')) WHERE bulk_state IS NOT NULL;
        CREATE INDEX IF NOT EXISTS idx_pipeline_tables_backfill_state
            ON pipeline_tables (pipeline_id, backfill_state);

        CREATE TABLE IF NOT EXISTS cdc_schema_drifts (
            id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
            pipeline_id uuid NOT NULL REFERENCES pipelines(id) ON DELETE CASCADE,
            source_schema varchar(128) NOT NULL,
            source_table varchar(128) NOT NULL,
            sink_table varchar(128) NOT NULL,
            change_type varchar(32) NOT NULL,
            column_name varchar(128) NOT NULL,
            source_data_type varchar(64),
            prev_data_type varchar(64),
            is_nullable boolean,
            status varchar(16) NOT NULL DEFAULT 'pending',
            detected_at timestamptz NOT NULL DEFAULT now(),
            resolved_at timestamptz,
            applied_at timestamptz,
            resolved_by uuid,
            error_message text,
            metadata jsonb
        );
        CREATE INDEX IF NOT EXISTS idx_cdc_drift_pipe_status
            ON cdc_schema_drifts (pipeline_id, status, detected_at DESC);
        CREATE UNIQUE INDEX IF NOT EXISTS idx_cdc_drift_unique_pending
            ON cdc_schema_drifts (pipeline_id, source_schema, source_table, column_name, change_type)
            WHERE status = 'pending';

        CREATE TABLE IF NOT EXISTS cdc_stream_metrics (
            pipeline_id uuid NOT NULL REFERENCES pipelines(id) ON DELETE CASCADE,
            observed_at timestamptz NOT NULL DEFAULT now(),
            source_lag_ms bigint,
            target_lag_ms bigint,
            events_per_sec integer,
            bytes_per_sec bigint,
            rows_read_total bigint,
            rows_written_total bigint,
            error_count integer NOT NULL DEFAULT 0,
            last_error text,
            phase varchar(16),
            table_metrics jsonb,
            snapshot_scn bigint,
            cdc_start_scn bigint,
            PRIMARY KEY (pipeline_id, observed_at)
        );
        CREATE INDEX IF NOT EXISTS idx_cdc_metrics_recent
            ON cdc_stream_metrics (pipeline_id, observed_at DESC);

        CREATE TABLE IF NOT EXISTS cdc_table_operations (
            id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
            pipeline_id uuid NOT NULL REFERENCES pipelines(id) ON DELETE CASCADE,
            kind varchar(20) NOT NULL DEFAULT 'add_tables',
            stage varchar(32) NOT NULL DEFAULT 'planned',
            status varchar(16) NOT NULL DEFAULT 'running',
            idempotency_key varchar(64) NOT NULL,
            plan_id varchar(32) NOT NULL,
            plan jsonb NOT NULL,
            table_states jsonb NOT NULL DEFAULT '{}'::jsonb,
            recovery jsonb,
            last_error text,
            actor_id uuid,
            lease_expires_at timestamptz,
            created_at timestamptz NOT NULL DEFAULT now(),
            updated_at timestamptz NOT NULL DEFAULT now(),
            finished_at timestamptz,
            lease_token uuid,
            attempts integer NOT NULL DEFAULT 0,
            action varchar(16) NOT NULL DEFAULT 'forward',
            payload_hash varchar(64),
            events jsonb NOT NULL DEFAULT '[]'::jsonb,
            CONSTRAINT uq_cdc_table_ops_idempotency UNIQUE (pipeline_id, idempotency_key)
        );
        CREATE INDEX IF NOT EXISTS idx_cdc_table_ops_pipeline
            ON cdc_table_operations (pipeline_id, created_at);
        CREATE INDEX IF NOT EXISTS idx_cdc_table_ops_running_lease
            ON cdc_table_operations (lease_expires_at) WHERE status = 'running';
        CREATE UNIQUE INDEX IF NOT EXISTS uq_cdc_table_ops_one_active
            ON cdc_table_operations (pipeline_id) WHERE status = 'running';
        """
    )
    _execute_each(_SYNC_VIEW_WITH_CDC)
