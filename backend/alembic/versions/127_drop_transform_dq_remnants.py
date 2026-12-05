"""Drop the transform, data-quality and named-job remnants.

Transform models, named jobs and data-quality rules were removed from the
product earlier (the platform loads sources into the lake; modelling happens
downstream). Their tables stayed behind, empty, together with a consumer view
that still unioned transform status, audit events, alert routes and the
`dq_drop` alert type that could be saved but never evaluated (2026-12-05):

- tables transform_models, transform_model_versions, transform_model_subjects,
  transform_subjects, transform_runs, transform_tests, transform_variables,
  named_jobs, named_job_models, named_job_runs, dq_rules, dq_rule_assets,
  dq_run_results, and the view v_transform_sync_status
- `v_lake_sync_status` keeps its columns and types and now lists ingested
  lake tables only (it read v_pipeline_sync_status UNION v_transform_sync_status)
- TRANSFORM_FAILED / DQ_FAILED / DQ_OWNER_ALERT rows in subscription_matrix
- alert rules of type `dq_drop` (never evaluated) and the type itself

The upgrade refuses to run while a transform model, named job or DQ rule
still exists, so an install that kept one is told instead of losing it.
Downgrade recreates the structure (empty) and the original views; deleted
rows are not restorable.
"""
from __future__ import annotations

from alembic import op

revision = "127_drop_transform_dq_remnants"
down_revision = "126_drop_cdc_remnants"
branch_labels = None
depends_on = None

_TABLES = (
    "transform_tests",
    "transform_model_versions",
    "transform_model_subjects",
    "transform_runs",
    "named_job_models",
    "named_job_runs",
    "named_jobs",
    "transform_models",
    "transform_subjects",
    "transform_variables",
    "dq_run_results",
    "dq_rule_assets",
    "dq_rules",
)
_EVENTS = ("TRANSFORM_FAILED", "DQ_FAILED", "DQ_OWNER_ALERT")

_ALERT_TYPES = (
    "job_failed", "job_duration", "sla_breach", "row_anomaly", "no_data",
    "system_resource", "custom_promql",
)

# Same columns, names and types as before: CREATE OR REPLACE VIEW requires it.
_LAKE_VIEW_INGEST_ONLY = """
CREATE OR REPLACE VIEW public.v_lake_sync_status AS
SELECT pipeline_id::text AS entity_id,
    pipeline_name::character varying AS entity_name,
    job_kind::character varying AS job_kind,
    sink_database::character varying AS sink_database,
    sink_schema::character varying AS sink_schema,
    sink_table,
    sink_fqn,
    last_status,
    last_event_at,
    last_finished_at,
    last_rows_written,
    last_sync_date_vn,
    is_today_closed
FROM v_pipeline_sync_status;
COMMENT ON VIEW public.v_lake_sync_status IS
'Sync status of every ingested lake table. Query by sink_fqn (e.g. ''raw.raw.SALES_ORDERS'') or sink_table to ask: "is this lake table synced today?". is_today_closed=1 means yes (VN business day).';
"""

# As PostgreSQL printed both views before this revision.
_LAKE_VIEW_WITH_TRANSFORM = """
CREATE OR REPLACE VIEW public.v_lake_sync_status AS
SELECT v_pipeline_sync_status.pipeline_id::text AS entity_id,
    v_pipeline_sync_status.pipeline_name AS entity_name,
    v_pipeline_sync_status.job_kind,
    v_pipeline_sync_status.sink_database,
    v_pipeline_sync_status.sink_schema,
    v_pipeline_sync_status.sink_table,
    v_pipeline_sync_status.sink_fqn,
    v_pipeline_sync_status.last_status,
    v_pipeline_sync_status.last_event_at,
    v_pipeline_sync_status.last_finished_at,
    v_pipeline_sync_status.last_rows_written,
    v_pipeline_sync_status.last_sync_date_vn,
    v_pipeline_sync_status.is_today_closed
   FROM v_pipeline_sync_status
UNION ALL
 SELECT v_transform_sync_status.model_id::text AS entity_id,
    v_transform_sync_status.model_name AS entity_name,
    v_transform_sync_status.job_kind,
    v_transform_sync_status.target_database AS sink_database,
    v_transform_sync_status.target_schema AS sink_schema,
    v_transform_sync_status.sink_table,
    v_transform_sync_status.sink_fqn,
    v_transform_sync_status.last_status,
    v_transform_sync_status.last_event_at,
    v_transform_sync_status.last_finished_at,
    v_transform_sync_status.last_rows_written,
    v_transform_sync_status.last_sync_date_vn,
    v_transform_sync_status.is_today_closed
   FROM v_transform_sync_status;
COMMENT ON VIEW public.v_lake_sync_status IS
'Unified sync status across ingest + transform. Query by sink_fqn (e.g. ''bronze.raw.transactions'') or sink_table to ask: "is this lake table synced today?". is_today_closed=1 means yes (VN business day).';
"""

# pg_dump --schema-only of the dropped tables and v_transform_sync_status,
# taken from a live metadata database at revision 126.
_SCHEMA_BEFORE = r"""
CREATE TABLE dq_rule_assets (
    rule_id uuid NOT NULL,
    asset_fqn character varying(500) NOT NULL,
    role character varying(20) DEFAULT 'reference'::character varying NOT NULL,
    column_name character varying(255),
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_dq_rule_assets_role CHECK (((role)::text = ANY ((ARRAY['primary'::character varying, 'reference'::character varying])::text[])))
);
COMMENT ON COLUMN dq_rule_assets.column_name IS 'Optional: which column on the additional asset the rule touches.';
CREATE TABLE dq_rules (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    name character varying(255) NOT NULL,
    display_name character varying(500),
    description text,
    template_name character varying(100) NOT NULL,
    asset_fqn character varying(500) NOT NULL,
    column_name character varying(255),
    params jsonb DEFAULT '{}'::jsonb,
    compiled_sql text NOT NULL,
    severity character varying(20) DEFAULT 'error'::character varying,
    schedule_cron character varying(50),
    enabled boolean DEFAULT true NOT NULL,
    om_test_case_id character varying(100),
    om_test_case_fqn character varying(500),
    tags jsonb DEFAULT '[]'::jsonb,
    related_glossary character varying(100)[] DEFAULT '{}'::character varying[],
    created_by uuid NOT NULL,
    updated_by uuid NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    dimension character varying(20),
    frequency character varying(16) DEFAULT 'daily'::character varying NOT NULL,
    run_after_pipeline boolean DEFAULT false NOT NULL,
    action_on_fail character varying(20) DEFAULT 'warn'::character varying NOT NULL,
    fix_strategy character varying(20),
    fix_default_value text,
    CONSTRAINT ck_dq_rules_action_on_fail CHECK (((action_on_fail)::text = ANY ((ARRAY['warn'::character varying, 'quarantine'::character varying, 'reject'::character varying])::text[]))),
    CONSTRAINT ck_dq_rules_dimension CHECK (((dimension IS NULL) OR ((dimension)::text = ANY ((ARRAY['COMPLETENESS'::character varying, 'ACCURACY'::character varying, 'CONSISTENCY'::character varying, 'TIMELINESS'::character varying, 'UNIQUENESS'::character varying, 'VALIDITY'::character varying])::text[])))),
    CONSTRAINT ck_dq_rules_fix_strategy CHECK (((fix_strategy IS NULL) OR ((fix_strategy)::text = ANY ((ARRAY['drop_row'::character varying, 'null_out'::character varying, 'default_value'::character varying])::text[])))),
    CONSTRAINT ck_dq_rules_frequency CHECK (((frequency)::text = ANY ((ARRAY['daily'::character varying, 'weekly'::character varying, 'monthly'::character varying, 'pipeline_only'::character varying])::text[]))),
    CONSTRAINT ck_dq_rules_severity CHECK (((severity)::text = ANY ((ARRAY['error'::character varying, 'warning'::character varying, 'info'::character varying])::text[])))
);
CREATE TABLE dq_run_results (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    rule_id uuid NOT NULL,
    dagster_run_id character varying(100),
    status character varying(20) NOT NULL,
    result_value numeric(20,4),
    expected_value character varying(100),
    expected_op character varying(10),
    rows_failed bigint,
    sample_failed_rows jsonb,
    started_at timestamp with time zone NOT NULL,
    finished_at timestamp with time zone,
    duration_ms integer,
    error_message text,
    CONSTRAINT ck_dq_results_status CHECK (((status)::text = ANY ((ARRAY['success'::character varying, 'failed'::character varying, 'error'::character varying])::text[])))
);
CREATE TABLE named_job_models (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    named_job_id uuid NOT NULL,
    transform_model_id uuid NOT NULL,
    order_hint integer
);
CREATE TABLE named_job_runs (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    named_job_id uuid NOT NULL,
    status character varying(16) DEFAULT 'pending'::character varying NOT NULL,
    started_at timestamp with time zone,
    finished_at timestamp with time zone,
    error_message text,
    triggered_by uuid,
    trigger_source character varying(16) DEFAULT 'manual'::character varying NOT NULL,
    model_run_ids jsonb DEFAULT '[]'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);
CREATE TABLE named_jobs (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    name character varying(128) NOT NULL,
    description text,
    schedule_type character varying(16) DEFAULT 'manual'::character varying NOT NULL,
    cron_expression character varying(64),
    enabled boolean DEFAULT true NOT NULL,
    created_by uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);
CREATE TABLE transform_model_subjects (
    model_id uuid NOT NULL,
    subject_id uuid NOT NULL,
    assigned_at timestamp with time zone DEFAULT now() NOT NULL,
    assigned_by uuid
);
CREATE TABLE transform_model_versions (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    model_id uuid NOT NULL,
    version_no integer NOT NULL,
    sql_content text NOT NULL,
    target_database character varying(64) NOT NULL,
    target_schema character varying(64) NOT NULL,
    created_by uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    deployed_at timestamp with time zone
);
CREATE TABLE transform_models (
    id uuid DEFAULT uuid_generate_v4() NOT NULL,
    model_name character varying(255) NOT NULL,
    layer character varying(20) NOT NULL,
    materialization character varying(20) DEFAULT 'table'::character varying NOT NULL,
    mode character varying(10) DEFAULT 'form'::character varying NOT NULL,
    builder_state jsonb,
    sql_content text NOT NULL,
    target_database character varying(64) NOT NULL,
    target_schema character varying(64) NOT NULL,
    depends_on character varying(255)[] DEFAULT '{}'::character varying[],
    description text,
    source_dialect character varying(20),
    status character varying(20) DEFAULT 'draft'::character varying NOT NULL,
    last_build_status character varying(20) DEFAULT 'pending'::character varying,
    last_build_at timestamp with time zone,
    created_by uuid,
    updated_by uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    schedule_type character varying(20) DEFAULT 'manual'::character varying NOT NULL,
    cron_expression character varying(100),
    next_run_at timestamp with time zone,
    incremental_strategy character varying(20) DEFAULT 'append'::character varying NOT NULL,
    unique_key character varying(255),
    incremental_predicate text,
    auto_trigger_on_upstream boolean DEFAULT false NOT NULL,
    engine character varying(20) DEFAULT 'starrocks'::character varying NOT NULL,
    tier_classification jsonb,
    on_schema_change character varying(32) DEFAULT 'ignore'::character varying NOT NULL,
    default_params jsonb,
    replacement_scope jsonb,
    CONSTRAINT ck_transform_models_incremental_strategy CHECK (((incremental_strategy)::text = ANY ((ARRAY['append'::character varying, 'merge'::character varying, 'delete_insert'::character varying, 'insert_overwrite'::character varying])::text[]))),
    CONSTRAINT ck_transform_models_schedule_type CHECK (((schedule_type)::text = ANY ((ARRAY['manual'::character varying, 'cron'::character varying])::text[]))),
    CONSTRAINT transform_models_layer_check CHECK (((layer)::text = 'mart'::text)),
    CONSTRAINT transform_models_mat_check CHECK (((materialization)::text = ANY ((ARRAY['table'::character varying, 'view'::character varying, 'incremental'::character varying])::text[]))),
    CONSTRAINT transform_models_mode_check CHECK (((mode)::text = ANY ((ARRAY['form'::character varying, 'sql'::character varying])::text[]))),
    CONSTRAINT transform_models_on_schema_change_check CHECK (((on_schema_change)::text = ANY ((ARRAY['ignore'::character varying, 'fail'::character varying, 'append_new_columns'::character varying, 'sync_all_columns'::character varying])::text[]))),
    CONSTRAINT transform_models_status_check CHECK (((status)::text = ANY ((ARRAY['draft'::character varying, 'active'::character varying, 'archived'::character varying])::text[])))
);
CREATE TABLE transform_runs (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    model_id uuid NOT NULL,
    run_number integer NOT NULL,
    dagster_run_id character varying(100),
    status character varying(20) DEFAULT 'pending'::character varying NOT NULL,
    triggered_by character varying(20) DEFAULT 'schedule'::character varying NOT NULL,
    triggered_by_user uuid,
    started_at timestamp with time zone,
    finished_at timestamp with time zone,
    duration_seconds integer,
    rows_written bigint DEFAULT '0'::bigint NOT NULL,
    compiled_sql text,
    error_message text,
    log_content text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    trigger_pipeline_run_id uuid,
    config_snapshot jsonb,
    CONSTRAINT ck_transform_runs_status CHECK (((status)::text = ANY ((ARRAY['pending'::character varying, 'running'::character varying, 'success'::character varying, 'failed'::character varying, 'canceled'::character varying])::text[]))),
    CONSTRAINT ck_transform_runs_triggered_by CHECK (((triggered_by)::text = ANY ((ARRAY['schedule'::character varying, 'manual'::character varying, 'pipeline'::character varying])::text[])))
);
CREATE TABLE transform_subjects (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    code character varying(64) NOT NULL,
    name_vi character varying(128) NOT NULL,
    name_en character varying(128),
    description text,
    color character varying(16) NOT NULL,
    icon character varying(32),
    sort_order integer DEFAULT 0 NOT NULL,
    is_active boolean DEFAULT true NOT NULL,
    is_system boolean DEFAULT false NOT NULL,
    om_domain_fqn character varying(255),
    created_by uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);
CREATE TABLE transform_tests (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    model_id uuid NOT NULL,
    test_type character varying(32) NOT NULL,
    column_name character varying(255),
    params jsonb DEFAULT '{}'::jsonb NOT NULL,
    severity character varying(16) DEFAULT 'error'::character varying NOT NULL,
    enabled boolean DEFAULT true NOT NULL,
    last_run_at timestamp with time zone,
    last_status character varying(16),
    last_rows_failed bigint,
    last_error text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_transform_tests_last_status CHECK (((last_status IS NULL) OR ((last_status)::text = ANY ((ARRAY['pass'::character varying, 'fail'::character varying, 'error'::character varying])::text[])))),
    CONSTRAINT ck_transform_tests_severity CHECK (((severity)::text = ANY ((ARRAY['error'::character varying, 'warning'::character varying])::text[]))),
    CONSTRAINT ck_transform_tests_type CHECK (((test_type)::text = ANY ((ARRAY['not_null'::character varying, 'unique'::character varying, 'accepted_values'::character varying, 'freshness'::character varying, 'custom_sql'::character varying])::text[])))
);
CREATE TABLE transform_variables (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    name character varying(128) NOT NULL,
    value_type character varying(16) NOT NULL,
    value text NOT NULL,
    description text,
    scope character varying(16) DEFAULT 'global'::character varying NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_by uuid,
    CONSTRAINT ck_transform_variables_name_fmt CHECK (((name)::text ~ '^[A-Z][A-Z0-9_]*$'::text)),
    CONSTRAINT ck_transform_variables_scope CHECK (((scope)::text = ANY ((ARRAY['global'::character varying, 'team'::character varying])::text[]))),
    CONSTRAINT ck_transform_variables_value_type CHECK (((value_type)::text = ANY ((ARRAY['string'::character varying, 'number'::character varying, 'date'::character varying, 'expression'::character varying])::text[])))
);
CREATE VIEW v_transform_sync_status AS
 SELECT m.id AS model_id,
    m.model_name,
    (((((m.target_database)::text || '.'::text) || (m.target_schema)::text) || '.'::text) || (m.model_name)::text) AS sink_fqn,
    m.target_database,
    m.target_schema,
    m.model_name AS sink_table,
    m.materialization,
    'transform'::text AS job_kind,
        CASE
            WHEN ((m.materialization)::text = 'view'::text) THEN 'always_fresh'::character varying
            ELSE r.status
        END AS last_status,
    r.started_at AS last_event_at,
    r.finished_at AS last_finished_at,
    r.rows_written AS last_rows_written,
        CASE
            WHEN ((m.materialization)::text = 'view'::text) THEN ((CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Ho_Chi_Minh'::text))::date
            ELSE date((r.finished_at AT TIME ZONE 'Asia/Ho_Chi_Minh'::text))
        END AS last_sync_date_vn,
        CASE
            WHEN ((m.materialization)::text = 'view'::text) THEN 1
            WHEN (((r.status)::text = 'success'::text) AND (date((r.finished_at AT TIME ZONE 'Asia/Ho_Chi_Minh'::text)) = ((CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Ho_Chi_Minh'::text))::date)) THEN 1
            ELSE 0
        END AS is_today_closed
   FROM (transform_models m
     LEFT JOIN LATERAL ( SELECT transform_runs.status,
            transform_runs.started_at,
            transform_runs.finished_at,
            transform_runs.rows_written
           FROM transform_runs
          WHERE ((transform_runs.model_id = m.id) AND ((transform_runs.status)::text = 'success'::text))
          ORDER BY transform_runs.finished_at DESC NULLS LAST
         LIMIT 1) r ON (true))
  WHERE ((m.status)::text = 'active'::text);
COMMENT ON VIEW v_transform_sync_status IS 'Per-model sync status for transform models. materialization=view: always_fresh (stateless SQL view). materialization=table/incremental: last transform_runs.status=success today (VN tz).';
ALTER TABLE ONLY dq_rules
    ADD CONSTRAINT dq_rules_name_key UNIQUE (name);
ALTER TABLE ONLY dq_rules
    ADD CONSTRAINT dq_rules_pkey PRIMARY KEY (id);
ALTER TABLE ONLY dq_run_results
    ADD CONSTRAINT dq_run_results_pkey PRIMARY KEY (id);
ALTER TABLE ONLY named_job_models
    ADD CONSTRAINT named_job_models_pkey PRIMARY KEY (id);
ALTER TABLE ONLY named_job_runs
    ADD CONSTRAINT named_job_runs_pkey PRIMARY KEY (id);
ALTER TABLE ONLY named_jobs
    ADD CONSTRAINT named_jobs_name_key UNIQUE (name);
ALTER TABLE ONLY named_jobs
    ADD CONSTRAINT named_jobs_pkey PRIMARY KEY (id);
ALTER TABLE ONLY dq_rule_assets
    ADD CONSTRAINT pk_dq_rule_assets PRIMARY KEY (rule_id, asset_fqn);
ALTER TABLE ONLY transform_model_subjects
    ADD CONSTRAINT transform_model_subjects_pkey PRIMARY KEY (model_id, subject_id);
ALTER TABLE ONLY transform_model_versions
    ADD CONSTRAINT transform_model_versions_pkey PRIMARY KEY (id);
ALTER TABLE ONLY transform_models
    ADD CONSTRAINT transform_models_model_name_key UNIQUE (model_name);
ALTER TABLE ONLY transform_models
    ADD CONSTRAINT transform_models_pkey PRIMARY KEY (id);
ALTER TABLE ONLY transform_runs
    ADD CONSTRAINT transform_runs_pkey PRIMARY KEY (id);
ALTER TABLE ONLY transform_subjects
    ADD CONSTRAINT transform_subjects_code_key UNIQUE (code);
ALTER TABLE ONLY transform_subjects
    ADD CONSTRAINT transform_subjects_pkey PRIMARY KEY (id);
ALTER TABLE ONLY transform_tests
    ADD CONSTRAINT transform_tests_pkey PRIMARY KEY (id);
ALTER TABLE ONLY transform_variables
    ADD CONSTRAINT transform_variables_name_key UNIQUE (name);
ALTER TABLE ONLY transform_variables
    ADD CONSTRAINT transform_variables_pkey PRIMARY KEY (id);
ALTER TABLE ONLY named_job_models
    ADD CONSTRAINT uq_named_job_models_job_model UNIQUE (named_job_id, transform_model_id);
ALTER TABLE ONLY transform_model_versions
    ADD CONSTRAINT uq_transform_model_versions UNIQUE (model_id, version_no);
CREATE INDEX idx_dq_results_rule ON dq_run_results USING btree (rule_id, started_at);
CREATE INDEX idx_dq_results_status ON dq_run_results USING btree (status);
CREATE INDEX idx_dq_rules_asset ON dq_rules USING btree (asset_fqn);
CREATE INDEX idx_dq_rules_dimension ON dq_rules USING btree (dimension);
CREATE INDEX idx_dq_rules_enabled ON dq_rules USING btree (enabled);
CREATE INDEX idx_dq_rules_template ON dq_rules USING btree (template_name);
CREATE INDEX idx_named_job_models_job_id ON named_job_models USING btree (named_job_id);
CREATE INDEX idx_named_job_models_transform_id ON named_job_models USING btree (transform_model_id);
CREATE INDEX idx_named_job_runs_job_id_started ON named_job_runs USING btree (named_job_id, started_at DESC);
CREATE INDEX idx_named_jobs_enabled_cron ON named_jobs USING btree (enabled, schedule_type) WHERE ((schedule_type)::text = 'cron'::text);
CREATE INDEX idx_subjects_active_sort ON transform_subjects USING btree (is_active, sort_order);
CREATE INDEX idx_tms_subject ON transform_model_subjects USING btree (subject_id, model_id);
CREATE INDEX idx_transform_models_layer ON transform_models USING btree (layer);
CREATE INDEX idx_transform_models_layer_status ON transform_models USING btree (layer, status);
CREATE INDEX idx_transform_models_status ON transform_models USING btree (status);
CREATE INDEX idx_transform_models_updated_at_desc ON transform_models USING btree (updated_at DESC);
CREATE UNIQUE INDEX idx_transform_variables_name ON transform_variables USING btree (name);
CREATE INDEX ix_dq_rule_assets_asset_fqn ON dq_rule_assets USING btree (asset_fqn);
CREATE INDEX ix_dq_rules_frequency_enabled ON dq_rules USING btree (frequency, enabled);
CREATE INDEX ix_dq_rules_run_after_pipeline_asset ON dq_rules USING btree (asset_fqn) WHERE ((run_after_pipeline = true) AND (enabled = true));
CREATE INDEX ix_transform_model_versions_model_version ON transform_model_versions USING btree (model_id, version_no DESC);
CREATE INDEX ix_transform_models_auto_trigger ON transform_models USING btree (auto_trigger_on_upstream) WHERE ((auto_trigger_on_upstream = true) AND ((status)::text = 'active'::text));
CREATE INDEX ix_transform_models_name_trgm ON transform_models USING gin (model_name gin_trgm_ops);
CREATE INDEX ix_transform_models_next_run_at ON transform_models USING btree (next_run_at) WHERE (((schedule_type)::text = 'cron'::text) AND ((status)::text = 'active'::text));
CREATE INDEX ix_transform_runs_active ON transform_runs USING btree (model_id, created_at) WHERE ((status)::text = ANY ((ARRAY['pending'::character varying, 'running'::character varying])::text[]));
CREATE INDEX ix_transform_runs_created_at ON transform_runs USING btree (created_at DESC);
CREATE UNIQUE INDEX ix_transform_runs_dagster_run_id ON transform_runs USING btree (dagster_run_id) WHERE (dagster_run_id IS NOT NULL);
CREATE INDEX ix_transform_runs_model_created ON transform_runs USING btree (model_id, created_at DESC);
CREATE INDEX ix_transform_runs_trigger_pipeline_run_id ON transform_runs USING btree (trigger_pipeline_run_id) WHERE (trigger_pipeline_run_id IS NOT NULL);
CREATE INDEX ix_transform_tests_model_id ON transform_tests USING btree (model_id);
ALTER TABLE ONLY dq_rule_assets
    ADD CONSTRAINT dq_rule_assets_rule_id_fkey FOREIGN KEY (rule_id) REFERENCES dq_rules(id) ON DELETE CASCADE;
ALTER TABLE ONLY dq_rules
    ADD CONSTRAINT dq_rules_created_by_fkey FOREIGN KEY (created_by) REFERENCES users(id);
ALTER TABLE ONLY dq_rules
    ADD CONSTRAINT dq_rules_updated_by_fkey FOREIGN KEY (updated_by) REFERENCES users(id);
ALTER TABLE ONLY dq_run_results
    ADD CONSTRAINT dq_run_results_rule_id_fkey FOREIGN KEY (rule_id) REFERENCES dq_rules(id) ON DELETE CASCADE;
ALTER TABLE ONLY named_job_models
    ADD CONSTRAINT named_job_models_named_job_id_fkey FOREIGN KEY (named_job_id) REFERENCES named_jobs(id) ON DELETE CASCADE;
ALTER TABLE ONLY named_job_models
    ADD CONSTRAINT named_job_models_transform_model_id_fkey FOREIGN KEY (transform_model_id) REFERENCES transform_models(id) ON DELETE CASCADE;
ALTER TABLE ONLY named_job_runs
    ADD CONSTRAINT named_job_runs_named_job_id_fkey FOREIGN KEY (named_job_id) REFERENCES named_jobs(id) ON DELETE CASCADE;
ALTER TABLE ONLY named_job_runs
    ADD CONSTRAINT named_job_runs_triggered_by_fkey FOREIGN KEY (triggered_by) REFERENCES users(id);
ALTER TABLE ONLY named_jobs
    ADD CONSTRAINT named_jobs_created_by_fkey FOREIGN KEY (created_by) REFERENCES users(id);
ALTER TABLE ONLY transform_model_subjects
    ADD CONSTRAINT transform_model_subjects_assigned_by_fkey FOREIGN KEY (assigned_by) REFERENCES users(id);
ALTER TABLE ONLY transform_model_subjects
    ADD CONSTRAINT transform_model_subjects_model_id_fkey FOREIGN KEY (model_id) REFERENCES transform_models(id) ON DELETE CASCADE;
ALTER TABLE ONLY transform_model_subjects
    ADD CONSTRAINT transform_model_subjects_subject_id_fkey FOREIGN KEY (subject_id) REFERENCES transform_subjects(id) ON DELETE RESTRICT;
ALTER TABLE ONLY transform_model_versions
    ADD CONSTRAINT transform_model_versions_created_by_fkey FOREIGN KEY (created_by) REFERENCES users(id);
ALTER TABLE ONLY transform_model_versions
    ADD CONSTRAINT transform_model_versions_model_id_fkey FOREIGN KEY (model_id) REFERENCES transform_models(id) ON DELETE CASCADE;
ALTER TABLE ONLY transform_models
    ADD CONSTRAINT transform_models_created_by_fkey FOREIGN KEY (created_by) REFERENCES users(id);
ALTER TABLE ONLY transform_models
    ADD CONSTRAINT transform_models_updated_by_fkey FOREIGN KEY (updated_by) REFERENCES users(id);
ALTER TABLE ONLY transform_runs
    ADD CONSTRAINT transform_runs_model_id_fkey FOREIGN KEY (model_id) REFERENCES transform_models(id) ON DELETE CASCADE;
ALTER TABLE ONLY transform_runs
    ADD CONSTRAINT transform_runs_trigger_pipeline_run_id_fkey FOREIGN KEY (trigger_pipeline_run_id) REFERENCES pipeline_runs(id) ON DELETE SET NULL;
ALTER TABLE ONLY transform_runs
    ADD CONSTRAINT transform_runs_triggered_by_user_fkey FOREIGN KEY (triggered_by_user) REFERENCES users(id);
ALTER TABLE ONLY transform_subjects
    ADD CONSTRAINT transform_subjects_created_by_fkey FOREIGN KEY (created_by) REFERENCES users(id);
ALTER TABLE ONLY transform_tests
    ADD CONSTRAINT transform_tests_model_id_fkey FOREIGN KEY (model_id) REFERENCES transform_models(id) ON DELETE CASCADE;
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
        DECLARE
            kept text := '';
        BEGIN
            IF to_regclass('transform_models') IS NOT NULL
               AND EXISTS (SELECT 1 FROM transform_models) THEN
                kept := kept || ' transform_models';
            END IF;
            IF to_regclass('named_jobs') IS NOT NULL
               AND EXISTS (SELECT 1 FROM named_jobs) THEN
                kept := kept || ' named_jobs';
            END IF;
            IF to_regclass('dq_rules') IS NOT NULL
               AND EXISTS (SELECT 1 FROM dq_rules) THEN
                kept := kept || ' dq_rules';
            END IF;
            IF kept <> '' THEN
                RAISE EXCEPTION
                    'Rows still exist in:%; export or delete them before upgrading '
                    '(transform, named jobs and data quality are no longer part '
                    'of this platform)', kept;
            END IF;
        END $$;
        """
    )

    # The lake view unioned the transform view; rewrite it before that goes.
    _execute_each(_LAKE_VIEW_INGEST_ONLY)
    op.execute("DROP VIEW IF EXISTS v_transform_sync_status")
    # One statement: PostgreSQL orders the drops across the listed tables.
    op.execute(f"DROP TABLE IF EXISTS {', '.join(_TABLES)}")

    events = ", ".join(f"'{e}'" for e in _EVENTS)
    op.execute(f"DELETE FROM subscription_matrix WHERE event_type IN ({events})")

    op.execute("DELETE FROM alert_rules WHERE alert_type = 'dq_drop'")
    op.execute("ALTER TABLE alert_rules DROP CONSTRAINT IF EXISTS ck_alert_rules_type")
    types = ", ".join(f"'{t}'" for t in _ALERT_TYPES)
    op.execute(
        f"ALTER TABLE alert_rules ADD CONSTRAINT ck_alert_rules_type "
        f"CHECK (alert_type IN ({types}))"
    )


def downgrade() -> None:
    op.execute("ALTER TABLE alert_rules DROP CONSTRAINT IF EXISTS ck_alert_rules_type")
    types = ", ".join(f"'{t}'" for t in (*_ALERT_TYPES[:-1], "dq_drop", "custom_promql"))
    op.execute(
        f"ALTER TABLE alert_rules ADD CONSTRAINT ck_alert_rules_type "
        f"CHECK (alert_type IN ({types}))"
    )
    _execute_each(_SCHEMA_BEFORE)
    _execute_each(_LAKE_VIEW_WITH_TRANSFORM)
