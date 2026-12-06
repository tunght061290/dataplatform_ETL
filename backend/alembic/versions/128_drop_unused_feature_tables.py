"""Drop tables and settings left by features this platform does not have.

Governance (glossary/metadata workflows, metadata access requests, ABAC
policies), maker-checker approvals, tag-based masking policies, the AI
feedback store, lake storage snapshots, batch verification results and
Iceberg publish locks left tables that no code reads (2026-12-06):

- tables ai_feedback, approval_gates, approval_requests,
  lake_storage_snapshot, metadata_access_requests,
  metadata_workflow_transitions, metadata_workflows, policy_bindings,
  policy_templates, policies, masking_policies, policy_tag_bindings,
  permissions, batch_verification_result, iceberg_publish_locks
- subscription_matrix rows for events nothing emits (GOVERNANCE_GRANT,
  GOVERNANCE_CHANGE, METADATA_WORKFLOW_STALE, APPROVAL_APPROVED,
  APPROVAL_REJECTED) and for the governance roles
- the governance roles system_owner, business_steward, data_steward and
  data_owner: a user holding one keeps 'viewer' in its place

PII masking in the SQL workspace does not use masking_policies and is
unaffected. The upgrade refuses to run while approvals, metadata workflows,
access requests, ABAC bindings, AI feedback or permission rows exist.
Downgrade recreates the structure (empty); deleted rows and replaced roles
are not restorable.
"""
from __future__ import annotations

from alembic import op

revision = "128_drop_unused_feature_tables"
down_revision = "127_drop_transform_dq_remnants"
branch_labels = None
depends_on = None

_TABLES = (
    "metadata_workflow_transitions",
    "metadata_workflows",
    "metadata_access_requests",
    "policy_bindings",
    "policy_templates",
    "policies",
    "policy_tag_bindings",
    "masking_policies",
    "approval_requests",
    "approval_gates",
    "ai_feedback",
    "lake_storage_snapshot",
    "permissions",
    "batch_verification_result",
    "iceberg_publish_locks",
)
# Tables that could hold something an operator made; refuse instead of losing it.
_GUARDED = (
    "ai_feedback", "approval_requests", "metadata_workflows",
    "metadata_access_requests", "policy_bindings", "permissions",
)
_EVENTS = (
    "GOVERNANCE_GRANT", "GOVERNANCE_CHANGE", "METADATA_WORKFLOW_STALE",
    "APPROVAL_APPROVED", "APPROVAL_REJECTED",
)
_ROLES = ("system_owner", "business_steward", "data_steward", "data_owner")

# pg_dump --schema-only of the dropped tables, taken from a live metadata
# database at revision 127.
_SCHEMA_BEFORE = r"""
CREATE TABLE ai_feedback (
    id uuid DEFAULT uuid_generate_v4() NOT NULL,
    user_id uuid NOT NULL,
    rating character varying(8) NOT NULL,
    request_text text NOT NULL,
    response_text text NOT NULL,
    provider character varying(32),
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_ai_feedback_rating CHECK (((rating)::text = ANY ((ARRAY['up'::character varying, 'down'::character varying])::text[])))
);
CREATE TABLE approval_gates (
    gate_key character varying(64) NOT NULL,
    enabled boolean NOT NULL,
    checker_roles character varying(50)[] DEFAULT '{admin}'::character varying[] NOT NULL,
    updated_by uuid,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    decision_mode character varying(16) DEFAULT 'approval'::character varying NOT NULL,
    allow_self_override boolean DEFAULT true NOT NULL,
    expires_after_hours integer DEFAULT 168 NOT NULL,
    CONSTRAINT ck_approval_gate_checker_roles_nonempty CHECK ((cardinality(checker_roles) > 0)),
    CONSTRAINT ck_approval_gate_decision_mode CHECK (((decision_mode)::text = ANY ((ARRAY['direct'::character varying, 'notify'::character varying, 'approval'::character varying])::text[]))),
    CONSTRAINT ck_approval_gate_enabled_mode_sync CHECK ((enabled = ((decision_mode)::text = 'approval'::text))),
    CONSTRAINT ck_approval_gate_expiry_hours CHECK (((expires_after_hours >= 1) AND (expires_after_hours <= 720)))
);
CREATE TABLE approval_requests (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    entity_type character varying(64) NOT NULL,
    entity_id character varying(512) NOT NULL,
    entity_label character varying(512),
    change_type character varying(64) NOT NULL,
    payload jsonb DEFAULT '{}'::jsonb NOT NULL,
    proposer_id uuid NOT NULL,
    proposer_email character varying(255) NOT NULL,
    status character varying(16) DEFAULT 'pending'::character varying NOT NULL,
    reviewer_id uuid,
    reviewer_email character varying(255),
    comment text,
    self_approved boolean DEFAULT false NOT NULL,
    override_reason text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    resolved_at timestamp with time zone,
    expires_at timestamp with time zone,
    applied boolean,
    applied_error text,
    gate_key character varying(64),
    decision_mode_snapshot character varying(16),
    checker_roles_snapshot character varying(50)[],
    allow_self_override_snapshot boolean,
    CONSTRAINT ck_approval_request_mode_snapshot CHECK (((decision_mode_snapshot IS NULL) OR ((decision_mode_snapshot)::text = ANY ((ARRAY['direct'::character varying, 'notify'::character varying, 'approval'::character varying])::text[])))),
    CONSTRAINT ck_approval_resolve_consistency CHECK (((((status)::text = 'pending'::text) AND (reviewer_id IS NULL) AND (resolved_at IS NULL)) OR (((status)::text = ANY ((ARRAY['approved'::character varying, 'rejected'::character varying, 'expired'::character varying, 'cancelled'::character varying])::text[])) AND (resolved_at IS NOT NULL)))),
    CONSTRAINT ck_approval_self_override_reason CHECK (((self_approved = false) OR ((self_approved = true) AND (override_reason IS NOT NULL) AND (char_length(override_reason) >= 10)))),
    CONSTRAINT ck_approval_status CHECK (((status)::text = ANY ((ARRAY['pending'::character varying, 'approved'::character varying, 'rejected'::character varying, 'expired'::character varying, 'cancelled'::character varying])::text[])))
);
CREATE TABLE batch_verification_result (
    verification_id uuid NOT NULL,
    job_id uuid NOT NULL,
    attempt integer NOT NULL,
    check_name character varying(128) NOT NULL,
    check_version character varying(32) NOT NULL,
    domain_key character varying(256) DEFAULT ''::character varying NOT NULL,
    source_value jsonb,
    target_value jsonb,
    status character varying(16) NOT NULL,
    started_at timestamp with time zone DEFAULT now() NOT NULL,
    finished_at timestamp with time zone,
    error_message text
);
CREATE TABLE iceberg_publish_locks (
    logical_table character varying(512) NOT NULL,
    lock_owner uuid,
    fencing_token bigint DEFAULT 0 NOT NULL,
    base_main_snapshot_id bigint,
    lease_expires_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);
CREATE TABLE lake_storage_snapshot (
    snapshot_date date NOT NULL,
    catalog character varying(64) NOT NULL,
    bytes_total bigint DEFAULT '0'::bigint NOT NULL,
    table_count integer DEFAULT 0 NOT NULL,
    captured_at timestamp with time zone DEFAULT now() NOT NULL
);
CREATE TABLE masking_policies (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    name character varying(255) NOT NULL,
    description text,
    preset character varying(50) DEFAULT 'full'::character varying NOT NULL,
    custom_expression text,
    bypass_roles character varying(50)[] DEFAULT '{admin,de}'::character varying[] NOT NULL,
    created_by uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    preset_params jsonb
);
CREATE TABLE metadata_access_requests (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    workflow_id uuid NOT NULL,
    asset_fqn character varying(512) NOT NULL,
    requester_id uuid NOT NULL,
    requester_email character varying(255) NOT NULL,
    persona_code character varying(64) NOT NULL,
    purpose text NOT NULL,
    status character varying(16) DEFAULT 'pending'::character varying NOT NULL,
    decided_by uuid,
    decided_at timestamp with time zone,
    decision_note text,
    valid_until timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_mar_status CHECK (((status)::text = ANY ((ARRAY['pending'::character varying, 'approved'::character varying, 'rejected'::character varying, 'revoked'::character varying])::text[])))
);
CREATE TABLE metadata_workflow_transitions (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    workflow_id uuid NOT NULL,
    action character varying(48) NOT NULL,
    from_state character varying(32) NOT NULL,
    to_state character varying(32) NOT NULL,
    actor_id uuid,
    actor_email character varying(255),
    actor_role character varying(48),
    note text,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);
CREATE TABLE metadata_workflows (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    asset_fqn character varying(512) NOT NULL,
    asset_label character varying(512),
    layer character varying(32),
    source_connection_id uuid,
    state character varying(32) DEFAULT 'onboarding'::character varying NOT NULL,
    system_owner_id uuid,
    business_steward_id uuid,
    data_steward_id uuid,
    data_owner_id uuid,
    data_centralized_at timestamp with time zone,
    tech_dict_state character varying(16) DEFAULT 'pending'::character varying NOT NULL,
    tech_dict_confirmed_by uuid,
    tech_dict_confirmed_at timestamp with time zone,
    biz_glossary_state character varying(16) DEFAULT 'pending'::character varying NOT NULL,
    biz_glossary_confirmed_by uuid,
    biz_glossary_confirmed_at timestamp with time zone,
    taxonomy_confirmed_by uuid,
    taxonomy_confirmed_at timestamp with time zone,
    dq_passed boolean DEFAULT false NOT NULL,
    lineage_verified boolean DEFAULT false NOT NULL,
    published_by uuid,
    published_at timestamp with time zone,
    deprecated_by uuid,
    deprecated_at timestamp with time zone,
    created_by uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    recert_due boolean DEFAULT false NOT NULL,
    recert_reason text,
    recert_flagged_at timestamp with time zone,
    last_certified_at timestamp with time zone,
    CONSTRAINT ck_mwf_biz_state CHECK (((biz_glossary_state)::text = ANY ((ARRAY['pending'::character varying, 'collected'::character varying, 'confirmed'::character varying])::text[]))),
    CONSTRAINT ck_mwf_state CHECK (((state)::text = ANY ((ARRAY['onboarding'::character varying, 'enriching'::character varying, 'taxonomy_review'::character varying, 'published'::character varying, 'deprecated'::character varying])::text[]))),
    CONSTRAINT ck_mwf_tech_state CHECK (((tech_dict_state)::text = ANY ((ARRAY['pending'::character varying, 'drafted'::character varying, 'confirmed'::character varying])::text[])))
);
CREATE TABLE permissions (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    user_id uuid,
    role character varying(64),
    resource_type character varying(32) NOT NULL,
    resource_pattern character varying(512) NOT NULL,
    actions character varying[] DEFAULT '{}'::character varying[] NOT NULL,
    row_filter text,
    column_masks jsonb,
    description text,
    enabled boolean DEFAULT true NOT NULL,
    expires_at timestamp with time zone,
    created_by uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_permissions_resource_type CHECK (((resource_type)::text = ANY ((ARRAY['table'::character varying, 'schema'::character varying, 'catalog'::character varying, 'connection'::character varying, 'pipeline'::character varying, 'transform'::character varying])::text[]))),
    CONSTRAINT ck_permissions_user_xor_role CHECK ((((user_id IS NOT NULL) AND (role IS NULL)) OR ((user_id IS NULL) AND (role IS NOT NULL))))
);
CREATE TABLE policies (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    name character varying(128) NOT NULL,
    description text,
    template_code character varying(64),
    enabled boolean DEFAULT true NOT NULL,
    priority integer DEFAULT 100 NOT NULL,
    effect character varying(8) NOT NULL,
    subject_match jsonb DEFAULT '{}'::jsonb NOT NULL,
    resource_match jsonb DEFAULT '{}'::jsonb NOT NULL,
    actions character varying(32)[] DEFAULT '{}'::character varying[] NOT NULL,
    row_filter_template text,
    column_masks jsonb,
    conditions jsonb,
    valid_from timestamp with time zone,
    valid_to timestamp with time zone,
    created_by uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_policies_effect CHECK (((effect)::text = ANY ((ARRAY['ALLOW'::character varying, 'DENY'::character varying])::text[])))
);
CREATE TABLE policy_bindings (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    policy_id uuid NOT NULL,
    user_id uuid,
    role character varying(64),
    granted_by uuid,
    reason text,
    valid_from timestamp with time zone DEFAULT now() NOT NULL,
    valid_to timestamp with time zone,
    CONSTRAINT ck_pbind_user_xor_role CHECK ((((user_id IS NOT NULL) AND (role IS NULL)) OR ((user_id IS NULL) AND (role IS NOT NULL))))
);
CREATE TABLE policy_tag_bindings (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    policy_id uuid NOT NULL,
    tag_fqn character varying(255) NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);
CREATE TABLE policy_templates (
    code character varying(64) NOT NULL,
    industry character varying(32) NOT NULL,
    name_vi character varying(128) NOT NULL,
    description text,
    bind_roles character varying(64)[] DEFAULT '{}'::character varying[] NOT NULL,
    suggested_clearance integer DEFAULT 1 NOT NULL,
    definition jsonb DEFAULT '{}'::jsonb NOT NULL,
    loaded_at timestamp with time zone DEFAULT now() NOT NULL
);
ALTER TABLE ONLY ai_feedback
    ADD CONSTRAINT ai_feedback_pkey PRIMARY KEY (id);
ALTER TABLE ONLY approval_gates
    ADD CONSTRAINT approval_gates_pkey PRIMARY KEY (gate_key);
ALTER TABLE ONLY approval_requests
    ADD CONSTRAINT approval_requests_pkey PRIMARY KEY (id);
ALTER TABLE ONLY batch_verification_result
    ADD CONSTRAINT batch_verification_result_pkey PRIMARY KEY (verification_id);
ALTER TABLE ONLY iceberg_publish_locks
    ADD CONSTRAINT iceberg_publish_locks_pkey PRIMARY KEY (logical_table);
ALTER TABLE ONLY lake_storage_snapshot
    ADD CONSTRAINT lake_storage_snapshot_pkey PRIMARY KEY (snapshot_date, catalog);
ALTER TABLE ONLY masking_policies
    ADD CONSTRAINT masking_policies_name_key UNIQUE (name);
ALTER TABLE ONLY masking_policies
    ADD CONSTRAINT masking_policies_pkey PRIMARY KEY (id);
ALTER TABLE ONLY metadata_access_requests
    ADD CONSTRAINT metadata_access_requests_pkey PRIMARY KEY (id);
ALTER TABLE ONLY metadata_workflow_transitions
    ADD CONSTRAINT metadata_workflow_transitions_pkey PRIMARY KEY (id);
ALTER TABLE ONLY metadata_workflows
    ADD CONSTRAINT metadata_workflows_pkey PRIMARY KEY (id);
ALTER TABLE ONLY permissions
    ADD CONSTRAINT permissions_pkey PRIMARY KEY (id);
ALTER TABLE ONLY policies
    ADD CONSTRAINT policies_pkey PRIMARY KEY (id);
ALTER TABLE ONLY policy_bindings
    ADD CONSTRAINT policy_bindings_pkey PRIMARY KEY (id);
ALTER TABLE ONLY policy_tag_bindings
    ADD CONSTRAINT policy_tag_bindings_pkey PRIMARY KEY (id);
ALTER TABLE ONLY policy_templates
    ADD CONSTRAINT policy_templates_pkey PRIMARY KEY (code);
ALTER TABLE ONLY batch_verification_result
    ADD CONSTRAINT uq_batch_verification_result_check UNIQUE (job_id, attempt, check_name, check_version, domain_key);
ALTER TABLE ONLY metadata_workflows
    ADD CONSTRAINT uq_mwf_asset_fqn UNIQUE (asset_fqn);
ALTER TABLE ONLY policy_tag_bindings
    ADD CONSTRAINT uq_policy_tag UNIQUE (policy_id, tag_fqn);
CREATE INDEX idx_ai_feedback_user_created ON ai_feedback USING btree (user_id, created_at);
CREATE INDEX idx_policy_tag_lookup ON policy_tag_bindings USING btree (tag_fqn);
CREATE INDEX ix_approval_entity ON approval_requests USING btree (entity_type, entity_id);
CREATE INDEX ix_approval_needs_replay ON approval_requests USING btree (resolved_at) WHERE (((status)::text = 'approved'::text) AND ((applied IS NULL) OR (applied = false)));
CREATE INDEX ix_approval_pending ON approval_requests USING btree (status, created_at) WHERE ((status)::text = 'pending'::text);
CREATE INDEX ix_approval_proposer ON approval_requests USING btree (proposer_id);
CREATE INDEX ix_batch_verification_result_job ON batch_verification_result USING btree (job_id, attempt);
CREATE INDEX ix_mar_requester ON metadata_access_requests USING btree (requester_id);
CREATE INDEX ix_mar_workflow ON metadata_access_requests USING btree (workflow_id, created_at);
CREATE INDEX ix_mwf_recert_due ON metadata_workflows USING btree (recert_due) WHERE (recert_due = true);
CREATE INDEX ix_mwf_state ON metadata_workflows USING btree (state);
CREATE INDEX ix_mwf_trans_workflow ON metadata_workflow_transitions USING btree (workflow_id, created_at);
CREATE INDEX ix_pbind_role ON policy_bindings USING btree (role) WHERE (role IS NOT NULL);
CREATE INDEX ix_pbind_user ON policy_bindings USING btree (user_id) WHERE (user_id IS NOT NULL);
CREATE INDEX ix_permissions_enabled ON permissions USING btree (enabled);
CREATE INDEX ix_permissions_resource ON permissions USING btree (resource_type, resource_pattern);
CREATE INDEX ix_permissions_role ON permissions USING btree (role);
CREATE INDEX ix_permissions_user_id ON permissions USING btree (user_id);
CREATE INDEX ix_policies_enabled_priority ON policies USING btree (enabled, priority);
CREATE INDEX ix_policies_template ON policies USING btree (template_code);
CREATE INDEX ix_policy_templates_industry ON policy_templates USING btree (industry);
CREATE UNIQUE INDEX uq_mar_pending ON metadata_access_requests USING btree (workflow_id, requester_id, persona_code) WHERE ((status)::text = 'pending'::text);
CREATE UNIQUE INDEX ux_approval_pending_entity_change ON approval_requests USING btree (entity_type, entity_id, change_type) WHERE ((status)::text = 'pending'::text);
ALTER TABLE ONLY ai_feedback
    ADD CONSTRAINT ai_feedback_user_id_fkey FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE;
ALTER TABLE ONLY approval_gates
    ADD CONSTRAINT approval_gates_updated_by_fkey FOREIGN KEY (updated_by) REFERENCES users(id) ON DELETE SET NULL;
ALTER TABLE ONLY masking_policies
    ADD CONSTRAINT masking_policies_created_by_fkey FOREIGN KEY (created_by) REFERENCES users(id) ON DELETE SET NULL;
ALTER TABLE ONLY metadata_access_requests
    ADD CONSTRAINT metadata_access_requests_workflow_id_fkey FOREIGN KEY (workflow_id) REFERENCES metadata_workflows(id) ON DELETE CASCADE;
ALTER TABLE ONLY metadata_workflow_transitions
    ADD CONSTRAINT metadata_workflow_transitions_workflow_id_fkey FOREIGN KEY (workflow_id) REFERENCES metadata_workflows(id) ON DELETE CASCADE;
ALTER TABLE ONLY policies
    ADD CONSTRAINT policies_created_by_fkey FOREIGN KEY (created_by) REFERENCES users(id) ON DELETE SET NULL;
ALTER TABLE ONLY policy_bindings
    ADD CONSTRAINT policy_bindings_granted_by_fkey FOREIGN KEY (granted_by) REFERENCES users(id) ON DELETE SET NULL;
ALTER TABLE ONLY policy_bindings
    ADD CONSTRAINT policy_bindings_policy_id_fkey FOREIGN KEY (policy_id) REFERENCES policies(id) ON DELETE CASCADE;
ALTER TABLE ONLY policy_bindings
    ADD CONSTRAINT policy_bindings_user_id_fkey FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE;
ALTER TABLE ONLY policy_tag_bindings
    ADD CONSTRAINT policy_tag_bindings_policy_id_fkey FOREIGN KEY (policy_id) REFERENCES masking_policies(id) ON DELETE CASCADE;
"""


def _execute_each(sql: str) -> None:
    """asyncpg runs one command per call; split a script on statement ends."""
    for statement in sql.split(";\n"):
        if statement.strip():
            op.execute(statement)


def _sql_list(values: tuple[str, ...]) -> str:
    return ", ".join(f"'{v}'" for v in values)


def upgrade() -> None:
    checks = "\n".join(
        f"""
            IF to_regclass('{t}') IS NOT NULL AND EXISTS (SELECT 1 FROM {t}) THEN
                kept := kept || ' {t}';
            END IF;"""
        for t in _GUARDED
    )
    op.execute(
        f"""
        DO $$
        DECLARE
            kept text := '';
        BEGIN{checks}
            IF kept <> '' THEN
                RAISE EXCEPTION
                    'Rows still exist in:%; export or delete them before upgrading '
                    '(these features are no longer part of this platform)', kept;
            END IF;
        END $$;
        """
    )

    roles = _sql_list(_ROLES)
    op.execute(
        f"""
        UPDATE users
        SET roles = (
            SELECT array_agg(DISTINCT CASE WHEN r IN ({roles}) THEN 'viewer' ELSE r END)
            FROM unnest(roles) AS r
        )
        WHERE roles && ARRAY[{roles}]::varchar[]
        """
    )
    op.execute(
        f"DELETE FROM subscription_matrix "
        f"WHERE event_type IN ({_sql_list(_EVENTS)}) OR role_name IN ({roles})"
    )
    # One statement: PostgreSQL orders the drops across the listed tables.
    op.execute(f"DROP TABLE IF EXISTS {', '.join(_TABLES)}")


def downgrade() -> None:
    _execute_each(_SCHEMA_BEFORE)
