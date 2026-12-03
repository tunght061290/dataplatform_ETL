// Match backend app/schemas/pipeline.py (M2 Phase 3.1).
// [M14] CDC pipeline_type fully supported (M1 POC PASSED 2026-05-17).

export const PIPELINE_TYPES = ['batch', 'cdc'] as const;
export type PipelineType = (typeof PIPELINE_TYPES)[number];

export const SYNC_MODES_SUPPORTED = ['full_load', 'incremental'] as const;
export type SyncMode = (typeof SYNC_MODES_SUPPORTED)[number];

export type WatermarkValueKind =
  | 'yyyymmdd'
  | 'yyyymm'
  | 'iso_date'
  | 'iso_datetime'
  | 'integer'
  | 'number'
  | 'date_key'
  | 'unknown';

export const ERROR_HANDLINGS = ['abort_job'] as const;
export type ErrorHandling = (typeof ERROR_HANDLINGS)[number];

export const SCHEDULE_TYPES = ['manual', 'cron', 'event'] as const;
export type ScheduleType = (typeof SCHEDULE_TYPES)[number];

export const PIPELINE_STATUSES = ['draft', 'active', 'inactive'] as const;
export type PipelineStatus = (typeof PIPELINE_STATUSES)[number];

export const RUN_STATUSES = [
  'queued',
  'pending',
  'running',
  'success',
  'failed',
  'canceling',
  'canceled',
  'partial_success',
  // M1a Source Readiness — pipeline blocked waiting for source flag.
  'waiting_source',
] as const;
export type RunStatus = (typeof RUN_STATUSES)[number];

// M1a Source Readiness (mig 057) — declarative SQL gating for batch ingest.
export interface ReadinessCheck {
  id: string;
  pipeline_id: string;
  pipeline_table_id: string | null;
  name: string;
  connection_id: string;
  check_sql: string;
  poll_interval_seconds: number;
  timeout_seconds: number;
  enabled: boolean;
}

export interface ReadinessCheckCreate {
  name: string;
  pipeline_table_id?: string | null;
  connection_id: string;
  check_sql: string;
  poll_interval_seconds?: number;
  timeout_seconds?: number;
  enabled?: boolean;
}

export type ReadinessCheckUpdate = Partial<ReadinessCheckCreate>;

export const TRANSFORM_KINDS = ['NONE', 'CAST', 'HASH', 'UPPER', 'LOWER', 'TRIM', 'CUSTOM'] as const;
export type TransformKind = (typeof TRANSFORM_KINDS)[number];

// [D-033] Lazy source selector — pattern/schema_all expand at trigger từ
// source_table_cache. 'explicit' = enumerate cụ thể qua `tables[]` (legacy).
export const SOURCE_SELECTOR_MODES = ['explicit', 'pattern', 'schema_all'] as const;
export type SourceSelectorMode = (typeof SOURCE_SELECTOR_MODES)[number];

export interface SourceSelector {
  mode: SourceSelectorMode;
  schema_name?: string | null;
  pattern?: string | null;
  exclude?: string[];
}

// [D-038 Phase 3.7b] Wizard v2 mapping config.
// `schema` = automation policy (Step 2). `rules` = table-name transforms (Step 4).
export const MAPPING_RULE_KINDS = [
  'strip_prefix',
  'add_suffix',
  'lowercase',
  'replace_regex',
] as const;
export type MappingRuleKind = (typeof MAPPING_RULE_KINDS)[number];

export type MappingRule =
  | { kind: 'strip_prefix'; value: string }
  | { kind: 'add_suffix'; value: string }
  | { kind: 'lowercase' }
  | { kind: 'replace_regex'; pattern: string; replacement: string };

export type SchemaBreakingChangePolicy = 'pause' | 'version';

export interface SchemaAutomationConfig {
  auto_add_tables: boolean;
  auto_update_schema: boolean;
  on_breaking_change: SchemaBreakingChangePolicy;
}

export interface MappingRulesConfig {
  schema?: SchemaAutomationConfig;
  rules?: MappingRule[];
  sink_schema?: string;
}

export interface SnapshotPipelineConfig {
  kind: 'snapshot_ssh' | 'hrm_snapshot';
  operating_mode: 'direct';
  loader: 'direct_ssh';
  target_database: string;
  raw_database?: string | null;
  raw_table_name_mode?: 'isolated' | 'legacy';
  source_code: string;
  /** Giữ bảng lịch sử `<BẢNG>_HIST`, một lát mỗi kỳ (mặc định bật). */
  keep_history?: boolean;
  /** Schema/owner của bảng trong file metadata: 'public', 'dbo', hoặc tên owner Oracle. */
  source_schema: string;
  /** Loại DB của nguồn — chỉ dùng để sinh câu lệnh lấy metadata cho phía nguồn. */
  source_db_type?: 'postgres' | 'mysql' | 'sqlserver' | 'oracle' | null;
  /** Các giờ trong ngày nguồn giao lô, dạng HHMM. */
  expected_windows: string[];
  /** Gửi kết quả mỗi kỳ vào Telegram vận hành (mặc định bật). */
  notify_telegram?: boolean;
  /** Chạy trễ bao nhiêu phút sau giờ giao lô. */
  schedule_delay_minutes?: number;
  poll_interval_seconds: number;
  stable_seconds: number;
  max_wait_minutes: number;
}

export type SnapshotState =
  | 'discovered'
  | 'waiting_files'
  | 'ready'
  | 'validated'
  | 'legacy_success'
  | 'gold_running'
  | 'gold_success'
  | 'gold_failed'
  | 'validation_failed'
  | 'missing';

export interface SnapshotFileObservation {
  id: string;
  snapshot_id: string;
  source_table: string;
  file_name: string;
  size_bytes: number | null;
  modified_at: string | null;
  row_count: number | null;
  column_count: number | null;
  state:
    | 'observed'
    | 'stable'
    | 'validated'
    | 'loading'
    | 'reconciled'
    | 'load_failed'
    | 'mismatch'
    | 'invalid'
    | 'missing';
  error_message: string | null;
  details: Record<string, unknown>;
  created_at: string;
  updated_at: string;
}

export interface SnapshotObservation {
  id: string;
  pipeline_id: string;
  snapshot_key: string;
  window: '1200' | '2300';
  source_path: string;
  state: SnapshotState;
  manifest_hash: string | null;
  schema_hash: string | null;
  table_count: number | null;
  column_count: number | null;
  source_row_count: number | null;
  target_row_count: number | null;
  diff_count: number | null;
  dq_error_count: number | null;
  observed_at: string;
  ready_at: string | null;
  completed_at: string | null;
  details: Record<string, unknown>;
  files: SnapshotFileObservation[];
  created_at: string;
  updated_at: string;
}

export interface SnapshotListResponse {
  items: SnapshotObservation[];
  total: number;
}

export interface SnapshotSummaryResponse {
  pipeline_id: string;
  operating_mode: 'direct';
  loader: 'direct_ssh';
  target_database: string;
  raw_database?: string | null;
  raw_table_name_mode?: 'isolated' | 'legacy';
  source_code: string;
  total: number;
  by_state: Record<string, number>;
  connection_ready: boolean;
  connection_status: 'untested' | 'success' | 'failed';
  telegram_ready: boolean;
  latest_run: {
    id: string;
    run_number: number;
    status: RunStatus;
    triggered_by: 'manual' | 'schedule' | 'event' | 'auto_retry';
    started_at: string | null;
    finished_at: string | null;
    heartbeat_at: string | null;
    elapsed_seconds: number;
    records_per_second: number;
    rows_read: number;
    rows_written: number;
    rows_errored: number;
    total_tables: number;
    tables_succeeded: number;
    tables_failed: number;
    error_message: string | null;
    details: Record<string, unknown>;
  } | null;
  latest: SnapshotObservation | null;
}

export interface SnapshotRunResponse {
  queued: true;
  job_id: string;
  message: string;
}

export interface PreviewMappingRequest {
  source_tables: string[];
  rules: MappingRule[];
  sink_schema?: string;
}

export interface MappingPreviewRow {
  source: string;
  sink: string;
}

export interface PreviewMappingResponse {
  previews: MappingPreviewRow[];
  sink_schema: string | null;
}

export interface FieldMapping {
  source: string;
  sink: string;
  transform: TransformKind;
  transform_config?: Record<string, unknown> | null;
  // [081 / 2026-06-10] SeaTunnel column type — chỉ dùng cho file/rest_api
  // source (user khai báo schema vì CSV/JSON/Http không có type info).
  col_type?: string | null;
}

// [D-028] Multi-table pipeline — 1 group → N tables.
export interface PipelineTable {
  id: string;
  pipeline_id: string;
  source_schema: string | null;
  source_table: string;
  sink_table: string;
  field_mappings: FieldMapping[];
  where_filter: string | null;
  partition_column: string | null;
  reader_parallelism: number | null;
  partition_splits: number | null;
  partition_lower_bound: string | null;
  partition_upper_bound: string | null;
  partition_values: string | null;
  // NULL = automatic per source type; "off" keeps the existing read (migration 121).
  read_split_mode?: string | null;
  watermark_column: string | null;
  // [2026-06-11] Mốc bắt đầu incremental — lần đầu nạp `wm_col >= initial`.
  watermark_initial?: string | null;
  watermark_value_kind?: WatermarkValueKind | null;
  // [D-056] Per-table sync_mode — default 'full_load' cho row backfilled.
  sync_mode: SyncMode;
  // [D-056 Phase 2] Per-row delete handling — default 'none'.
  delete_handling: DeleteHandling;
  sink_version?: number;
  /** [OpenSpec 011] Several source tables into this target. */
  source_set?: SourceSetConfig | null;
  source_set_state?: SourceSetState | null;
  ordinal: number;
  created_at: string;
}

/** [OpenSpec 011] One target fed by a set of source tables of one shape:
 * `{member}` in the schema or table name, and/or a period token in the table
 * name ({YYYY}, {YYYYMM}, {MMYYYY}, {YYYYMMDD}). */
export interface SourceSetConfig {
  version?: 1;
  kind: 'periodic' | 'snapshot';
  /** One schema, or a pattern with {member} (`shop_{member}`). */
  schema?: string | null;
  /** A fixed list of schemas, each one a member. */
  schemas?: string[];
  table: string;
  db_link?: string | null;
  member_column?: string | null;
  period_column?: string | null;
  period_format?: 'YYYY' | 'YYYYMM' | 'MMYYYY' | 'YYYYMMDD' | null;
  period_offset?: number;
  first_period?: string | null;
  include?: string[];
  exclude?: string[];
  null_columns?: string[];
  readers?: number;
  min_age_minutes?: number;
  /** Automatic runs only inside HH:MM-HH:MM; null = any time. */
  window?: string | null;
  count_check?: boolean | null;
  max_periods_per_run?: number;
  snapshot_every?: 'run' | 'day' | 'month';
}

export interface SourceSetPeriodState {
  status: 'provisional' | 'refreshed' | 'final';
  loads: number;
  last_loaded_on?: string;
  rows: number;
  last_loaded_at: string;
}

export interface SourceSetState {
  periods?: Record<string, SourceSetPeriodState>;
  snapshot?: { last_loaded_on?: string; rows: number; last_loaded_at: string };
  blocked?: { message: string; at: string };
}

export interface SourceSetPreviewMember {
  code: string;
  owner: string;
  table: string;
  created: string | null;
  num_rows: number | null;
  columns: number;
  status: string;
}

export interface SourceSetPreview {
  source: string;
  source_type?: string;
  period: string | null;
  table: string;
  target_exists: boolean;
  members: SourceSetPreviewMember[];
  member_count: number;
  rows_estimate: number;
  include: string[];
  missing: string[];
  new: string[];
  structures: { members: string[]; count: number; columns: number; missing_columns: string[] }[];
  union_columns: number;
  contract: {
    columns?: { name: string; role: string; type: string; in_target: boolean; missing_in: number; checked: boolean }[];
    added?: string[];
    target_only?: string[];
    warnings?: string[];
    must_be_empty?: Record<string, string[]>;
    sample_member?: string;
    sample_sql?: string;
  };
  blocked: string | null;
  dictionary_ms: number;
}


export type BatchSchemaDriftChangeType =
  | 'add_column'
  | 'drop_column'
  | 'type_change'
  | 'nullable_change';

export interface BatchSchemaDriftChange {
  table_id: string;
  source_schema: string | null;
  source_table: string;
  sink_table: string;
  physical_sink_table: string;
  sync_mode: SyncMode;
  change_type: BatchSchemaDriftChangeType;
  column_name: string;
  severity: 'additive' | 'breaking';
  from_type: string | null;
  to_type: string | null;
  message: string;
}

export interface BatchSchemaDriftReview {
  pipeline_id: string;
  has_pending: boolean;
  pipeline_status: PipelineStatus;
  checked_at: string | null;
  fingerprint: string | null;
  changes: BatchSchemaDriftChange[];
  can_accept: boolean;
  blockers: string[];
  versioned_targets: string[];
  requires_rebuild: boolean;
  rebuild_run_id: string | null;
  rebuild_run_status: string | null;
  message: string;
}

// [D-056 Phase 2] Per-row DELETE handling: none | soft | hard. 'hard' chấp
// nhận về API nhưng codegen từ chối — defer Phase 3. FE chỉ expose none/soft.
export type DeleteHandling = 'none' | 'soft' | 'hard';

// Wizard-only payload — chỉ giữ field user nhập, server fill phần còn lại.
export interface PipelineTableInput {
  source_schema?: string | null;
  source_table: string;
  sink_table: string;
  field_mappings?: FieldMapping[];
  where_filter?: string | null;
  /** Optional range split for this table only; null inherits pipeline policy. */
  partition_column?: string | null;
  reader_parallelism?: number | null;
  partition_splits?: number | null;
  partition_lower_bound?: string | null;
  partition_upper_bound?: string | null;
  /**
   * Discrete partition domain: a literal list (`1-67`, `1,2,5`) or a discovery
   * `SELECT`. Each bucket becomes its own reader whose predicate sits inside
   * the source query, so a heavy view can be read in parallel without the
   * range-split wrapper the source cannot push down.
   */
  partition_values?: string | null;
  read_split_mode?: string | null;
  watermark_column?: string | null;
  // [2026-06-11] Mốc bắt đầu incremental — để trống = full lần đầu.
  watermark_initial?: string | null;
  watermark_value_kind?: WatermarkValueKind | null;
  // [D-056] Per-table sync_mode (Smart Auto Incremental). Optional — backend
  // fall back về pipeline.sync_mode khi không truyền.
  sync_mode?: SyncMode | null;
  // [D-056 Phase 2] Optional delete handling — default 'none' ở backend.
  delete_handling?: DeleteHandling | null;
  /** [OpenSpec 011] The set this target is loaded from. */
  source_set?: SourceSetConfig | null;
}

// [D-056 / 2026-05-14] Smart Auto Incremental detect.
export type DetectReason =
  | 'no_columns_in_cache'
  | 'matched_updated_at_timestamp'
  | 'matched_modified_at_timestamp'
  | 'matched_created_at_append_only'
  | 'matched_generic_timestamp_column'
  | 'matched_int_date_pattern'
  | 'matched_monotonic_int_id'
  | 'no_incremental_candidate_full_load';

export interface DetectIncrementalCandidate {
  column: string;
  data_type: string | null;
  reason: DetectReason | '';
  value_kind?: WatermarkValueKind | null;
  eligible_as_watermark?: boolean;
  requires_format_confirmation?: boolean;
  eligibility_hint?: string | null;
  /** 'proven' = type or naming establishes ordering; 'unverified' = comparable
   *  but unproven. Ranks and warns in the picker; never blocks the choice. */
  watermark_confidence?: 'proven' | 'unverified' | null;
  /** Classified from optimizer statistics the crawler cached (Oracle). */
  value_profile?: ProbeWatermarkResult | null;
}

/** What a column's values show — from cached statistics or a source probe. */
export interface ProbeWatermarkResult {
  ok: boolean;
  error: string | null;
  sampled: number;
  distinct: number;
  examples: string[];
  null_in_sample: number | null;
  /** 'day' | 'month' — how much data one period covers. */
  grain: string | null;
  /** yyyymmdd | yyyymm | iso_date | iso_datetime | integer | text. */
  encoding: string | null;
  /** 'period_start' | 'period_end' — which instant inside the period. */
  anchor: string | null;
  /** 'sequence_like' | 'low_cardinality'. */
  monotonic_hint: string | null;
  /** 'stats' = optimizer statistics (no rows read); 'sample' = rows read. */
  source?: 'stats' | 'sample' | null;
  low?: string | null;
  high?: string | null;
  analyzed_at?: string | null;
}

export interface DetectIncrementalSuggestion {
  source_schema: string | null;
  source_table: string;
  suggested_sync_mode: SyncMode;
  suggested_watermark: string | null;
  reason: DetectReason;
  candidates: DetectIncrementalCandidate[];
  // [D-056 Phase 2] BE phát hiện cột soft-delete (deleted_at TIMESTAMP /
  // is_deleted BOOLEAN). FE dùng để enable dropdown "Delete handling".
  delete_signal_column: string | null;
  // [D-056 Phase 2] Cache có PK info không (sau crawl Phase 2). Cache cũ →
  // false → FE hint cho user re-crawl để bật UPSERT mode (defer P3).
  has_primary_key: boolean;
  // [2026-06-11] TOÀN BỘ cột của bảng — dropdown watermark cho phép chọn
  // bất kỳ cột (vd DAY_KEY NUMBER) chứ không chỉ candidates detect được.
  all_columns?: DetectIncrementalCandidate[];
  /** [2026-09-11] Cách đọc song song BE đề xuất cho bảng này, kèm bằng chứng.
   *  Vắng mặt khi bảng chưa crawl — UI hiện "chưa phân tích", không bịa mặc định. */
  read_plan?: ReadPlanSuggestion | null;
}

/** Ba hình thái đọc: 1 luồng, chia dải số học, hoặc fan-out theo miền giá trị. */
export type ReadStrategy = 'single' | 'range' | 'discrete';
export type ReadConfidence = 'certain' | 'estimated' | 'unknown';

export interface ReadPlanSuggestion {
  strategy: ReadStrategy;
  key: string | null;
  readers: number;
  /** Chỉ discrete: 'auto:segments' (đọc phân vùng/phân vùng con thật từ nguồn)
   *  hoặc danh sách giá trị tự nhập. */
  domain: string | null;
  /** 'certain' = nguồn khai báo sẵn hoặc khóa duy nhất → chia đều chắc chắn.
   *  'estimated' = khóa hợp lý nhưng chưa chứng minh được phân bố.
   *  'unknown' = nguồn chưa có thống kê. */
  confidence: ReadConfidence;
  /** Mã lý do ổn định — i18n tra theo mã này, không hiển thị thẳng. */
  reason: string;
  /** Số liệu đứng sau quyết định: num_distinct, row_count, partition_count… */
  evidence: Record<string, unknown>;
}

export interface DetectIncrementalRequest {
  connection_id: string;
  tables: { source_schema?: string | null; source_table: string }[];
}

export interface DetectIncrementalResponse {
  suggestions: DetectIncrementalSuggestion[];
  unknown_tables: string[];
}

export interface ExpandPatternRequest {
  connection_id: string;
  schema_name: string;
  pattern: string;
  exclude?: string[];
}

export interface ExpandedTable {
  schema_name: string;
  table_name: string;
}

export interface ExpandPatternResponse {
  items: ExpandedTable[];
  total: number;
  // [Module4 P1-15 / 2026-05-19] Explicit truncated signal — FE banner gates
  // on this flag thay vì so sánh total > items.length. `cap` để hiển thị copy
  // banner ("hiển thị 500/8000 bảng") không hardcode constant ở FE.
  truncated?: boolean;
  cap?: number;
}

export interface PipelineTableRun {
  id: string;
  run_id: string;
  pipeline_table_id: string | null;
  source_schema: string | null;
  source_table: string;
  sink_table: string;
  ordinal: number;
  status: RunStatus;
  rows_read: number;
  rows_written: number;
  rows_errored: number;
  bytes_read: number | null;
  bytes_written: number | null;
  duration_seconds: number | null;
  started_at: string | null;
  finished_at: string | null;
  error_message: string | null;
  created_at: string;
}

export interface Pipeline {
  id: string;
  name: string;
  description: string | null;

  source_connection_id: string;
  source_schema: string | null;
  // [D-033] Lazy pipelines (pattern/schema_all) có source_table=null.
  source_table: string | null;

  sink_database: string;
  sink_schema: string;
  // [D-033] Lazy: sink_table=null (per-table derived at trigger).
  sink_table: string | null;

  // [M14] "batch" | "cdc" — UI badge + filter trên Pipelines/Runs.
  pipeline_type: PipelineType;

  // [D-033] Lazy selector — always present (backfill {"mode":"explicit"}).
  source_selector: SourceSelector;

  sync_mode: SyncMode;
  watermark_column: string | null;

  field_mappings: FieldMapping[];
  where_filter: string | null;
  batch_size: number;
  partition_column: string | null;
  parallelism: number;
  error_handling: ErrorHandling;

  schedule_type: ScheduleType;
  cron_expression: string | null;
  depends_on_pipeline_id: string | null;

  dbt_model_name: string | null;
  seatunnel_job_config: string | null;
  seatunnel_job_id: string | null;

  status: PipelineStatus;
  version: number;
  created_by: string | null;
  created_at: string;
  updated_at: string;

  // [D-031] Latest run summary — null nếu pipeline chưa có run.
  latest_run_id: string | null;
  latest_run_status: RunStatus | null;
  latest_run_started_at: string | null;

  // [D-028] Multi-table — luôn ít nhất 1 entry (backfill cho legacy single).
  tables: PipelineTable[];

  // [D-038 Phase 3.7b] Wizard v2 mapping config — null cho pipeline v1 cũ.
  mapping_rules: MappingRulesConfig | null;

  snapshot_config: SnapshotPipelineConfig | null;

  // [I2 Reconciliation v1.1 / 2026-05-19] Per-pipeline Camp B verify config.
  // `false` default — pipeline opts in via Đối soát tab. cdc_tolerance only
  // meaningful when pipeline_type='cdc'; UI hides otherwise but BE accepts.
  reconciliation_enabled: boolean;
  count_source_sql: string | null;
  count_condition: string | null;
  reconciliation_cron: string | null;
  cdc_tolerance_seconds: number | null;
}

export interface PipelineListResponse {
  items: Pipeline[];
  total: number;
  page: number;
  pages: number;
}

export interface PipelineCreatePayload {
  name: string;
  description?: string | null;
  source_connection_id: string;
  source_schema?: string | null;
  // [D-028] Single-table: required. Multi-table: bỏ trống, dùng `tables`.
  source_table?: string;
  sink_database?: string;
  sink_schema?: string;
  sink_table?: string;
  sync_mode?: SyncMode;
  watermark_column?: string | null;
  field_mappings?: FieldMapping[];
  where_filter?: string | null;
  batch_size?: number;
  partition_column?: string | null;
  parallelism?: number;
  error_handling?: ErrorHandling;
  schedule_type?: ScheduleType;
  cron_expression?: string | null;
  depends_on_pipeline_id?: string | null;
  // [D-028] Multi-table mode — gửi list các bảng cần sync; backend validate
  // unique sink_table + reject multi-table incremental.
  tables?: PipelineTableInput[];
  // [D-033] Pattern/schema_all mode — bỏ tables[] + source_table; backend
  // expand từ source_table_cache tại trigger time.
  source_selector?: SourceSelector | null;
  // [D-038 Phase 3.7b] Wizard v2 mapping config.
  mapping_rules?: MappingRulesConfig | null;
  snapshot_config?: SnapshotPipelineConfig | null;
}

export type PipelineUpdatePayload = Partial<PipelineCreatePayload> & {
  expected_version?: number;
  status?: PipelineStatus;
  // [I2 Reconciliation v1.1] All NULL-safe on BE; FE sends partial PATCH.
  reconciliation_enabled?: boolean;
  count_source_sql?: string | null;
  count_condition?: string | null;
  reconciliation_cron?: string | null;
  cdc_tolerance_seconds?: number | null;
};

// ─── Runs / Logs (M2-D) ──────────────────────────────────────────────────
export interface PipelineRun {
  id: string;
  pipeline_id: string;
  run_number: number;
  dagster_run_id: string | null;
  status: RunStatus;
  load_success: boolean;
  verified_success: boolean | null;
  // 'auto_retry' — run do sensor tự tạo để nạp lại các bảng lỗi của một run
  // partial_success trước đó (xem batch_partial_success_retry_sensor).
  triggered_by: 'schedule' | 'manual' | 'event' | 'auto_retry';
  triggered_by_user: string | null;
  started_at: string | null;
  // [2026-06-23] Thời điểm SeaTunnel ghi dòng đầu (rows_written>0). FE dùng
  // tính rec/s = rows / (now - data_started_at) thay vì started_at (loại
  // overhead pre-submit). NULL trước khi data flow.
  data_started_at: string | null;
  finished_at: string | null;
  duration_seconds: number | null;
  rows_read: number;
  rows_written: number;
  rows_errored: number;
  bytes_read: number | null;
  bytes_written: number | null;
  // [D-028] null cho legacy run pre-3.5; >0 với multi-table.
  total_tables: number | null;
  tables_succeeded: number | null;
  tables_failed: number | null;
  error_message: string | null;
  // [Proposal 002 / 2026-05-28] Retry lineage. Always present on the wire
  // (BE returns defaults); legacy/non-retry runs are is_retry=false +
  // parent_run_id=null + retry_of_table_ordinals=null.
  parent_run_id: string | null;
  is_retry: boolean;
  retry_of_table_ordinals: number[] | null;
  // Ids of the tables a subset run covers; null for a run over every table
  // (and on an older API). Ordinals go stale as soon as the list is edited.
  table_ids?: string[] | null;
  // [088 / 2026-06-11 liveness] Nhịp tim op ingest (~30s khi op sống).
  // Stuck-banner so heartbeat stale thay vì đoán theo tuổi run — batch dài
  // hợp lệ (2h+) không còn false-positive. null = run cũ pre-088.
  heartbeat_at: string | null;
  run_metadata: Record<string, unknown> | null;
  created_at: string;
}

// [D-028] Sub-runs drill-down — lazy fetch khi user expand row trong RunsTable.
// Bounded payload (max 10 top_failures + dict counts) — KHÔNG bloat ở 100K tables.
export interface PipelineSubRunSummary {
  run_id: string;
  total: number;
  by_status: Partial<Record<RunStatus, number>>;
  top_failures: PipelineTableRun[];
}

export interface PipelineSubRunListResponse {
  items: PipelineTableRun[];
  total: number;
  page: number;
  pages: number;
}

export interface PipelineBackfillTableRequest {
  table_id: string;
  backfill_from: string;
  backfill_to?: string | null;
}

export interface PipelineTriggerTablesRequest {
  table_ids: string[];
  reason?: string | null;
}

// Phase 3.4: GET /pipelines/{id}/source/count (best-effort COUNT(*), timeout 5s).
// [BUG-FIX 2026-05-16] Multi-table: BE trả error='multi_table' + table_count để
// FE ẩn progress bar (tránh sai 1,000,100% — count chỉ là bảng đầu, rows_written
// là tổng N bảng).
export interface PipelineSourceCountResponse {
  count: number | null;
  elapsed_ms: number;
  error: string | null;
  table_count?: number | null;
}

// [D-053 P5 Phase 3.8] Cross-pipeline sink collision pre-flight check.
// FE wizard call trước Deploy để cảnh báo nếu sink_table đã được pipeline khác
// claim trong cùng sink_schema. Banner amber + cho phép force-rename hoặc accept
// overwrite (advanced).
export interface SinkCollisionItem {
  sink_table: string;
  pipeline_id: string;
  pipeline_name: string;
}
export interface SinkCollisionResponse {
  sink_schema: string;
  collisions: SinkCollisionItem[];
}

export interface PipelineRunListResponse {
  items: PipelineRun[];
  total: number;
  page: number;
  pages: number;
}

// ─── Plan A D5: Global firehose (cross-pipeline runs feed) ──────────────
// Cursor pagination — pass `next_cursor` from prev response to get next page.
// `next_cursor=null` means end of feed.
export interface GlobalRunItem extends PipelineRun {
  pipeline_name: string;
  // [M14] Denormalized pipeline_type — RecentRunsPage filter Batch vs CDC.
  pipeline_type: PipelineType;
}

export interface GlobalRunListResponse {
  items: GlobalRunItem[];
  next_cursor: string | null;
  // ISS-30: server-computed counters over the full filtered set (NOT
  // only the paginated slice). Optional so older backends that don't
  // ship the field still parse; FE falls back to reducing over loaded
  // pages in that case. Keys are RunStatus values.
  status_counts?: Partial<Record<RunStatus, number>>;
}

export interface PipelineTriggerResponse {
  run_id: string;
  dagster_run_id: string | null;
  status: RunStatus;
}

export interface PipelineRunLogEntry {
  timestamp: string | null;
  level: string | null;
  message: string | null;
}

export interface PipelineRunLogsResponse {
  run_id: string;
  dagster_run_id: string | null;
  status: RunStatus;
  cursor: string | null;
  events: PipelineRunLogEntry[];
}

// ─── Phase 3.8: Pipeline metrics (4-card overview) ──────────────────────
// Match backend app/schemas/pipeline.py.

export type DurationTrend = 'stable' | 'increasing' | 'decreasing';

export interface MetricsSuccessRate {
  total: number;
  success: number;
  failed: number;
  percent: number; // 0..100
}

export interface MetricsLastSuccess {
  run_id: string;
  at: string;
  duration_seconds: number | null;
  rows: number;
}

export interface MetricsNextRun {
  type: 'manual' | 'scheduled' | 'event';
  schedule_type: string;
  cron: string | null;
  // ISO datetime (tz-aware) of the upcoming fire; null if manual/event or
  // if cron failed to parse server-side.
  next_run_at: string | null;
}

export interface PipelineMetricsResponse {
  window: string;
  success_rate: MetricsSuccessRate;
  last_success: MetricsLastSuccess | null;
  avg_duration_seconds: number;
  duration_trend: DurationTrend;
  next_run: MetricsNextRun;
}

// I3 Reconciliation grid (v1.1) — per-pipeline 30-day log feed.
// MATCH = green / UNMATCH = amber / ERROR = red in the grid renderer.
export type ReconciliationStatus = 'MATCH' | 'UNMATCH' | 'ERROR' | 'OBSERVED';

export interface ReconciliationLogItem {
  id: string;
  log_time: string;
  system_name: string;
  table_name: string;
  // [2026-06-25] Tên bảng đích Iceberg. Hiển thị song song table_name (source).
  sink_table: string | null;
  // Per-table FK (migration 061). Null on legacy rows.
  pipeline_table_id: string | null;
  count_source: number | null;
  count_dest: number | null;
  diff_count: number | null;
  status: ReconciliationStatus;
  error_message: string | null;
  flag_scheduled: boolean;
  flag_backfill: boolean;
  duration_ms: number | null;
  // [2026-06-16] Mode: 'light_offset' = zero-source-touch (sensor 15p mặc định);
  // các giá trị khác = full check (count/checksum/sampled_checksum).
  comparison_mode?: ReconComparisonMode | 'cdc_content_count' | null;
  // Mig 127 — how much of the table the value comparison covered, and the
  // measurement protocol behind the verdict (content reconciliation only).
  sample_percent?: number | string | null;
  evidence?: ReconciliationEvidence | null;
}

export interface ReconciliationEvidence {
  method?: string;
  source_counts?: number[];
  target_counts?: (number | null)[];
  backlog_before?: number | null;
  backlog_after?: number | null;
  coverage_percent?: number | null;
  sample?: {
    checked?: number;
    wrong?: number;
    moving?: number;
    rechecked?: number;
    rows_per_end?: number;
    reason?: string;
  };
  capture?: {
    checked?: boolean;
    caught_up?: boolean | null;
    source_scn?: number;
    capture_scn?: number | null;
    waited_s?: number;
    reason?: string;
  };
}

// Per-table reconciliation rule (migration 061 + 063).
//
// SQL-source axis (`mode`):
// - 'auto'   → service derives SQL from pipeline_tables.sync_mode + watermark.
// - 'custom' → operator provides explicit SQL strings.
//
// Comparison-axis (`comparison_mode`, mig 063):
// - 'count'             → COUNT(*) only (cheapest; default).
// - 'checksum'          → COUNT(*) + md5 row-hash aggregate over chosen cols.
// - 'sampled_checksum'  → same but predicate-sampled at sample_percent.
export type ReconRuleMode = 'auto' | 'custom';
// [2026-06-16] 'light_offset' = Light tier — zero source impact (KC offset +
// Iceberg COUNT only); 'count'/'checksum'/'sampled_checksum' = Full tier.
export type ReconComparisonMode =
  | 'count'
  | 'checksum'
  | 'sampled_checksum'
  | 'light_offset'
  | 'transport_count';

export interface ReconRule {
  id: string;
  pipeline_id: string;
  pipeline_table_id: string;
  // Denormalized from pipeline_tables (BE enrich) so the UI can render the
  // row without a client-side join.
  source_table: string | null;
  sink_table: string | null;
  sync_mode: string | null;
  watermark_column: string | null;
  mode: ReconRuleMode;
  comparison_mode: ReconComparisonMode;
  // Required ONLY when comparison_mode='sampled_checksum'. Numeric string on
  // wire (BE Decimal) — UI parses with Number() for the slider/input bound.
  sample_percent: string | number | null;
  // NULL/empty → BE falls back to all field_mappings columns at execute time.
  checksum_columns: string[] | null;
  count_source_sql: string | null;
  count_condition: string | null;
  tolerance_seconds: number | null;
  enabled: boolean;
  // Auto-mode preview rendered at fetch time. Null when mode='custom'.
  resolved_source_sql: string | null;
  resolved_condition: string | null;
  created_at: string;
  updated_at: string;
}

export interface ReconRuleListResponse {
  items: ReconRule[];
}

export interface ReconRuleCreatePayload {
  pipeline_table_id: string;
  mode: ReconRuleMode;
  comparison_mode?: ReconComparisonMode;
  sample_percent?: string | number | null;
  checksum_columns?: string[] | null;
  count_source_sql?: string | null;
  count_condition?: string | null;
  tolerance_seconds?: number | null;
  enabled?: boolean;
}

export type ReconRuleUpdatePayload = Partial<{
  mode: ReconRuleMode;
  comparison_mode: ReconComparisonMode;
  sample_percent: string | number | null;
  checksum_columns: string[] | null;
  count_source_sql: string | null;
  count_condition: string | null;
  tolerance_seconds: number | null;
  enabled: boolean;
}>;

export interface ReconRuleTestResult {
  rule_id: string;
  ngay: string;
  rendered_source_sql: string;
  rendered_condition: string;
  count_source: number | null;
  count_dest: number | null;
  diff_count: number | null;
  // Mig 063 — only populated for checksum / sampled_checksum modes.
  comparison_mode: ReconComparisonMode;
  sample_percent_used: string | number | null;
  source_checksum: string | null;
  dest_checksum: string | null;
  checksum_match: boolean | null;
  status: ReconciliationStatus;
  error_message: string | null;
  duration_ms: number;
}

export interface ReconciliationLogListResponse {
  days: number;
  items: ReconciliationLogItem[];
}

// Cross-pipeline reconciliation grid (added 2026-05-20). Same row shape as
// per-pipeline grid + pipeline coordinates for inline link. Summary tile
// counts stay invariant when user clicks a status tile (server-side design).
export interface ReconciliationLogGlobalItem extends ReconciliationLogItem {
  pipeline_id: string;
  pipeline_name: string;
  // 2026-05-20: 'batch' | 'cdc' — FE renders a badge inline so user can tell
  // CDC reconciliation rows (T+1 schedule) apart from batch (event-driven).
  pipeline_type: string;
}

export interface ReconciliationSummary {
  total: number;
  match: number;
  unmatch: number;
  error: number;
}

export interface ReconciliationLogGlobalListResponse {
  items: ReconciliationLogGlobalItem[];
  summary: ReconciliationSummary;
  total: number;
  page: number;
  size: number;
}
