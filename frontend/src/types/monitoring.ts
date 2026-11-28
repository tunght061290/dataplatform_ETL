// Types for Sprint E2 Monitoring UI.

export type AlertSeverity = 'info' | 'warning' | 'error' | 'critical';
export type AlertState = 'ok' | 'pending' | 'firing' | 'resolved';
export type ComparisonOp = '>' | '<' | '>=' | '<=' | '==' | '!=';
export type AlertType =
  | 'job_failed'
  | 'job_duration'
  | 'sla_breach'
  | 'row_anomaly'
  | 'no_data'
  | 'system_resource'
  | 'dq_drop'
  | 'custom_promql';
export type NotificationChannel = 'in_app' | 'email' | 'telegram';

export interface AlertRule {
  id: string;
  name: string;
  display_name: string | null;
  description: string | null;
  alert_type: AlertType;
  promql_query: string;
  comparison_op: ComparisonOp;
  threshold: number;
  duration_seconds: number;
  evaluation_interval: number;
  scope: Record<string, unknown>;
  severity: AlertSeverity;
  channels: NotificationChannel[];
  enabled: boolean;
  current_state: AlertState;
  last_evaluated_at: string | null;
  last_triggered_at: string | null;
  pending_since: string | null;
  created_at: string;
  updated_at: string;
}

export interface AlertRuleCreate {
  name: string;
  display_name?: string | null;
  description?: string | null;
  alert_type: AlertType;
  promql_query: string;
  comparison_op: ComparisonOp;
  threshold: number;
  duration_seconds?: number;
  evaluation_interval?: number;
  scope?: Record<string, unknown>;
  severity: AlertSeverity;
  channels: NotificationChannel[];
  enabled?: boolean;
}

export type AlertRuleUpdate = Partial<AlertRuleCreate>;

export interface AlertIncident {
  id: string;
  rule_id: string;
  triggered_at: string;
  resolved_at: string | null;
  trigger_value: number | null;
  trigger_labels: Record<string, string> | null;
  severity_snapshot: AlertSeverity;
  message: string | null;
  notification_sent: boolean;
  notification_channels_dispatched: string[];
  acknowledged_by: string | null;
  acknowledged_at: string | null;
}

export interface MetricPoint {
  timestamp: number; // unix seconds
  value: number;
}

export interface MetricSeries {
  labels: Record<string, string>;
  points: MetricPoint[];
}

export interface PromTarget {
  labels: Record<string, string>;
  scrape_url: string;
  health: 'up' | 'down' | 'unknown';
  last_scrape: string;
  last_error: string;
}

export interface MinioBucket {
  name: string;
  // [2026-06-09 audit] null khi source='list_buckets' (chỉ reachability + tên,
  // KHÔNG scan object — tránh tải MinIO chung). Size chính xác xem Storage Analytics.
  size_bytes: number | null;
  object_count: number | null;
  capped?: boolean;
  // 'prometheus' = scrape `/minio/v2/metrics/bucket` (O(1), size chính xác);
  // 'list_buckets' = chỉ tên bucket + reachability (size null).
  source?: 'prometheus' | 'list_buckets';
}

// [2026-06-10] StarRocks DataCache — cache local (NVMe) dữ liệu lakehouse trên
// node compute. "Backend trên Lake lưu đĩa".
export interface StarRocksDataCache {
  status: string | null;
  disk_used_bytes?: number | null;
  disk_total_bytes?: number | null;
  disk_used_pct?: number | null;
  mem_used_pct?: number | null;
}

export interface StarRocksNode {
  name: string;
  host: string;
  alive: boolean;
  // [2026-06-09] Resource per-node từ SHOW BACKENDS/COMPUTE NODES. disk_used_pct
  // null cho CN (shared-data, không có local storage; dữ liệu lake ở MinIO).
  disk_used_pct?: number | null;
  mem_used_pct?: number | null;
  cpu_used_pct?: number | null;
  running_queries?: number | null;
  tablet_num?: number | null;
  datacache?: StarRocksDataCache | null;
}

export interface StarRocksHealth {
  frontends: StarRocksNode[];
  backends: StarRocksNode[];
  // [2026-06-02] CN nodes (StarRocks 4.0 shared-data) — optional vì cụm
  // shared-nothing không có CN.
  compute_nodes?: StarRocksNode[];
}

export interface OpenMetadataHealth {
  status: 'up' | 'down';
  version: string | null;
}

export interface DagsterDaemon {
  type: string;
  healthy: boolean;
}

export interface DagsterHealth {
  status: 'up' | 'down';
  daemons: DagsterDaemon[];
}

export interface HostHealth {
  memory_total_bytes: number;
  memory_used_bytes: number;
  load_1m: number;
  load_5m: number;
  load_15m: number;
}

// [2026-06-09] CDC data-pipeline health — derived từ cdc_stream_metrics +
// pipelines.cdc_config (đã thu thập sẵn bởi sensor cdc_metrics_poller).
export type CdcPipelineState =
  | 'streaming'
  | 'snapshot'
  | 'stalled'
  | 'failed'
  | 'paused'
  | 'idle'
  // A pipeline whose capture or queue could not be observed is not healthy and
  // not broken — it is unmeasured, and saying so is the point. `degraded` is a
  // sink that still streams behind a failed capture; `stale` is a sample too
  // old to describe the pipeline now.
  | 'unknown'
  | 'degraded'
  | 'stale';

export interface CdcPipelineHealth {
  id: string;
  name: string;
  pipeline_status: string;
  state: CdcPipelineState;
  phase: string;
  via_kafka: boolean;
  events_per_sec: number | null;
  error_count: number;
  last_error: string | null;
  rows_read_total: number | null;
  rows_written_total: number | null;
  retry_count: number;
  stall_count: number;
  observed_at: string | null;
  sample_age_seconds: number | null;
  sample_stale: boolean;
}

export interface CdcHealthSummary {
  unknown: number;
  degraded: number;
  stale: number;
  total: number;
  streaming: number;
  snapshot: number;
  stalled: number;
  failed: number;
  paused: number;
  idle: number;
}

export interface CdcHealth {
  summary: CdcHealthSummary;
  pipelines: CdcPipelineHealth[];
  pending_drifts: number;
}

// Kafka broker liveness (cụm nền tảng .49) — null khi chưa cấu hình.
export interface KafkaHealth {
  status: 'up' | 'down';
  broker_count: number | null;
  bootstrap: string | null;
}

// SeaTunnel Zeta cluster liveness (.96) — null khi chưa cấu hình.
export interface SeaTunnelHealth {
  status: 'up' | 'down';
  running_jobs: number | null;
}

// [2026-06-09] PG chiều sâu — pg_stat_* views.
export interface PgDetail {
  cache_hit_ratio: number | null;
  deadlocks: number;
  rollback_ratio: number | null;
  replication_clients: number;
  locks_waiting: number;
  idle_in_transaction: number;
  longest_active_sec: number;
  /** PostgreSQL `max_connections` (null on collectors older than 2026-11). */
  max_connections?: number | null;
}

// Redis chiều sâu — INFO stats.
export interface RedisDetail {
  hit_rate: number | null;
  evicted_keys: number;
  connected_clients: number;
  ops_per_sec: number;
  mem_fragmentation_ratio: number | null;
  uptime_days: number;
  maxmemory_bytes: number | null;
}

// Iceberg maintenance — last-run mỗi asset (Dagster materialization).
export interface IcebergMaintenanceAsset {
  key: string;
  label: string;
  cadence_hours: number;
  last_run_ts: number | null;
  age_hours: number | null;
  never_run: boolean;
  overdue: boolean;
}

export interface IcebergMaintenance {
  assets: IcebergMaintenanceAsset[];
}

// Multi-host — node_exporter qua Prometheus.
export interface NodeFilesystem {
  mountpoint: string;
  total_bytes: number;
  used_bytes: number;
  free_bytes: number;
  used_pct: number | null;
}

export interface NodeHealth {
  instance: string;
  up: boolean;
  cpu_pct: number | null;
  mem_pct: number | null;
  disk_pct: number | null;
  load1: number | null;
  filesystems?: NodeFilesystem[];
}

export interface NodesHealth {
  nodes: NodeHealth[];
}

// Inventory: mỗi host chạy tool gì + trạng thái.
export type ServiceStatus = 'up' | 'down' | 'unknown';
export interface HostService {
  key: string;
  name: string;
  status: ServiceStatus;
}
export type HostServices = Record<string, HostService[]>;

// MinIO dung lượng per-node/per-drive (capacity planning). null khi MinIO chưa
// phơi metrics cho ta (cần MINIO_PROMETHEUS_AUTH_TYPE=public hoặc bearer token).
export interface MinioCapacityNode {
  server: string;
  drives: number | null;
  total_bytes: number;
  used_bytes: number;
  free_bytes: number;
  used_pct: number | null;
}

export interface MinioCapacityCluster {
  usable_total_bytes?: number;
  usable_free_bytes?: number;
  usable_used_pct?: number | null;
  raw_total_bytes?: number;
  raw_free_bytes?: number;
  raw_used_pct?: number | null;
  drives_online?: number;
  drives_offline?: number;
  nodes_online?: number;
  nodes_offline?: number;
}

export interface MinioCapacity {
  nodes: MinioCapacityNode[];
  cluster: MinioCapacityCluster | null;
}

export interface SystemHealth {
  pg_connections: number | null;
  pg_db_size_bytes: number | null;
  pg_detail: PgDetail | null;
  redis_memory_bytes: number | null;
  redis_detail: RedisDetail | null;
  minio_buckets: MinioBucket[] | null;
  starrocks: StarRocksHealth | null;
  openmetadata: OpenMetadataHealth | null;
  dagster: DagsterHealth | null;
  host: HostHealth | null;
  cdc: CdcHealth | null;
  kafka: KafkaHealth | null;
  seatunnel: SeaTunnelHealth | null;
  iceberg_maintenance: IcebergMaintenance | null;
  nodes: NodesHealth | null;
  minio_capacity: MinioCapacity | null;
  host_services: HostServices | null;
  /** Liveness + cgroup memory of api / worker / dagster_daemon (null when Redis is unreadable). */
  runtime?: RuntimeComponent[] | null;
}

// [2026-06-09] Endpoint /monitoring/system/health bọc metrics trong response
// có metadata snapshot. UI dùng age_seconds + is_stale để hiển thị badge
// "cập nhật Xs trước" + cảnh báo khi snapshot quá cũ.
export interface SystemHealthResponse {
  metrics: SystemHealth;
  collected_at: string | null;
  collection_ms: number | null;
  age_seconds: number | null;
  is_stale: boolean;
  source: 'cron' | 'api_cold_start' | null;
}

export interface OverviewKpis {
  active_pipelines: number | null;
  pipelines_success_24h: number | null;
  pipelines_failed_24h: number | null;
  rows_synced_24h: number | null;
}

// Dashboard home (P0-1/P1-8 — 2026-05-19): calendar-day variant, batch/cdc split.
export interface OverviewToday {
  active_batch: number;
  active_cdc: number;
  pipelines_success_today: number;
  pipelines_failed_today: number;
}

// P1-2 — 2026-05-19: top-N recent runs across all pipelines.
// M2-C2 — 2026-05-20: run_id added to disambiguate React keys
// (two runs in the same second collided when key = pipeline_id-started_at).
export interface DashboardRecentRun {
  run_id: string;
  pipeline_id: string;
  pipeline_name: string;
  status: 'success' | 'failed' | 'running' | 'error' | string;
  // 2026-05-20: nullable — runs failing pre-launch never get started_at set.
  started_at: string | null;
}

// Table-level failures carrying the pipeline they belong to. The dashboard
// could previously only say "3 pipelines failed" — naming the table is what
// makes the row actionable, the same reason Databricks Workflows and Airflow
// surface the failing task inline rather than only the job.
export interface DashboardFailingTable {
  run_id: string;
  pipeline_id: string;
  pipeline_name: string;
  source_schema: string | null;
  source_table: string;
  sink_table: string;
  ordinal: number;
  error_message: string | null;
  rows_written: number | null;
  failed_at: string | null;
}

// Liveness + cgroup memory of the platform's own processes (api / worker /
// dagster_daemon). Each publishes a heartbeat carrying its own container
// limits, so an OOM-killed process is visible instead of silently absent —
// `host_memory` only trips above 95% of the whole host, which a 2 GB
// container being killed never approaches.
export interface RuntimeComponent {
  component: string;
  hostname: string;
  pid: number;
  published_at: string;
  age_seconds: number;
  stale: boolean;
  memory_used_bytes: number | null;
  memory_limit_bytes: number | null;
  memory_ratio: number | null;
  oom_kill_count: number;
  limit_hit_count: number;
}
