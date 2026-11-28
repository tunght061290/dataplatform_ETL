// Match backend app/schemas/connection.py
export const DB_TYPES = [
  'mysql',
  'postgresql',
  'starrocks',
  'singlestore',
  'sqlserver',
  'oracle',
  'mongodb',
  's3',
  'rest_api',
  'file',
  'snapshot_folder',
] as const;
export type DbType = (typeof DB_TYPES)[number];

// starrocks/singlestore dùng MySQL wire protocol — test được qua aiomysql.
// [2026-06-02] oracle: oracledb thin mode.
// [2026-06-10] sqlserver: pymssql.
// Mọi loại có trong BE `_SUPPORTED_TEST` PHẢI có ở đây — nếu không UI hiện
// banner "driver chưa testable" sai.
export const TESTABLE_DB_TYPES: DbType[] = [
  'postgresql', 'mysql', 'starrocks', 'singlestore',
  'oracle', 'sqlserver',
  'snapshot_folder',
];

export const CONN_ROLES = ['source', 'sink'] as const;
export type ConnRole = (typeof CONN_ROLES)[number];

export type TestStatus = 'untested' | 'success' | 'failed';

// D-037: declarative metadata crawl filter (Phase 3.6)
export interface CrawlFilter {
  schema_includes: string[];
  schema_excludes: string[];
  table_includes: string[];
  table_excludes: string[];
  // [SAFETY #5 2026-06-03] Restrict crawl to tables WHERE the login user has
  // an actual SELECT/READ grant (direct, via PUBLIC, or via any granted role).
  // Defaults to true — turn off if grants come via SELECT_CATALOG_ROLE-style
  // wide roles without explicit object grants.
  include_only_granted: boolean;
  // [2026-06-17] Nguồn nặng (≥10k bảng) — bỏ qua schedule 6h, chỉ crawl ở
  // nightly 20:00 + manual có consent. Auto-set sau crawl đầu, admin có thể
  // override qua PUT /crawl-filter.
  auto_crawl_disabled?: boolean;
  // [2026-07-30] Push metadata sang OpenMetadata mỗi lần crawl thành công →
  // bảng nguồn xuất hiện trong Catalog. Default false (opt-in per source);
  // cần FEATURE_SOURCE_OM_SYNC=true toàn cục.
  sync_to_om?: boolean;
  // [2026-10-13] Oracle: crawl VIEW objects too. Opt-in per connection.
  include_views?: boolean;
}

export const EMPTY_CRAWL_FILTER: CrawlFilter = {
  schema_includes: [],
  schema_excludes: [],
  table_includes: [],
  table_excludes: [],
  include_only_granted: true,
};

// [081 / 2026-06-10] file/local + file/s3 + rest_api types.
// Discriminator = `kind` ở BE; keep loose Record để tránh runtime cast.
export type ConnectionExtra = Record<string, unknown>;

export interface Connection {
  id: string;
  name: string;
  // [C1 2026-05-18] Technical key — immutable once a pipeline depends on
  // this connection (enforced server-side by DB trigger). Used for unique
  // operational identity (connectors/topics), not business table naming.
  slug: string;
  // Non-unique business prefix for target table naming. Two physical
  // connections from the same system may intentionally share this value.
  sink_table_prefix: string;
  db_type: DbType;
  // [081 / 2026-06-10] nullable cho file/rest_api.
  host: string | null;
  port: number | null;
  database_name: string;
  username: string | null;
  ssl_enabled: boolean;
  ca_certificate: string | null;
  conn_timeout: number;
  max_pool_size: number;
  roles: ConnRole[];
  description: string | null;
  crawl_filter: CrawlFilter;
  extra: ConnectionExtra;
  secret_configured: boolean;
  last_test_status: TestStatus;
  last_test_at: string | null;
  last_test_message: string | null;
  last_test_latency_ms: number | null;
  pipelines_count: number;
  created_by: string | null;
  created_at: string;
  updated_at: string;
}

export interface ConnectionCreatePayload {
  name: string;
  slug: string;
  sink_table_prefix?: string;
  db_type: DbType;
  // [081 / 2026-06-10] host/port/username/password optional cho file/rest_api.
  host?: string;
  port?: number;
  database_name: string;
  username?: string;
  password?: string;
  ssl_enabled?: boolean;
  ca_certificate?: string | null;
  conn_timeout?: number;
  max_pool_size?: number;
  roles?: ConnRole[];
  description?: string | null;
  crawl_filter?: CrawlFilter;
  extra?: ConnectionExtra;
}

export type ConnectionUpdatePayload = Partial<Omit<ConnectionCreatePayload, 'slug'>>;

export interface ConnectionTestInlinePayload {
  db_type: DbType;
  host?: string;
  port?: number;
  database_name?: string;
  username?: string;
  password?: string;
  ssl_enabled?: boolean;
  ca_certificate?: string | null;
  conn_timeout?: number;
  extra?: ConnectionExtra;
}

export interface ConnectionTestResult {
  success: boolean;
  message: string;
  server_version: string | null;
  latency_ms: number | null;
}
