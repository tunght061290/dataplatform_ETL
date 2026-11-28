// Match backend app/schemas/catalog.py

export type CrawlRunStatus =
  | 'pending'
  | 'running'
  | 'success'
  | 'failed'
  | 'canceled';

export interface CatalogColumnInfo {
  name: string;
  data_type: string;
  nullable?: boolean;
  is_pii?: boolean;
  // [Module4 P1-10 / 2026-05-19] PK flag from catalog crawler — used by CDC
  // wizard Step 2 to pre-select PK columns from information_schema instead of
  // guessing by name. Optional because legacy cache rows pre catalog_crawler
  // update (2026-05-14) lack the field; consumers must treat missing as false.
  is_primary_key?: boolean;
}

export interface SourceTableCache {
  id: string;
  connection_id: string;
  schema_name: string;
  table_name: string;
  row_count_est: number | null;
  size_bytes_est: number | null;
  columns: CatalogColumnInfo[];
  last_crawled_at: string;
  // [2026-10-13] Oracle views are cached too (crawl_filter.include_views or a
  // lookup by name). Batch reads them; CDC cannot capture a view.
  object_type?: 'TABLE' | 'VIEW';
  source_object_status?: string | null;
}

export interface CatalogLookupResponse {
  item: SourceTableCache;
  // The nightly crawl will neither refresh nor drop this row.
  outside_crawl_scope: boolean;
}

export interface SourceTableCacheListResponse {
  items: SourceTableCache[];
  total: number;
  page: number;
  pages: number;
}

export interface CatalogSchemasResponse {
  connection_id: string;
  schemas: string[];
  cache_total: number;
}

export interface CatalogCrawlRun {
  id: string;
  connection_id: string;
  status: CrawlRunStatus;
  trigger_source: 'manual' | 'schedule' | 'schedule_nightly' | 'auto_lazy' | 'test_success' | 'mirror_ss';
  tables_crawled: number;
  tables_skipped: number;
  started_at: string | null;
  finished_at: string | null;
  error_message: string | null;
  dagster_run_id: string | null;
  created_at: string;
}

export interface CatalogCrawlRunListResponse {
  items: CatalogCrawlRun[];
  total: number;
  page: number;
  pages: number;
}

export interface CatalogRefreshResponse {
  run_id: string;
  // 'pending' khi Dagster đã accept job; 'failed' khi launch lỗi (Dagster
  // down, repo không load được). FE dùng để chọn toast success/error.
  status: 'pending' | 'failed';
  dagster_run_id: string | null;
  error_message?: string | null;
}

export interface PatternPreviewPayload {
  schema_name: string;
  pattern: string;
  exclude?: string[];
}

// [2026-05-28 lazy refresh] Snapshot độ tươi cache cho 1 connection. FE dùng
// để hiện badge "Cập nhật N phút trước" + auto-fire refresh khi mở wizard.
export interface CatalogFreshnessResponse {
  connection_id: string;
  last_crawled_at: string | null;
  age_seconds: number | null;
  is_stale: boolean;
  is_refreshing: boolean;
  total_tables: number;
  refreshing_run_id: string | null;
  ttl_seconds: number;
  auto_refresh_triggered: boolean;
}

export interface CatalogPatternPreview {
  schema_name: string;
  pattern: string;
  exclude: string[];
  matched_count: number;
  matched_samples: string[];
}
