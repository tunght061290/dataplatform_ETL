// Query (M4) — types khớp backend schemas (xem app/schemas/query.py).

export interface QueryColumn {
  name: string;
  type: string;
  is_pii: boolean;
}

export interface QueryExecuteRequest {
  sql: string;
  database?: string;
  // "Xem với vai" — admin-only role simulation (Preview tab catalog).
  as_role?: string;
}

export interface QueryExecuteResponse {
  columns: QueryColumn[];
  rows: unknown[][];
  row_count: number;
  duration_ms: number;
  auto_limit_applied: boolean;
  pii_masked: boolean;
  tables_accessed: string[];
  pii_columns_accessed: string[];
  simulated_role?: string | null;
  masking_policies_applied?: string[];
}

export type ExportFormat = 'csv' | 'xlsx' | 'json';

export interface QueryExportRequest {
  sql: string;
  database?: string;
  format: ExportFormat;
}

export interface QueryHistoryItem {
  id: string;
  user_id: string;
  sql_text: string;
  database_name?: string | null;
  status: 'success' | 'failed' | string;
  error_message?: string | null;
  row_count?: number | null;
  duration_ms?: number | null;
  tables_accessed?: string[] | null;
  pii_columns_accessed?: string[] | null;
  created_at: string;
}

export interface QueryHistoryListResponse {
  items: QueryHistoryItem[];
  total: number;
  page: number;
  pages: number;
}

export type SavedQueryVisibility = 'private' | 'shared';

export interface SavedQuery {
  id: string;
  user_id: string;
  name: string;
  description?: string | null;
  sql_text: string;
  folder: string;
  visibility: SavedQueryVisibility | string;
  version: number;
  previous_versions: Array<Record<string, unknown>>;
  created_at: string;
  updated_at: string;
}

export interface SavedQueryCreate {
  name: string;
  description?: string;
  sql_text: string;
  folder?: string;
  visibility?: SavedQueryVisibility;
}

export interface SavedQueryUpdate {
  name?: string;
  description?: string;
  sql_text?: string;
  folder?: string;
  visibility?: SavedQueryVisibility;
}

export interface SavedQueryListResponse {
  items: SavedQuery[];
  total: number;
  page: number;
  pages: number;
}
