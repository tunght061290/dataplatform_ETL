/** ES highlight fragments — keys = field names, values = fragments with
 * <mark> wrapping the matched term(s). Optional; falls back to plain text. */
export type HighlightMap = Record<string, string[]>;

export interface AssetHit {
  fqn: string;
  name: string;
  type: string;
  layer: string | null;
  highlight?: HighlightMap | null;
}

export interface PipelineHit {
  id: string;
  name: string;
  sink_table: string | null;
  status: string | null;
  /** Tables the query matched when it matched a table, not the name. */
  matched_tables?: string[];
}

export interface ConnectionHit {
  id: string;
  name: string;
  db_type: string;
}

// T1.9 — Universal Search (2026-05-16) — additional entity types
export interface TransformModelHit {
  id: string;
  name: string;
  sink_namespace: string | null;
  sink_table: string | null;
}

export interface SavedQueryHit {
  id: string;
  name: string;
  description: string | null;
}

// T1.9 (2026-05-17) — columns + users entity types
export interface ColumnHit {
  name: string;
  table_fqn: string;
  data_type: string | null;
  description: string | null;
  highlight?: HighlightMap | null;
}

export interface UserHit {
  id: string;
  username: string;
  email: string;
  full_name: string | null;
  role: string | null;
}

export interface GlobalSearchResponse {
  assets: AssetHit[];
  pipelines: PipelineHit[];
  connections: ConnectionHit[];
  transforms: TransformModelHit[];
  saved_queries: SavedQueryHit[];
  columns: ColumnHit[];
  users: UserHit[];
}
