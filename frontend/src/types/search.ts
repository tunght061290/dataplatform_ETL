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
export interface SavedQueryHit {
  id: string;
  name: string;
  description: string | null;
}

export interface GlobalSearchResponse {
  pipelines: PipelineHit[];
  connections: ConnectionHit[];
  saved_queries: SavedQueryHit[];
}
