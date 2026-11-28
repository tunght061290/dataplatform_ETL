// Shapes of the batch reload API (`/pipelines/{id}/backfills…`, `/operations`).

export interface BackfillPolicy {
  quiet_from: string | null;
  quiet_to: string | null;
  yield_minutes: number;
}

export interface Partition {
  table_id: string;
  source_table: string;
  sink_table: string;
  backfill_from: string;
  backfill_to: string;
}

export interface Campaign {
  id: string;
  name: string;
  status: 'running' | 'paused' | 'completed' | 'canceled';
  total: number;
  completed: number;
  active_run_id: string | null;
  run_ids: string[];
  error: string | null;
  created_at: string;
  current_partition: Partition | null;
  policy: BackfillPolicy;
  wait_reason: string | null;
  waiting_since: string | null;
}

export interface Operations {
  health: {
    state: string;
    total_tables: number;
    verified_tables: number;
    unavailable_tables: number;
    oldest_success_at: string | null;
    age_minutes: number | null;
    freshness_minutes: number | null;
  };
  campaigns: Campaign[];
  backfill_defaults: BackfillPolicy;
}

// One table of a reload request: a range (split some way) or listed slices.
export interface TableRequest {
  table_id: string;
  backfill_from?: string;
  backfill_to?: string;
  partition_by?: 'range' | 'slice' | 'day' | 'month' | 'value';
  values?: string[];
}

export interface Draft {
  name: string;
  tables: TableRequest[];
}

export interface Plan {
  total: number;
  partitions: Partition[];
  message: string;
  policy: BackfillPolicy;
}

export interface GapAttempt {
  run_id: string;
  run_number: number;
  status: string;
  rows_written: number | null;
  at: string;
}

export interface GapTable {
  table_id: string;
  source_table: string;
  sink_table: string;
  watermark_column: string;
  value_kind: string | null;
  grain: 'day' | 'month' | null;
  supported: boolean;
  reason: 'not_incremental' | 'cursor' | 'value_kind' | 'expression' | null;
  error: string | null;
  expected: number;
  present: number;
  missing: {
    value: string;
    fire_at: string;
    last_attempt: GapAttempt | null;
    source_empty: boolean;
  }[];
  pending: { value: string; fire_at: string }[];
  scheduled: { value: string; next_fire_at: string }[];
  /** Fires from before the configuration was recorded: not counted as missing. */
  unknown: { value: string; fire_at: string }[];
  /** Since when the schedule this report judges by is known. */
  history_from: string | null;
}

export interface GapsReport {
  since: string;
  until: string;
  generated_at: string;
  last_scheduled_finish: string | null;
  tables: GapTable[];
}

// A campaign runs its parts one at a time; the API refuses more than this.
export const MAX_PARTS = 200;
