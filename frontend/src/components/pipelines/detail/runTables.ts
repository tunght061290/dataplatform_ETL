import type { PipelineRun, PipelineTable, PipelineTableRun } from '@/types/pipeline';

// A table result belongs to a table, not to a position. `ordinal` is
// reassigned on every save, so replacing or removing a table used to hand its
// ✓ and row count to whichever table took its slot (T0_BSS 15/10: four new
// CSS tables showed the old BAOHONG/THIN counts). Everything here is keyed by
// `pipeline_tables.id`, which a save keeps for an unchanged table; the table
// runs of a removed table have `pipeline_table_id = null` and match nothing.

/** Ids of the tables a subset run covered, as the API derives them (its
 *  config snapshot, or what its request named when it was refused before
 *  one). The run list never carries the snapshot itself. Null for a run over
 *  every table, and on an older API. */
export function runTableIds(run: PipelineRun | undefined): Set<string> | null {
  const ids = (run?.table_ids ?? []).filter(
    (id): id is string => typeof id === 'string' && id.length > 0,
  );
  return ids.length > 0 ? new Set(ids) : null;
}

/** True when the table joined the pipeline after the run was created. */
export function addedAfterRun(
  tableCreatedAt: string | undefined,
  run: PipelineRun | undefined,
): boolean {
  if (!tableCreatedAt || !run?.created_at) return false;
  const added = Date.parse(tableCreatedAt);
  const created = Date.parse(run.created_at);
  return Number.isFinite(added) && Number.isFinite(created) && added > created;
}

/** A run's table results by the table they loaded; removed tables drop out. */
export function subRunsByTableId(
  items: PipelineTableRun[] | undefined,
): Map<string, PipelineTableRun> {
  const out = new Map<string, PipelineTableRun>();
  for (const item of items ?? []) {
    if (item.pipeline_table_id) out.set(item.pipeline_table_id, item);
  }
  return out;
}

/** A pipeline table as the run dialogs and the trigger call need it. */
export interface RunnableTable {
  tableId: string;
  /** `schema.source → sink`, as the list shows it. */
  name: string;
  sourceTable: string;
  sinkTable: string;
  syncMode: string;
}

export function runnableTable(tb: PipelineTable): RunnableTable {
  return {
    tableId: tb.id,
    name: `${tb.source_schema ? `${tb.source_schema}.` : ''}${tb.source_table} → ${tb.sink_table}`,
    sourceTable: tb.source_table,
    sinkTable: tb.sink_table,
    syncMode: tb.sync_mode,
  };
}

/** The tables of a run that was just requested and is not in the run list
 *  yet. `tableIds: null` = every table of the pipeline. */
export interface StartingRun {
  /** Newest run at the time of the request: once the list has a newer one,
   *  that run speaks for itself and this no longer applies. */
  afterRunId: string | null;
  tableIds: ReadonlySet<string> | null;
}

/** The run the page describes, from the list ordered newest first.
 *
 *  Not always the newest: a schedule creates its next run while the previous
 *  one is still loading, and that run waits in the queue. Taking it as the
 *  current run spun every table of the pipeline although only the tables of
 *  the run ahead of it were being read, and pointed Stop at the queued run
 *  (a 25-table pipeline on a 15-minute schedule). */
export function currentRun(runs: PipelineRun[] | undefined): PipelineRun | undefined {
  const newest = runs?.[0];
  if (!runs || !newest || newest.started_at) return newest;
  return (
    runs.find((r) => r.started_at && (r.status === 'running' || r.status === 'canceling')) ??
    newest
  );
}
