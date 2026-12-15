import {
  keepPreviousData,
  useInfiniteQuery,
  useMutation,
  useQuery,
  useQueryClient,
} from '@tanstack/react-query';
import api from '@/lib/api';
import type {
  BatchSchemaDriftReview,
  DetectIncrementalRequest,
  DetectIncrementalResponse,
  ExpandPatternRequest,
  ExpandPatternResponse,
  GlobalRunListResponse,
  Pipeline,
  PipelineCreatePayload,
  PipelineListResponse,
  PipelineMetricsResponse,
  PipelineRunListResponse,
  PipelineRunLogsResponse,
  PipelineSubRunListResponse,
  PipelineSourceCountResponse,
  PipelineSubRunSummary,
  PipelineTriggerResponse,
  PipelineUpdatePayload,
  PipelineBackfillTableRequest,
  PipelineRun,
  PipelineTriggerTablesRequest,
  ProbeWatermarkResult,
  ReconciliationLogGlobalListResponse,
  ReconciliationLogListResponse,
  RunStatus,
  SinkCollisionResponse,
  SnapshotListResponse,
  SnapshotSummaryResponse,
  SnapshotRunResponse,
} from '@/types/pipeline';
import { isInFlight } from '@/components/pipelines/RunPill';

export interface PipelineFilters {
  page?: number;
  page_size?: number;
  status?: 'draft' | 'active' | 'inactive';
  search?: string;
  // [D-053 2026-05-14] Advanced filters
  sync_mode?: 'full_load' | 'incremental';
  source_connection_id?: string;
  /** Latest run state: in flight, or failed / partly failed. */
  run_state?: 'running' | 'failed';
}

const QK = ['pipelines'] as const;
const RUNS_QK = (id: string) => ['pipelines', id, 'runs'] as const;
const LOGS_QK = (pid: string, rid: string) => ['pipelines', pid, 'runs', rid, 'logs'] as const;

export function usePipelines(
  filters: PipelineFilters = {},
  opts: { refetchIntervalMs?: number; enabled?: boolean } = {},
) {
  return useQuery({
    queryKey: [...QK, filters],
    enabled: opts.enabled ?? true,
    queryFn: async () => {
      const params: Record<string, unknown> = {
        page: filters.page ?? 1,
        page_size: filters.page_size ?? 20,
      };
      if (filters.status) params.status = filters.status;
      if (filters.search) params.search = filters.search;
      if (filters.sync_mode) params.sync_mode = filters.sync_mode;
      if (filters.source_connection_id)
        params.source_connection_id = filters.source_connection_id;
      if (filters.run_state) params.run_state = filters.run_state;
      const { data } = await api.get<PipelineListResponse>('/pipelines', { params });
      return data;
    },
    // [D-031] staleTime giảm xuống 5s để list pick up latest_run_status sớm.
    staleTime: 5_000,
    refetchInterval: opts.refetchIntervalMs ?? false,
  });
}

export function usePipeline(
  id: string | undefined,
  // `staleTime: 0` = always ask the server when this caller starts watching;
  // the edit wizard needs that so it never starts from a copy someone else
  // has since saved over (07/12/2026).
  opts: { refetchIntervalMs?: number; staleTime?: number } = {},
) {
  return useQuery({
    queryKey: [...QK, id],
    enabled: !!id,
    queryFn: async () => {
      const { data } = await api.get<Pipeline>(`/pipelines/${id}`);
      return data;
    },
    staleTime: opts.staleTime ?? 15_000,
    refetchInterval: opts.refetchIntervalMs ?? false,
  });
}

const SCHEMA_DRIFT_QK = (id: string) =>
  ['pipelines', id, 'schema-drift'] as const;

export function useBatchSchemaDrift(id: string | undefined) {
  return useQuery({
    queryKey: id ? SCHEMA_DRIFT_QK(id) : ['pipelines', '_', 'schema-drift'],
    enabled: !!id,
    queryFn: async () => {
      const { data } = await api.get<BatchSchemaDriftReview>(
        `/pipelines/${id}/schema-drift`,
      );
      return data;
    },
    staleTime: 5_000,
    retry: false,
  });
}

export function useRecheckBatchSchemaDrift() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: async ({ id }: { id: string }) => {
      const { data } = await api.post<BatchSchemaDriftReview>(
        `/pipelines/${id}/schema-drift/recheck`,
      );
      return data;
    },
    onSuccess: (data, vars) => {
      qc.setQueryData(SCHEMA_DRIFT_QK(vars.id), data);
      qc.invalidateQueries({ queryKey: [...QK, vars.id] });
      qc.invalidateQueries({ queryKey: QK });
    },
  });
}

export function useAcceptBatchSchemaDrift() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: async ({ id, fingerprint }: { id: string; fingerprint: string }) => {
      const { data } = await api.post<BatchSchemaDriftReview>(
        `/pipelines/${id}/schema-drift/accept`,
        { fingerprint },
      );
      return data;
    },
    onSuccess: (data, vars) => {
      qc.setQueryData(SCHEMA_DRIFT_QK(vars.id), data);
      qc.invalidateQueries({ queryKey: [...QK, vars.id] });
      qc.invalidateQueries({ queryKey: QK });
      if (data.rebuild_run_id) {
        qc.invalidateQueries({ queryKey: RUNS_QK(vars.id) });
      }
    },
  });
}

export function useSnapshotObservations(
  pipelineId: string | undefined,
  enabled = true,
  page: { limit: number; offset: number } = { limit: 10, offset: 0 },
) {
  return useQuery({
    queryKey: [...QK, pipelineId, 'snapshots', page.limit, page.offset],
    enabled: !!pipelineId && enabled,
    queryFn: async () => {
      const { data } = await api.get<SnapshotListResponse>(
        `/pipelines/${pipelineId}/snapshots`,
        { params: { limit: page.limit, offset: page.offset } },
      );
      return data;
    },
    placeholderData: keepPreviousData,
    staleTime: 5_000,
    refetchInterval: enabled ? 10_000 : false,
  });
}

export function useSnapshotSummary(
  pipelineId: string | undefined,
  enabled = true,
) {
  return useQuery({
    queryKey: [...QK, pipelineId, 'snapshot-summary'],
    enabled: !!pipelineId && enabled,
    queryFn: async () => {
      const { data } = await api.get<SnapshotSummaryResponse>(
        `/pipelines/${pipelineId}/snapshot-summary`,
      );
      return data;
    },
    staleTime: 5_000,
    refetchInterval: enabled ? 10_000 : false,
  });
}

export function useRunSnapshot() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: ({
      pipelineId,
      snapshotKey,
      sourceTables = [],
    }: {
      pipelineId: string;
      snapshotKey?: string;
      sourceTables?: string[];
    }) =>
      api.post<SnapshotRunResponse>(`/pipelines/${pipelineId}/snapshots/run`, {
        snapshot_key: snapshotKey ?? null,
        force: false,
        source_tables: sourceTables,
      }).then((response) => response.data),
    onSuccess: (_data, variables) => {
      qc.invalidateQueries({ queryKey: [...QK, variables.pipelineId, 'snapshots'] });
      qc.invalidateQueries({ queryKey: [...QK, variables.pipelineId, 'snapshot-summary'] });
    },
  });
}

export function useCreatePipeline() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (payload: PipelineCreatePayload) =>
      api.post<Pipeline>('/pipelines', payload).then((r) => r.data),
    // Prime the per-id cache with the freshly-created pipeline so the next
    // open of the detail/edit screen reads server-of-record data without a
    // stale-while-revalidate flash. [Fix bug 2026-05-14] wizard edit reopen
    // was hydrating from stale cache → silent table loss on subsequent save.
    onSuccess: (data) => {
      qc.setQueryData([...QK, data.id], data);
      qc.invalidateQueries({ queryKey: QK });
    },
  });
}

export function useUpdatePipeline() {
  const qc = useQueryClient();
  return useMutation({
    // A save that rebuilds the job still checks index health against the
    // source. Giving up at the default 30s left the save running on with no
    // one waiting for it (02/11/2026: 171 s, pipeline stranded inactive).
    mutationFn: ({ id, payload }: { id: string; payload: PipelineUpdatePayload }) =>
      api
        .put<Pipeline>(`/pipelines/${id}`, payload, { timeout: 180_000 })
        .then((r) => r.data),
    onSuccess: (data, vars) => {
      // Sync per-id cache directly with PUT response (enriched PipelineResponse
      // includes tables[]). Avoids stale `pipeQ.data` when the wizard reopens
      // — see useCreatePipeline for full rationale.
      qc.setQueryData([...QK, vars.id], data);
      qc.invalidateQueries({ queryKey: QK });
    },
  });
}

/**
 * The pipeline's late-load alert threshold, in minutes (null = alert off).
 *
 * Kept on its own endpoint rather than the pipeline payload because that is
 * where it already lives; the wizard reads it when hydrating an edit and
 * writes it back after the pipeline itself has saved.
 *
 * `configured` separates "nobody has answered yet" from "an operator turned
 * the alert off", which read identically as a null threshold. The wizard
 * pre-fills the first from the schedule and leaves the second alone.
 */
export function usePipelineFreshness(pipelineId?: string) {
  return useQuery({
    queryKey: [...QK, pipelineId, 'freshness'],
    enabled: !!pipelineId,
    queryFn: () =>
      api
        .get<{
          health: { freshness_minutes: number | null; freshness_configured?: boolean };
        }>(`/pipelines/${pipelineId}/operations`)
        .then((r) => ({
          minutes: r.data.health.freshness_minutes ?? null,
          configured: r.data.health.freshness_configured ?? false,
        })),
  });
}

export function useSetPipelineFreshness() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: ({ id, minutes }: { id: string; minutes: number | null }) =>
      api
        .put(`/pipelines/${id}/operations/policy`, { freshness_minutes: minutes })
        .then((r) => r.data),
    onSuccess: (_data, vars) => {
      qc.invalidateQueries({ queryKey: [...QK, vars.id, 'freshness'] });
      qc.invalidateQueries({ queryKey: [...QK, vars.id, 'operations'] });
    },
  });
}

export function useDeletePipeline() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (id: string) => api.delete(`/pipelines/${id}`).then((r) => r.data),
    onSuccess: () => qc.invalidateQueries({ queryKey: QK }),
  });
}

export function useTriggerPipeline() {
  const qc = useQueryClient();
  return useMutation({
    // [2026-06-11 backfill] backfillFrom/backfillTo: chạy lại 1 khoảng
    // watermark (vd DAY_KEY 20260610) — BE pre-delete dải đó ở dest rồi
    // ingest lại với WHERE range.
    mutationFn: ({
      id,
      reason,
      backfillFrom,
      backfillTo,
      backfillTables,
    }: {
      id: string;
      reason?: string;
      backfillFrom?: string;
      backfillTo?: string;
      backfillTables?: PipelineBackfillTableRequest[];
    }) =>
      api
        .post<PipelineTriggerResponse>(`/pipelines/${id}/trigger`, {
          reason: reason ?? null,
          backfill_from: backfillFrom ?? null,
          backfill_to: backfillTo ?? null,
          backfill_tables: backfillTables ?? null,
        })
        .then((r) => r.data),
    onSuccess: (_d, vars) => qc.invalidateQueries({ queryKey: RUNS_QK(vars.id) }),
  });
}

export interface RunsFilters {
  status?: RunStatus;
  since?: string;
  until?: string;
  order?: 'asc' | 'desc';
  page?: number;
  page_size?: number;
}

// ─── Plan A D5: Global firehose (cross-pipeline runs feed) ──────────────
// useInfiniteQuery — server controls page via opaque cursor; FE pages with
// `fetchNextPage()`. Status filter is server-side (no more client-side
// fetch-200-then-filter hack on RecentRunsPage).
export interface GlobalRunsFilters {
  page_size?: number;
  statuses?: RunStatus[];
}

const GLOBAL_RUNS_QK = ['pipelines', '_all', 'runs'] as const;

export function useGlobalRuns(
  filters: GlobalRunsFilters = {},
  opts: { refetchIntervalMs?: number } = {},
) {
  const pageSize = filters.page_size ?? 20;
  const statusParam =
    filters.statuses && filters.statuses.length > 0
      ? filters.statuses.join(',')
      : undefined;
  return useInfiniteQuery({
    queryKey: [...GLOBAL_RUNS_QK, { pageSize, statusParam }],
    initialPageParam: undefined as string | undefined,
    queryFn: async ({ pageParam }) => {
      const params: Record<string, unknown> = { limit: pageSize };
      if (pageParam) params.cursor = pageParam;
      if (statusParam) params.status = statusParam;
      const { data } = await api.get<GlobalRunListResponse>('/pipelines/runs', {
        params,
      });
      return data;
    },
    getNextPageParam: (lastPage) => lastPage.next_cursor ?? undefined,
    refetchInterval: opts.refetchIntervalMs ?? false,
    // Auto-refresh re-fetches from page 1 on its own; don't keep growing the
    // accumulated pages forever between refetches.
    refetchOnWindowFocus: false,
  });
}

export function usePipelineRuns(
  id: string | undefined,
  filters: RunsFilters = {},
  opts: { refetchIntervalMs?: number } = {},
) {
  return useQuery({
    queryKey: [...(id ? RUNS_QK(id) : ['pipelines', '_', 'runs']), filters],
    enabled: !!id,
    queryFn: async () => {
      const params: Record<string, unknown> = {
        page: filters.page ?? 1,
        page_size: filters.page_size ?? 20,
        status: filters.status, since: filters.since, until: filters.until, order: filters.order,
      };
      const { data } = await api.get<PipelineRunListResponse>(`/pipelines/${id}/runs`, {
        params,
      });
      return data;
    },
    refetchInterval: opts.refetchIntervalMs ?? false,
  });
}

// Phase 3.4 — Item 7: Stop run.
export function useCancelPipelineRun() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: ({ pipelineId, runId }: { pipelineId: string; runId: string }) =>
      api
        .post<PipelineRun>(`/pipelines/${pipelineId}/runs/${runId}/cancel`)
        .then((r) => r.data),
    onSuccess: (_d, vars) => qc.invalidateQueries({ queryKey: RUNS_QK(vars.pipelineId) }),
  });
}

// [Proposal 002 / 2026-05-28] Retry only failed/skipped tables from a
// previous run. BE returns the NEW PipelineRun row (with is_retry=true +
// parent_run_id set). FE caller usually navigates to the new run page
// on success — that's the dbt/Dagster idiom and the operator can watch
// progress from there.
export function useRetryFailedTables() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: ({ pipelineId, runId }: { pipelineId: string; runId: string }) =>
      api
        .post<PipelineRun>(
          `/pipelines/${pipelineId}/runs/${runId}/retry-failed-tables`,
        )
        .then((r) => r.data),
    onSuccess: (_d, vars) =>
      qc.invalidateQueries({ queryKey: RUNS_QK(vars.pipelineId) }),
  });
}

export function useTriggerPipelineTables() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: ({
      id,
      tableIds,
      reason,
    }: {
      id: string;
      tableIds: string[];
      reason?: string;
    }) =>
      api
        .post<PipelineTriggerResponse>(
          `/pipelines/${id}/trigger-tables`,
          {
            table_ids: tableIds,
            reason: reason ?? null,
          } satisfies PipelineTriggerTablesRequest,
        )
        .then((r) => r.data),
    onSuccess: (_d, vars) => {
      qc.invalidateQueries({ queryKey: RUNS_QK(vars.id) });
      qc.invalidateQueries({ queryKey: [...QK, vars.id] });
    },
  });
}

// Phase 3.4 — Item 5: COUNT(*) source table cho progress bar Full Load.
// staleTime 60s: chỉ cần fetch 1 lần khi user mở detail/khi run mới start.
export function usePipelineSourceCount(id: string | undefined, enabled = true) {
  return useQuery({
    queryKey: ['pipelines', id, 'source-count'],
    enabled: !!id && enabled,
    queryFn: async () => {
      const { data } = await api.get<PipelineSourceCountResponse>(
        `/pipelines/${id}/source/count`,
      );
      return data;
    },
    staleTime: 60_000,
    gcTime: 5 * 60_000,
    retry: false, // backend đã best-effort timeout 5s, không retry phía FE
  });
}

// I3 v1.1 — 30-day reconciliation log feed for the grid on the Reconciliation
// tab. Cached aggressively (staleTime 30s) — sensor writes at most a few
// rows/day, no point hammering the API.
export function usePipelineReconciliationLogs(
  id: string | undefined,
  days = 30,
  enabled = true,
) {
  return useQuery({
    queryKey: ['pipelines', id, 'reconciliation', 'logs', days],
    enabled: !!id && enabled,
    queryFn: async () => {
      const { data } = await api.get<ReconciliationLogListResponse>(
        `/pipelines/${id}/reconciliation/logs`,
        { params: { days } },
      );
      return data;
    },
    staleTime: 30_000,
  });
}

// [2026-06-16] "Chạy đối soát ngay" — POST /pipelines/{id}/reconciliation/run.
// User fix data nguồn rồi muốn verify ngay → manual trigger. Invalidate logs query
// để bảng đối soát ngay sau khi BE trả kết quả.
export function useRunPipelineReconciliation() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: async ({
      id,
      ngay,
    }: {
      id: string;
      ngay?: string;
    }) => {
      const { data } = await api.post<ReconciliationLogListResponse['items']>(
        `/pipelines/${id}/reconciliation/run`,
        undefined,
        // Recon COUNT bảng lớn (Oracle + StarRocks) có thể ~30-60s.
        { params: ngay ? { ngay } : undefined, timeout: 180_000 },
      );
      return data;
    },
    onSuccess: (_d, vars) => {
      qc.invalidateQueries({
        queryKey: ['pipelines', vars.id, 'reconciliation', 'logs'],
      });
      qc.invalidateQueries({ queryKey: ['pipelines', vars.id] });
    },
  });
}

// Cross-pipeline reconciliation grid (Pipelines page → tab Đối soát).
// staleTime kept short (15s) so KPI tiles stay close to live during an
// active recon sensor cycle — the underlying COUNT(*) queries are cheap.
export interface GlobalReconciliationFilters {
  pipeline_id?: string;
  table?: string;
  status?: 'MATCH' | 'UNMATCH' | 'ERROR' | 'OBSERVED';
  // BE filter so Batch vs snapshot views don't post-filter client-side (KPI
  // counters would be wrong otherwise).
  pipeline_type?: 'batch' | 'snapshot';
  days?: number;
  page?: number;
  size?: number;
}

export function useGlobalReconciliationLogs(
  filters: GlobalReconciliationFilters = {},
  opts: { refetchIntervalMs?: number } = {},
) {
  const {
    pipeline_id,
    table,
    status,
    pipeline_type,
    days = 30,
    page = 1,
    size = 50,
  } = filters;
  return useQuery({
    queryKey: [
      'reconciliation',
      'logs',
      { pipeline_id, table, status, pipeline_type, days, page, size },
    ],
    queryFn: async () => {
      const { data } = await api.get<ReconciliationLogGlobalListResponse>(
        '/reconciliation/logs',
        {
          params: { pipeline_id, table, status, pipeline_type, days, page, size },
        },
      );
      return data;
    },
    staleTime: 15_000,
    refetchInterval: opts.refetchIntervalMs ?? false,
  });
}

// [D-028] Sub-runs summary — lazy fetch khi user expand row trong RunsTable.
// `enabled` chỉ true sau khi user click chevron expand. Tránh fetch ngầm 20
// runs × summary mỗi auto-refetch.
export function useRunSubRunsSummary(
  pipelineId: string | undefined,
  runId: string | undefined,
  enabled: boolean,
) {
  return useQuery({
    queryKey: ['pipelines', pipelineId, 'runs', runId, 'sub-runs', 'summary'],
    enabled: !!pipelineId && !!runId && enabled,
    queryFn: async () => {
      const { data } = await api.get<PipelineSubRunSummary>(
        `/pipelines/${pipelineId}/runs/${runId}/sub-runs/summary`,
      );
      return data;
    },
    staleTime: 5_000,
  });
}

export function useRunSubRuns(
  pipelineId: string | undefined,
  runId: string | undefined,
  filters: { page?: number; page_size?: number } = {},
  opts: { enabled?: boolean; refetchIntervalMs?: number } = {},
) {
  return useQuery({
    queryKey: [
      'pipelines',
      pipelineId,
      'runs',
      runId,
      'sub-runs',
      filters,
    ],
    enabled: !!pipelineId && !!runId && (opts.enabled ?? true),
    queryFn: async () => {
      const { data } = await api.get<PipelineSubRunListResponse>(
        `/pipelines/${pipelineId}/runs/${runId}/sub-runs`,
        {
          params: {
            page: filters.page ?? 1,
            page_size: filters.page_size ?? 500,
          },
        },
      );
      return data;
    },
    staleTime: 1_000,
    refetchInterval: opts.refetchIntervalMs ?? false,
  });
}

// [2026-06-23] Per-ordinal "trạng thái terminal gần nhất" cho TablesSyncList:
// giữ row-count + status cũ cho các bảng KHÔNG nằm trong run hiện tại (vd
// user re-run 1 bảng, 3 bảng còn lại phải hiển thị ✓ + số dòng từ run thành
// công gần nhất chứ KHÔNG về 'pending'). Endpoint nhẹ: 1 query DISTINCT ON.
export type BatchTableRefreshState =
  | 'ready'
  | 'maintenance'
  | 'loading'
  | 'verifying'
  | 'failed'
  // A `_vN` candidate is being built / failed; the serving table is intact.
  | 'refreshing'
  | 'refresh_failed';

export interface PipelineTableLastStatus {
  /** Key rows by this — `ordinal` is reassigned on every save. Absent from an
   *  older API during a rolling deploy. */
  pipeline_table_id?: string | null;
  ordinal: number;
  status: RunStatus;
  // [2026-06-23] Số dòng lần LOAD THÀNH CÔNG gần nhất (dữ liệu thực có trong
  // lake) — run fail 0 dòng KHÔNG xóa data cũ nên không reset số dòng về 0.
  rows_written: number;
  finished_at: string | null;
  run_id: string | null;
  run_number: number | null;
  sink_table: string | null;
  last_success_run_number: number | null;
  /** Per-table freshness stamp; distinct from `finished_at` (which is the
   *  most-recent terminal attempt) — `last_success_at` only advances on a
   *  successful landing. Null when the table has never landed successfully. */
  last_success_at: string | null;
  refresh_state: BatchTableRefreshState;
  active_run_id: string | null;
  state_changed_at: string | null;
  maintenance_started_at: string | null;
  truncate_started_at: string | null;
  truncated_at: string | null;
  refresh_error: string | null;
}

export function useTablesLastStatus(
  pipelineId: string | undefined,
  opts: { enabled?: boolean; refetchIntervalMs?: number } = {},
) {
  return useQuery({
    queryKey: ['pipelines', pipelineId, 'tables-last-status'],
    enabled: !!pipelineId && (opts.enabled ?? true),
    queryFn: async () => {
      const { data } = await api.get<{ items: PipelineTableLastStatus[] }>(
        `/pipelines/${pipelineId}/tables-last-status`,
      );
      return data;
    },
    staleTime: 5_000,
    refetchInterval: opts.refetchIntervalMs ?? false,
  });
}

// Phase 3.8: 4-card metrics cho Tab Overview. Window default 7d — staleTime
// 30s đủ cho UX (volume nhỏ); refetch khi user trigger run mới (invalidate
// từ useTriggerPipeline xảy ra qua RUNS_QK nhưng list metrics có queryKey
// riêng — gọi qc.invalidateQueries trong onSuccess của trigger nếu cần
// fresh ngay, hiện chấp nhận lag tối đa 30s).
const METRICS_QK = (id: string, window: string) =>
  ['pipelines', id, 'metrics', window] as const;

export function usePipelineMetrics(
  id: string | undefined,
  window: '1d' | '7d' | '30d' = '7d',
  opts: { refetchIntervalMs?: number } = {},
) {
  return useQuery({
    queryKey: id ? METRICS_QK(id, window) : ['pipelines', '_', 'metrics', window],
    enabled: !!id,
    queryFn: async () => {
      const { data } = await api.get<PipelineMetricsResponse>(
        `/pipelines/${id}/metrics`,
        { params: { window } },
      );
      return data;
    },
    staleTime: 30_000,
    refetchInterval: opts.refetchIntervalMs ?? false,
  });
}

// [D-053 P5 Phase 3.8 / 2026-05-14] Cross-pipeline sink collision check.
// Trả về list { sink_table, pipeline_id, pipeline_name } đã bị pipeline khác
// claim trong cùng sink_schema. FE chỉ enable hook khi tableMode === 'explicit'
// + step === 4 + có >=1 sink_table — tránh fetch ngầm các step trước.
export function useCheckCrossPipelineCollisions(
  sinkSchema: string,
  sinkTables: string[],
  excludePipelineId: string | undefined,
  enabled: boolean,
) {
  // Sort + dedup để queryKey ổn định khi user reorder (rare nhưng có).
  const uniqSorted = [...new Set(sinkTables.filter((n) => n.trim()))].sort();
  return useQuery({
    queryKey: ['pipelines', 'sink-collisions', sinkSchema, uniqSorted, excludePipelineId ?? null],
    enabled: enabled && uniqSorted.length > 0,
    queryFn: async () => {
      const params: Record<string, unknown> = {
        sink_schema: sinkSchema,
        names: uniqSorted.join(','),
      };
      if (excludePipelineId) params.exclude = excludePipelineId;
      const { data } = await api.get<SinkCollisionResponse>('/pipelines/sink-collisions', {
        params,
      });
      return data;
    },
    staleTime: 10_000,
  });
}

// [D-056 / 2026-05-14] Smart Auto Incremental — detect + expand-pattern.
// Cả hai đều POST nên dùng useQuery với queryFn body. queryKey hash theo
// connection + tables (sort để stable). Detect chỉ chạy khi `enabled` —
// Step 3 wizard call lúc mode='incremental' + có >=1 bảng. Pattern expand
// gọi tại Step 4 right-before-deploy nên dùng useMutation cho deterministic.
export function useDetectIncremental(
  connectionId: string | undefined,
  tables: { source_schema?: string | null; source_table: string }[],
  enabled: boolean,
) {
  // Stable key — sort theo `schema.table` để reorder không re-fire.
  const sortedKey = [...tables]
    .map((t) => `${t.source_schema ?? ''}.${t.source_table}`)
    .sort();
  return useQuery({
    queryKey: ['pipelines', 'detect-incremental', connectionId ?? null, sortedKey],
    enabled: enabled && !!connectionId && tables.length > 0,
    queryFn: async () => {
      const body: DetectIncrementalRequest = {
        connection_id: connectionId!,
        tables,
      };
      const { data } = await api.post<DetectIncrementalResponse>(
        '/pipelines/detect-incremental',
        body,
      );
      return data;
    },
    // 30s — detect là pure metadata, không cần refetch thường xuyên. User
    // edit table list → queryKey đổi → re-fire tự nhiên.
    staleTime: 30_000,
  });
}

/** Read a sample of the chosen column at the source and say what it holds.
 *
 * Unlike `useDetectIncremental`, which is pure metadata, this touches the
 * source — deliberately, because a column's name cannot answer whether
 * `20260701` is a calendar day or a billing month. Fires only once the
 * operator has picked a column, so it is their click that pays for it.
 */
export function useProbeWatermark(
  connectionId: string | null | undefined,
  sourceSchema: string | null | undefined,
  sourceTable: string | null | undefined,
  column: string | null | undefined,
  // `enabled: false` skips the source round trip entirely — set it for
  // columns the wizard already knows cannot be an encoded date (a plain
  // varchar business code, an unrecognised integer). The alternative was a
  // 15-second wait ending in "Nguồn không trả lời", for a `text` answer that
  // would not have changed a single wizard choice.
  options?: { enabled?: boolean },
) {
  return useQuery({
    queryKey: [
      'pipelines', 'probe-watermark',
      connectionId ?? null, sourceSchema ?? null, sourceTable ?? null, column ?? null,
    ],
    enabled: !!connectionId && !!sourceTable && !!column
      && (options?.enabled ?? true),
    queryFn: async () => {
      const { data } = await api.post<ProbeWatermarkResult>(
        '/pipelines/probe-watermark',
        {
          connection_id: connectionId!,
          source_schema: sourceSchema || null,
          source_table: sourceTable!,
          column: column!,
        },
      );
      return data;
    },
    // The answer is a property of the column, not of this moment, and the
    // probe costs a source round trip — so hold it for the wizard session.
    staleTime: 10 * 60_000,
    retry: false,
  });
}

export function useExpandPattern() {
  return useMutation({
    mutationFn: async (body: ExpandPatternRequest) => {
      const { data } = await api.post<ExpandPatternResponse>(
        '/pipelines/expand-pattern',
        body,
      );
      return data;
    },
  });
}

export function usePipelineRunLogs(
  pipelineId: string | undefined,
  runId: string | undefined,
  opts: { cursor?: string | null; refetchIntervalMs?: number } = {},
) {
  return useQuery({
    queryKey: [...(pipelineId && runId ? LOGS_QK(pipelineId, runId) : ['_logs']), opts.cursor],
    enabled: !!pipelineId && !!runId,
    queryFn: async () => {
      const params: Record<string, unknown> = {};
      if (opts.cursor) params.cursor = opts.cursor;
      const { data } = await api.get<PipelineRunLogsResponse>(
        `/pipelines/${pipelineId}/runs/${runId}/logs`,
        { params },
      );
      return data;
    },
    // Stop polling once the run has finished — the log no longer changes
    // (it polled every 3 s forever on a finished run).
    refetchInterval: (q) =>
      q.state.data && !isInFlight(q.state.data.status) ? false : (opts.refetchIntervalMs ?? false),
  });
}

// [2026-06-11] MAX(watermark) hiện tại ở bảng đích — auto-điền "Mốc bắt đầu"
// khi chuyển full_load→incremental (đặt = MAX → lần đầu chỉ nạp ngày mới).
export interface CurrentWatermarkTable {
  sink_table: string;
  source_table: string;
  watermark_column: string;
  current_max: string | null;
  // [2026-06-23] status: missing (bảng đích chưa tạo) | empty (có bảng + 0 row)
  // | present (có data) | unknown (lỗi probe). FE dùng để gợi ý dynamic preset
  // khi sink rỗng thay vì chỉ báo "không đọc được MAX".
  status?: 'missing' | 'empty' | 'present' | 'unknown';
  // [2026-06-24] BE detect format watermark per-table: 'yyyymmdd' | 'yyyymm'
  // | 'iso_date' | 'iso_datetime' | 'integer' | 'unknown'. FE dùng để chọn
  // mask input + preset Jinja phù hợp + default ô backfill ĐÚNG format
  // (KHÔNG hardcode YYYYMMDD sai cho MO_KEY).
  value_kind?: 'yyyymmdd' | 'yyyymm' | 'iso_date' | 'iso_datetime' | 'integer' | 'unknown';
  // Best default cho ô "Từ" trong backfill dialog. Priority chain:
  // 1) current_max → re-do partition mới nhất (an toàn nhất, idempotent).
  // 2) resolve(watermark_initial) → mốc cấu hình lúc tạo pipeline.
  // 3) heuristic theo value_kind + run_date.
  suggested_backfill_from?: string | null;
  // Upper bound used when the physical target was dropped/emptied but the
  // control-plane checkpoint still exists.
  suggested_backfill_to?: string | null;
  // Raw `watermark_initial` (có thể là Jinja chưa resolve) — FE hiển thị
  // trong tooltip "bảng này đang lấy data từ ..." để user khỏi mò DB.
  watermark_initial?: string | null;
  // Runtime checkpoint actually used by a normal incremental run. This takes
  // precedence over watermark_initial after the first successful commit.
  committed_checkpoint?: string | null;
  effective_next_condition?: string | null;
  // True when target is missing/empty while a committed checkpoint remains.
  // A normal run would skip historical rows and must be replaced by backfill.
  recovery_required?: boolean;
}
export function useCurrentWatermark() {
  return useMutation({
    mutationFn: async (pipelineId: string) => {
      const { data } = await api.get<{ tables: CurrentWatermarkTable[] }>(
        `/pipelines/${pipelineId}/watermark-current`,
      );
      return data.tables;
    },
  });
}

// [2026-06-24] Query version — lazy-fetched khi backfill dialog mở. Cache 60s
// để các re-open trong cùng phiên không re-query StarRocks (current_max thay
// đổi chậm; user thấy stale ~1m chấp nhận được).
export function usePipelineWatermarkCurrent(
  pipelineId: string | undefined,
  enabled: boolean,
) {
  return useQuery({
    queryKey: ['pipelines', pipelineId, 'watermark-current'],
    queryFn: async () => {
      const { data } = await api.get<{ tables: CurrentWatermarkTable[] }>(
        `/pipelines/${pipelineId}/watermark-current`,
      );
      return data.tables;
    },
    enabled: enabled && !!pipelineId,
    staleTime: 60_000,
  });
}
