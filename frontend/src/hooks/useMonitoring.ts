// TanStack Query hooks cho Monitoring — Sprint E2.
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import api from '@/lib/api';
import type {
  AlertIncident,
  AlertRule,
  AlertRuleCreate,
  AlertRuleUpdate,
  DashboardFailingTable,
  DashboardRecentRun,
  MetricSeries,
  OverviewKpis,
  OverviewToday,
  PromTarget,
  SystemHealthResponse,
} from '@/types/monitoring';

const QK = ['monitoring'] as const;

// ── Rules CRUD ───────────────────────────────────────────────────────────

export function useAlertRules(enabled?: boolean) {
  return useQuery({
    queryKey: [...QK, 'rules', enabled ?? 'all'],
    queryFn: async () => {
      const params: Record<string, unknown> = {};
      if (enabled !== undefined) params.enabled = enabled;
      const { data } = await api.get<AlertRule[]>('/monitoring/rules', { params });
      return data;
    },
    staleTime: 15_000,
  });
}

export function useAlertRule(id: string | undefined) {
  return useQuery({
    queryKey: [...QK, 'rules', 'detail', id],
    queryFn: async () => {
      const { data } = await api.get<AlertRule>(`/monitoring/rules/${id}`);
      return data;
    },
    enabled: !!id,
  });
}

export function useCreateAlertRule() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (payload: AlertRuleCreate) =>
      api.post<AlertRule>('/monitoring/rules', payload).then((r) => r.data),
    onSuccess: () => qc.invalidateQueries({ queryKey: [...QK, 'rules'] }),
  });
}

export function useUpdateAlertRule() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: ({ id, payload }: { id: string; payload: AlertRuleUpdate }) =>
      api.patch<AlertRule>(`/monitoring/rules/${id}`, payload).then((r) => r.data),
    onSuccess: () => qc.invalidateQueries({ queryKey: [...QK, 'rules'] }),
  });
}

export function useDeleteAlertRule() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (id: string) =>
      api.delete(`/monitoring/rules/${id}`).then((r) => r.data),
    onSuccess: () => qc.invalidateQueries({ queryKey: [...QK, 'rules'] }),
  });
}

// ── Incidents ────────────────────────────────────────────────────────────

export interface IncidentFilters {
  rule_id?: string;
  unresolved_only?: boolean;
  limit?: number;
}

export function useAlertIncidents(
  filters: IncidentFilters = {},
  refetchMs: number | false = 30_000,
  // BE gates /monitoring/incidents to admin/de — without this a viewer on the
  // dashboard would 403 on every poll and fill the log with noise.
  enabled = true,
) {
  // [M1] refetchMs param — pass `false` to disable auto-refresh (RefreshIndicator
  // toggle wires this). Keeps 30s default for callers that don't care.
  return useQuery({
    queryKey: [...QK, 'incidents', filters],
    queryFn: async () => {
      const params: Record<string, unknown> = { limit: filters.limit ?? 50 };
      if (filters.rule_id) params.rule_id = filters.rule_id;
      if (filters.unresolved_only) params.unresolved_only = true;
      const { data } = await api.get<AlertIncident[]>('/monitoring/incidents', {
        params,
      });
      return data;
    },
    enabled,
    refetchInterval: refetchMs,
  });
}

export function useAcknowledgeIncident() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (incident_id: string) =>
      api
        .post<AlertIncident>(`/monitoring/incidents/${incident_id}/acknowledge`)
        .then((r) => r.data),
    onSuccess: () => qc.invalidateQueries({ queryKey: [...QK, 'incidents'] }),
  });
}

// ── Metrics ──────────────────────────────────────────────────────────────

export function usePromInstant(q: string | null) {
  return useQuery({
    queryKey: [...QK, 'instant', q],
    queryFn: async () => {
      const { data } = await api.get<unknown>('/monitoring/metrics/instant', {
        params: { q },
      });
      return data;
    },
    enabled: !!q,
    staleTime: 10_000,
  });
}

export interface RangeOpts {
  promql: string;
  startMinutesAgo?: number;
  stepSeconds?: number;
  refetchMs?: number;
}

export function usePromRange({
  promql,
  startMinutesAgo = 60,
  stepSeconds = 30,
  refetchMs,
}: RangeOpts) {
  return useQuery({
    queryKey: [...QK, 'range', promql, startMinutesAgo, stepSeconds],
    queryFn: async () => {
      const { data } = await api.post<MetricSeries[]>(
        '/monitoring/metrics/range',
        {
          promql,
          start_minutes_ago: startMinutesAgo,
          step_seconds: stepSeconds,
        },
      );
      return data;
    },
    enabled: !!promql,
    refetchInterval: refetchMs,
    staleTime: 5_000,
  });
}

// ── Dashboard prebuilt ───────────────────────────────────────────────────

// Dashboard home — calendar-day KPIs + batch/cdc split (P0-1/P1-8).
export function useOverviewToday(refetchMs: number | false = 30_000) {
  return useQuery({
    queryKey: [...QK, 'overview-today'],
    queryFn: async () => {
      const { data } = await api.get<OverviewToday>(
        '/monitoring/dashboard/overview-today',
      );
      return data;
    },
    refetchInterval: refetchMs,
    staleTime: 10_000,
  });
}

// P1-2 — top-N recent runs across all pipelines, optional status filter.
export function useDashboardRecentRuns(
  limit = 5,
  status?: 'success' | 'failed' | 'running' | 'error',
  refetchMs: number | false = 30_000,
  // [RBAC 2026-06-02] BE /monitoring/dashboard/recent-runs gate admin/de/da →
  // viewer/business gọi sẽ 403 (KPI bể + spam log mỗi 30s). Caller truyền
  // enabled=false cho role không đủ quyền để bỏ qua hẳn request.
  enabled = true,
  // [UI AUDIT 2026-06-11] Panel "Cần chú ý" truyền true → BE collapse về latest
  // run mỗi pipeline (1 pipeline fail N lần KHÔNG chiếm N dòng).
  distinctPipelines = false,
) {
  return useQuery({
    queryKey: [...QK, 'recent-runs', limit, status ?? 'all', refetchMs, distinctPipelines],
    queryFn: async () => {
      const params: Record<string, unknown> = { limit };
      if (status) params.status = status;
      if (distinctPipelines) params.distinct_pipelines = true;
      const { data } = await api.get<DashboardRecentRun[]>(
        '/monitoring/dashboard/recent-runs',
        { params },
      );
      return data;
    },
    enabled,
    refetchInterval: refetchMs,
    staleTime: 10_000,
  });
}

export function useOverviewKpis(refetchMs: number | false = 30_000) {
  // [M1] Accept `false` to disable polling (RefreshIndicator pause).
  return useQuery({
    queryKey: [...QK, 'overview', refetchMs],
    queryFn: async () => {
      const { data } = await api.get<OverviewKpis>(
        '/monitoring/dashboard/overview',
      );
      return data;
    },
    refetchInterval: refetchMs,
    staleTime: 10_000,
  });
}

export interface TimelineDay {
  date: string;
  success: number;
  failed: number;
}

export function useAggregateTimeline(
  days = 7,
  pipelineId?: string,
  refetchMs: number | false = false,
  pipelineType?: 'batch' | 'cdc',
) {
  // [M1] refetchMs param — RefreshIndicator on PipelineMonitoringPage wires
  // this. Default false (timeline is 7d aggregate, doesn't need auto-poll).
  return useQuery({
    queryKey: [
      ...QK,
      'aggregate-timeline',
      days,
      pipelineId ?? 'all',
      pipelineType ?? 'all',
    ],
    queryFn: async () => {
      const params: Record<string, unknown> = { days };
      if (pipelineId) params.pipeline_id = pipelineId;
      if (pipelineType) params.pipeline_type = pipelineType;
      const { data } = await api.get<TimelineDay[]>(
        '/monitoring/dashboard/timeline',
        { params },
      );
      return data;
    },
    refetchInterval: refetchMs,
    staleTime: 60_000,
  });
}

export function usePipelineTimeline(pipelineId: string | undefined, days = 30) {
  return useQuery({
    queryKey: [...QK, 'timeline', pipelineId, days],
    queryFn: async () => {
      const { data } = await api.get<unknown>(
        `/monitoring/dashboard/pipelines/${pipelineId}/timeline`,
        { params: { days } },
      );
      return data as {
        days: { date: string; success: number; failed: number; running: number }[];
      };
    },
    enabled: !!pipelineId,
    staleTime: 60_000,
  });
}

export function useSystemHealth(
  refetchMs: number | false = 30_000,
  // BE gates /monitoring/system/health to admin/de.
  enabled = true,
  refetchOnWindowFocus = true,
) {
  return useQuery({
    queryKey: [...QK, 'system-health'],
    queryFn: async () => {
      const { data } = await api.get<SystemHealthResponse>('/monitoring/system/health');
      return data;
    },
    enabled,
    refetchOnWindowFocus,
    refetchInterval: refetchMs,
    staleTime: 15_000,
    // [2026-06-09] Giữ dữ liệu cũ khi đang refetch → tránh skeleton chớp
    // qua sau lần load đầu, cards transition mượt.
    placeholderData: (prev) => prev,
  });
}

export function usePromTargets(refetchMs: number | false = 30_000) {
  return useQuery({
    queryKey: [...QK, 'targets'],
    queryFn: async () => {
      const { data } = await api.get<PromTarget[]>('/monitoring/system/targets');
      return data;
    },
    refetchInterval: refetchMs,
    staleTime: 15_000,
  });
}

// Same admin/de/da gate as recent-runs — callers pass enabled=false for roles
// that would only get a 403 every poll.
export function useFailingTables(
  limit = 6,
  refetchMs: number | false = 30_000,
  enabled = true,
) {
  return useQuery({
    queryKey: [...QK, 'failing-tables', limit, refetchMs],
    queryFn: async () => {
      const { data } = await api.get<DashboardFailingTable[]>(
        '/monitoring/dashboard/failing-tables',
        { params: { limit } },
      );
      return data;
    },
    enabled,
    refetchInterval: refetchMs,
    staleTime: 10_000,
  });
}
