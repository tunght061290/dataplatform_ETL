import { useQuery } from '@tanstack/react-query';
import api from '@/lib/api';
import type { AlertIncident } from '@/types/monitoring';

export interface DashboardActivity {
  batch_enabled: number;
  cdc_enabled: number;
  batch_running: number;
  batch_waiting: number;
  outcomes: { success: number; failed: number; partial_success: number; canceled: number };
  completed: number;
  window_start: string;
  window_end: string;
  observed_at: string;
  timezone: string;
}
export interface DashboardIssue {
  id: string;
  kind: 'table' | 'pipeline';
  pipeline_id: string;
  pipeline_name: string;
  pipeline_type: string;
  run_id: string;
  owner: string | null;
  source_schema: string | null;
  source_table: string | null;
  sink_table: string | null;
  ordinal: number | null;
  error_message: string | null;
  rows_written: number | null;
  observed_at: string;
}
export interface DashboardIssues {
  items: DashboardIssue[];
  total: number;
  unfiltered_total: number;
  page: number;
  page_size: number;
  observed_at: string;
}
export interface DashboardIncidents { items: AlertIncident[]; total: number; observed_at: string }

const options = { staleTime: 15_000, retry: 1, refetchIntervalInBackground: false };
export function useDashboardActivity(hours: number, live: boolean) {
  return useQuery({ ...options, queryKey: ['dashboard', 'activity', hours],
    queryFn: () => api.get<DashboardActivity>('/monitoring/dashboard/activity', {params: {hours}}).then(r => r.data),
    refetchInterval: live ? 30_000 : false, refetchOnWindowFocus: live });
}
export function useDashboardIssues(params: { page: number; search: string; kind: string }, enabled: boolean, live: boolean) {
  return useQuery({ ...options, queryKey: ['dashboard', 'issues', params],
    queryFn: () => api.get<DashboardIssues>('/monitoring/dashboard/issues', {params: {...params, page_size: 6}}).then(r => r.data),
    enabled, refetchInterval: live ? 30_000 : false, refetchOnWindowFocus: live });
}
export function useDashboardIncidents(enabled: boolean, live: boolean) {
  return useQuery({ ...options, queryKey: ['dashboard', 'incidents'],
    queryFn: () => api.get<DashboardIncidents>('/monitoring/dashboard/incidents').then(r => r.data),
    enabled, refetchInterval: live ? 30_000 : false, refetchOnWindowFocus: live });
}
export function issueRunUrl(issue: Pick<DashboardIssue, 'pipeline_id' | 'pipeline_type' | 'run_id'>) {
  return `/pipelines/${issue.pipeline_id}?tab=runs&runId=${encodeURIComponent(issue.run_id)}`;
}
/** Request failure invalidates an all-clear immediately; the age keeps advancing
 * even when a cached response says is_stale=false or polling has been paused. */
export function observationStale(stamp: string | undefined, now: number, failed = false, ttl = 90_000) {
  const time = Date.parse(stamp ?? '');
  return failed || !Number.isFinite(time) || time > now + 30_000 || now - time > ttl;
}
