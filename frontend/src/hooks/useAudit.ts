// TanStack Query hooks for Audit Log — Sprint G1.
import { useMutation, useQuery } from '@tanstack/react-query';
import api from '@/lib/api';
import type {
  AuditEventDef,
  AuditLogListResponse,
  AuditLogOut,
  AuditStatsOut,
  ComplianceReportOut,
} from '@/types/audit';

const QK = ['audit'] as const;

export interface AuditLogFilters {
  page?: number;
  size?: number;
  event_type?: string;
  event_category?: string;
  severity?: string;
  status?: string;
  user_id?: string;
  resource_type?: string;
  resource_id?: string;
  from?: string;
  to?: string;
  search?: string;
}

function _params(filters: AuditLogFilters): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  Object.entries(filters).forEach(([k, v]) => {
    if (v !== undefined && v !== null && v !== '') out[k] = v;
  });
  return out;
}

export function useAuditLogs(filters: AuditLogFilters = {}) {
  return useQuery({
    queryKey: [...QK, 'logs', filters],
    queryFn: async () => {
      const { data } = await api.get<AuditLogListResponse>('/audit/logs', {
        params: _params(filters),
      });
      return data;
    },
  });
}

export function useAuditLog(id: string | undefined) {
  return useQuery({
    queryKey: [...QK, 'log', id],
    enabled: Boolean(id),
    queryFn: async () => {
      const { data } = await api.get<AuditLogOut>(`/audit/logs/${id}`);
      return data;
    },
  });
}

export function useAuditStats(from?: string, to?: string) {
  return useQuery({
    queryKey: [...QK, 'stats', from, to],
    queryFn: async () => {
      const params: Record<string, unknown> = {};
      if (from) params.from = from;
      if (to) params.to = to;
      const { data } = await api.get<AuditStatsOut>('/audit/stats', { params });
      return data;
    },
  });
}

export function useAuditEventCatalog() {
  return useQuery({
    queryKey: [...QK, 'events'],
    queryFn: async () => {
      const { data } = await api.get<{ events: AuditEventDef[] }>('/audit/events');
      return data.events;
    },
    staleTime: 60 * 60 * 1000,
  });
}

export function useComplianceReport(
  report: 'failed-logins' | 'data-exports' | 'permission-changes' | 'admin-activity',
  from?: string,
  to?: string,
) {
  return useQuery({
    queryKey: [...QK, 'report', report, from, to],
    queryFn: async () => {
      const params: Record<string, unknown> = {};
      if (from) params.from = from;
      if (to) params.to = to;
      const { data } = await api.get<ComplianceReportOut>(`/audit/reports/${report}`, {
        params,
      });
      return data;
    },
  });
}

// [BUG-FIX 2026-05-17] Export CSV qua axios (blob) thay vì `<a href>`.
// Trước fix: <a href={apiUrl}> mở tab mới → browser KHÔNG gửi
// Authorization: Bearer → endpoint trả 401, user thấy CSV trống/lỗi.
// Sau fix: axios GET với responseType='blob' để gửi header auth bình thường,
// rồi tạo blob URL + trigger download client-side.
export function useAuditExportCsv() {
  return useMutation({
    mutationFn: async (filters: AuditLogFilters) => {
      const res = await api.get('/audit/logs/export.csv', {
        params: _params(filters),
        responseType: 'blob',
      });
      const cd = (res.headers['content-disposition'] as string | undefined) ?? '';
      const m = cd.match(/filename="([^"]+)"/);
      const filename = m ? m[1] : `audit_logs_${Date.now()}.csv`;
      return { blob: res.data as Blob, filename };
    },
  });
}
