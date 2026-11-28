import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import api from '@/lib/api';
import type {
  Connection,
  ConnectionCreatePayload,
  ConnectionUpdatePayload,
  ConnectionTestInlinePayload,
  ConnectionTestResult,
} from '@/types/connection';

export interface ConnectionListResponse {
  items: Connection[];
  total: number;
  page: number;
  pages: number;
}

export interface ConnectionFilters {
  page?: number;
  page_size?: number;
  db_type?: string;
  role?: 'source' | 'sink';
  search?: string;
}

const QK = ['connections'] as const;

export function useConnection(id: string | undefined) {
  return useQuery({
    queryKey: [...QK, 'detail', id],
    queryFn: async () => {
      const { data } = await api.get<Connection>(`/connections/${id}`);
      return data;
    },
    enabled: !!id,
    staleTime: 60_000,
  });
}

export function useConnections(filters: ConnectionFilters = {}) {
  return useQuery({
    queryKey: [...QK, filters],
    queryFn: async () => {
      const params: Record<string, unknown> = {
        page: filters.page ?? 1,
        page_size: filters.page_size ?? 20,
      };
      if (filters.db_type) params.db_type = filters.db_type;
      if (filters.role) params.role = filters.role;
      if (filters.search) params.search = filters.search;
      const { data } = await api.get<ConnectionListResponse>('/connections', { params });
      return data;
    },
    staleTime: 30_000,
  });
}

export function useCreateConnection() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (payload: ConnectionCreatePayload) =>
      api.post<Connection>('/connections', payload).then((r) => r.data),
    onSuccess: () => qc.invalidateQueries({ queryKey: QK }),
  });
}

export function useUpdateConnection() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: ({ id, payload }: { id: string; payload: ConnectionUpdatePayload }) =>
      api.put<Connection>(`/connections/${id}`, payload).then((r) => r.data),
    onSuccess: () => qc.invalidateQueries({ queryKey: QK }),
  });
}

export function useDeleteConnection() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (id: string) => api.delete(`/connections/${id}`).then((r) => r.data),
    onSuccess: () => qc.invalidateQueries({ queryKey: QK }),
  });
}

export function useTestConnectionInline() {
  return useMutation({
    mutationFn: (payload: ConnectionTestInlinePayload) =>
      api.post<ConnectionTestResult>('/connections/test', payload).then((r) => r.data),
  });
}

export function useTestConnectionById() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (id: string) =>
      api.post<ConnectionTestResult>(`/connections/${id}/test`).then((r) => r.data),
    onSuccess: () => qc.invalidateQueries({ queryKey: QK }),
  });
}

// ─── Schema inference (file/rest_api) ────────────────────────────────────
// Match backend app/schemas/connection.py InferSchemaResponse
export interface InferredColumn {
  name: string;
  col_type: string;
}
export interface InferSchemaResult {
  success: boolean;
  message: string;
  table_name: string;
  columns: InferredColumn[];
  sample_row_count: number;
}

export function useInferSchema() {
  return useMutation({
    mutationFn: (connectionId: string) =>
      api
        .post<InferSchemaResult>(`/connections/${connectionId}/infer-schema`)
        .then((r) => r.data),
  });
}

// ─── Preview sample data (file/rest_api) ─────────────────────────────────
export interface PreviewDataResult {
  success: boolean;
  message: string;
  columns: string[];
  rows: string[][];
  truncated: boolean;
}

export function usePreviewData() {
  return useMutation({
    mutationFn: (connectionId: string) =>
      api
        .post<PreviewDataResult>(`/connections/${connectionId}/preview?limit=20`)
        .then((r) => r.data),
  });
}
