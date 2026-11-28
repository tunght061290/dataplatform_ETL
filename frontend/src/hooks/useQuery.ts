// M4 — hooks gọi `/api/v1/query/*`.
//
// Lưu ý: tên file trùng chữ "useQuery" của TanStack — nhưng đây là module domain
// "query workspace", các hook trong này có prefix `useQuery*` rõ ràng.
import { useCallback, useRef } from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import api from '@/lib/api';
import type {
  ExportFormat,
  QueryExecuteRequest,
  QueryExecuteResponse,
  QueryHistoryListResponse,
  SavedQuery,
  SavedQueryCreate,
  SavedQueryListResponse,
  SavedQueryUpdate,
} from '@/types/query';

const QK_HISTORY = ['query', 'history'] as const;
const QK_SAVED = ['query', 'saved'] as const;

// ─── Execute (with cancel support — Sprint J.D) ──────────────────────────
export function useQueryExecute() {
  const qc = useQueryClient();
  const controllerRef = useRef<AbortController | null>(null);

  const mutation = useMutation({
    mutationFn: async (payload: QueryExecuteRequest) => {
      // Abort any prior in-flight request before starting a new one.
      controllerRef.current?.abort();
      const controller = new AbortController();
      controllerRef.current = controller;
      try {
        const { data } = await api.post<QueryExecuteResponse>(
          '/query/execute',
          payload,
          { signal: controller.signal },
        );
        return data;
      } finally {
        if (controllerRef.current === controller) {
          controllerRef.current = null;
        }
      }
    },
    onSettled: () => {
      // Mỗi lần execute (success/failed) đều ghi history ở backend → invalidate.
      qc.invalidateQueries({ queryKey: QK_HISTORY });
    },
  });

  const cancel = useCallback(() => {
    controllerRef.current?.abort();
    controllerRef.current = null;
    // [M11-C1 pre-tag round 3] Also kill StarRocks query server-side.
    // Fire-and-forget — don't await, the important thing is the HTTP abort.
    api.post('/query/cancel').catch(() => {});
  }, []);

  return Object.assign(mutation, { cancel });
}

// ─── Export ──────────────────────────────────────────────────────────────
export function useQueryExport() {
  return useMutation({
    mutationFn: async (payload: { sql: string; format: ExportFormat; database?: string }) => {
      const res = await api.post('/query/export', payload, { responseType: 'blob' });
      // Content-Disposition: attachment; filename="query_<ts>.<ext>"
      const cd = (res.headers['content-disposition'] as string | undefined) ?? '';
      const m = cd.match(/filename="([^"]+)"/);
      const filename = m ? m[1] : `query.${payload.format}`;
      return { blob: res.data as Blob, filename };
    },
  });
}

// ─── History ─────────────────────────────────────────────────────────────
export function useQueryHistory(
  page = 1,
  pageSize = 20,
  filters: { status?: string; q?: string } = {},
) {
  const status = filters.status || undefined;
  const q = filters.q?.trim() || undefined;
  return useQuery({
    queryKey: [...QK_HISTORY, { page, pageSize, status, q }],
    queryFn: async () => {
      // Server-side filters: filtering one fetched page in the browser
      // reported "no results" while later pages had matches.
      const { data } = await api.get<QueryHistoryListResponse>('/query/history', {
        params: { page, page_size: pageSize, status, q },
      });
      return data;
    },
    staleTime: 10_000,
  });
}

// ─── Saved ───────────────────────────────────────────────────────────────
export function useSavedQueries(page = 1, pageSize = 20) {
  return useQuery({
    queryKey: [...QK_SAVED, { page, pageSize }],
    queryFn: async () => {
      const { data } = await api.get<SavedQueryListResponse>('/query/saved', {
        params: { page, page_size: pageSize },
      });
      return data;
    },
    staleTime: 10_000,
  });
}

export function useCreateSavedQuery() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: async (payload: SavedQueryCreate) => {
      const { data } = await api.post<SavedQuery>('/query/saved', payload);
      return data;
    },
    onSuccess: () => qc.invalidateQueries({ queryKey: QK_SAVED }),
  });
}

export function useUpdateSavedQuery() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: async ({ id, payload }: { id: string; payload: SavedQueryUpdate }) => {
      const { data } = await api.put<SavedQuery>(`/query/saved/${id}`, payload);
      return data;
    },
    onSuccess: () => qc.invalidateQueries({ queryKey: QK_SAVED }),
  });
}

export function useDeleteSavedQuery() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: async (id: string) => {
      await api.delete(`/query/saved/${id}`);
    },
    onSuccess: () => qc.invalidateQueries({ queryKey: QK_SAVED }),
  });
}
