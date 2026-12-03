// TanStack Query hooks for Notifications — Sprint F2.
// Polling 30s for real-time inbox refresh (no WebSocket).
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import api from '@/lib/api';
import type {
  InboxResponse,
  MatrixBulkUpdateRow,
  MatrixRow,
  MatrixRowUpdate,
  Subscription,
  SubscriptionUpdate,
  VerifyTelegramResult,
  WatchEntry,
} from '@/types/notification';

const QK = ['notifications'] as const;
const POLL_MS = 30_000;

export interface InboxFilters {
  unread_only?: boolean;
  event_type?: string;
  severity?: string;
  page?: number;
  size?: number;
}

export function useInbox(filters: InboxFilters = {}) {
  return useQuery({
    queryKey: [...QK, 'inbox', filters],
    queryFn: async () => {
      const params: Record<string, unknown> = {};
      if (filters.unread_only !== undefined) params.unread_only = filters.unread_only;
      if (filters.event_type) params.event_type = filters.event_type;
      if (filters.severity) params.severity = filters.severity;
      if (filters.page) params.page = filters.page;
      if (filters.size) params.size = filters.size;
      const { data } = await api.get<InboxResponse>('/notifications/inbox', { params });
      return data;
    },
    refetchInterval: POLL_MS,
    staleTime: 10_000,
  });
}

export function useUnreadCount() {
  return useQuery({
    queryKey: [...QK, 'unread-count'],
    queryFn: async () => {
      const { data } = await api.get<InboxResponse>('/notifications/inbox', {
        params: { unread_only: true, size: 1 },
      });
      return data.unread;
    },
    refetchInterval: POLL_MS,
    staleTime: 10_000,
  });
}

export function useMarkRead() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (id: string) => api.post(`/notifications/${id}/read`),
    onSuccess: () => qc.invalidateQueries({ queryKey: QK }),
  });
}

export function useMarkAllRead() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: () => api.post('/notifications/read-all').then((r) => r.data),
    onSuccess: () => qc.invalidateQueries({ queryKey: QK }),
  });
}

export function useDismiss() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (id: string) => api.delete(`/notifications/${id}`),
    onSuccess: () => qc.invalidateQueries({ queryKey: QK }),
  });
}

// ── Subscription ────────────────────────────────────────────────────────

export function useSubscription() {
  return useQuery({
    queryKey: [...QK, 'subscription'],
    queryFn: async () => {
      const { data } = await api.get<Subscription>('/notifications/subscription');
      return data;
    },
    staleTime: 30_000,
  });
}

/** Whether the platform has a server for email / Telegram at all. A channel
 *  without one never delivers, whatever the user subscribes to. */
export function useNotificationChannels() {
  return useQuery({
    queryKey: [...QK, 'channels'],
    queryFn: async () =>
      (await api.get<{ email: boolean; telegram: boolean }>('/notifications/channels')).data,
    staleTime: 60_000,
  });
}

export function useUpdateSubscription() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (payload: SubscriptionUpdate) =>
      api.patch<Subscription>('/notifications/subscription', payload).then((r) => r.data),
    onSuccess: () => qc.invalidateQueries({ queryKey: [...QK, 'subscription'] }),
  });
}

export function useRequestTelegramVerify() {
  return useMutation({
    mutationFn: () =>
      api.post<{ sent: boolean }>('/notifications/telegram/request-verify').then((r) => r.data),
  });
}

export function useVerifyTelegram() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (code: string) =>
      api
        .post<VerifyTelegramResult>('/notifications/telegram/verify', { code })
        .then((r) => r.data),
    onSuccess: () => qc.invalidateQueries({ queryKey: [...QK, 'subscription'] }),
  });
}

// ── Watch / Mute ────────────────────────────────────────────────────────

export function useWatch() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (entry: WatchEntry) =>
      api.post<Subscription>('/notifications/watch', entry).then((r) => r.data),
    onSuccess: () => qc.invalidateQueries({ queryKey: [...QK, 'subscription'] }),
  });
}

export function useUnwatch() {
  const qc = useQueryClient();
  return useMutation({
    // Path-based DELETE — body-on-DELETE was unreliable through axios+nginx
    // and produced 422s. Encode each segment so FQN-style IDs survive.
    mutationFn: ({ resource_type, resource_id }: { resource_type: string; resource_id: string }) =>
      api
        .delete<Subscription>(
          `/notifications/watch/${encodeURIComponent(resource_type)}/${encodeURIComponent(resource_id)}`,
        )
        .then((r) => r.data),
    onSuccess: () => qc.invalidateQueries({ queryKey: [...QK, 'subscription'] }),
  });
}

export function useMute() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (entry: WatchEntry) =>
      api.post<Subscription>('/notifications/mute', entry).then((r) => r.data),
    onSuccess: () => qc.invalidateQueries({ queryKey: [...QK, 'subscription'] }),
  });
}

export function useUnmute() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: ({ resource_type, resource_id }: { resource_type: string; resource_id: string }) =>
      api
        .delete<Subscription>(
          `/notifications/mute/${encodeURIComponent(resource_type)}/${encodeURIComponent(resource_id)}`,
        )
        .then((r) => r.data),
    onSuccess: () => qc.invalidateQueries({ queryKey: [...QK, 'subscription'] }),
  });
}

// ── Admin Matrix ────────────────────────────────────────────────────────

export function useSubscriptionMatrix() {
  return useQuery({
    queryKey: [...QK, 'matrix'],
    queryFn: async () => {
      const { data } = await api.get<MatrixRow[]>('/notifications/admin/matrix');
      return data;
    },
    staleTime: 30_000,
  });
}

export function useUpdateMatrixRow() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: ({ id, payload }: { id: string; payload: MatrixRowUpdate }) =>
      api.patch<MatrixRow>(`/notifications/admin/matrix/${id}`, payload).then((r) => r.data),
    onSuccess: () => qc.invalidateQueries({ queryKey: [...QK, 'matrix'] }),
  });
}

export function useBulkUpdateMatrix() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (rows: MatrixBulkUpdateRow[]) =>
      api
        .post<MatrixRow[]>('/notifications/admin/matrix/bulk', { rows })
        .then((r) => r.data),
    onSuccess: () => qc.invalidateQueries({ queryKey: [...QK, 'matrix'] }),
  });
}
