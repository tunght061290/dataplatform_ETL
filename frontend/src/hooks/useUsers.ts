import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import api from '@/lib/api';
import { useAuthStore } from '@/stores/authStore';
import type { User } from '@/types/user';

export interface UserListResponse {
  items: User[];
  total: number;
  page: number;
  pages: number;
  active_admin_count?: number;  // server-wide active admin count (last-admin guard)
}

export interface UserCreatePayload {
  username: string;
  email: string;
  full_name: string;
  password: string;
  roles: string[];
  note?: string;
}

export interface UserUpdatePayload {
  email?: string;
  full_name?: string;
  roles?: string[];
  is_active?: boolean;
  note?: string;
  org_id?: string | null;
  clearance_level?: number;
}

const QK = ['users'] as const;

export function useUsers(page = 1, pageSize = 20, q = '', enabled = true) {
  const trimmed = q.trim();
  return useQuery({
    queryKey: [...QK, { page, pageSize, q: trimmed }],
    queryFn: async () => {
      const { data } = await api.get<UserListResponse>('/users', {
        params: {
          page,
          page_size: pageSize,
          ...(trimmed ? { q: trimmed } : {}),
        },
      });
      return data;
    },
    // `enabled` cho phép caller (vd StewardCard non-admin) bỏ qua fetch — /users
    // là admin-only nên gọi khi không cần sẽ 403.
    enabled,
    staleTime: 30_000,
    placeholderData: (prev) => prev,
  });
}

export function useCreateUser() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (payload: UserCreatePayload) =>
      api.post<User>('/users', payload).then((r) => r.data),
    onSuccess: () => qc.invalidateQueries({ queryKey: QK }),
  });
}

export function useUpdateUser() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: ({ id, payload }: { id: string; payload: UserUpdatePayload }) =>
      api
        .put<User>(`/users/${id}`, payload)
        .then((r) => r.data),
    onSuccess: (result, variables) => {
      // Paint the committed role immediately in every cached users page;
      // the invalidation below still reconciles pagination/server counts.
      qc.setQueriesData<UserListResponse>({ queryKey: QK }, (current) => {
        if (!current) return current;
        return {
          ...current,
          items: current.items.map((user) =>
            user.id === variables.id ? result : user,
          ),
        };
      });
      if (useAuthStore.getState().user?.id === variables.id) {
        void useAuthStore.getState().refetchMe();
      }
      void qc.invalidateQueries({ queryKey: QK });
    },
  });
}

export function useToggleUserActive() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: ({ id, active }: { id: string; active: boolean }) =>
      api
        .post<User>(`/users/${id}/${active ? 'enable' : 'disable'}`)
        .then((r) => r.data),
    onSuccess: () => qc.invalidateQueries({ queryKey: QK }),
  });
}

export function useDeleteUser() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (id: string) => api.delete(`/users/${id}`).then((r) => r.data),
    onSuccess: () => qc.invalidateQueries({ queryKey: QK }),
  });
}

export function useAdminSetUserPassword() {
  return useMutation({
    mutationFn: ({ id, new_password }: { id: string; new_password: string }) =>
      api
        .post<User>(`/users/${id}/password`, { new_password })
        .then((r) => r.data),
  });
}
