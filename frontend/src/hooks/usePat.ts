import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import api from '@/lib/api';

export interface TokenOut {
  id: string;
  name: string;
  prefix: string;
  expires_at: string | null;
  last_used_at: string | null;
  created_at: string;
}

export interface TokenCreatedOut extends TokenOut {
  token: string;
}

const QK = ['pat', 'tokens'];

export function useTokens() {
  return useQuery({
    queryKey: QK,
    queryFn: () => api.get<TokenOut[]>('/users/me/tokens').then((r) => r.data),
  });
}

export function useCreateToken() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (data: { name: string; expires_in_days?: number | null }) =>
      api.post<TokenCreatedOut>('/users/me/tokens', data).then((r) => r.data),
    onSuccess: () => qc.invalidateQueries({ queryKey: QK }),
  });
}

export function useDeleteToken() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (id: string) =>
      api.delete(`/users/me/tokens/${id}`).then((r) => r.data),
    onSuccess: () => qc.invalidateQueries({ queryKey: QK }),
  });
}
