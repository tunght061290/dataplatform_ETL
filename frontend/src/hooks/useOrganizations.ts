// ABAC Wave 1.6 — Organization CRUD hooks.
// Endpoints: GET /organizations (tree), GET/POST/PATCH/DELETE /organizations/{id}
// Backend: backend/app/modules/organization/api.py

import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import api from '@/lib/api';

export type OrgType = 'HO' | 'REGION' | 'BRANCH' | 'DEPT';

export interface OrgNode {
  id: string;
  code: string;
  name: string;
  type: OrgType;
  parent_id: string | null;
  manager_user_id: string | null;
  created_at: string;
  updated_at: string;
  children: OrgNode[];
}

export interface OrgCreatePayload {
  code: string;
  name: string;
  type: OrgType;
  parent_id?: string | null;
  manager_user_id?: string | null;
}

export interface OrgUpdatePayload {
  name?: string;
  manager_user_id?: string | null;
}

const QK = ['organizations'] as const;

export function useOrganizationTree() {
  return useQuery({
    queryKey: QK,
    queryFn: async () => {
      const { data } = await api.get<OrgNode[]>('/organizations');
      return data;
    },
    staleTime: 30_000,
  });
}

// Flattened view — useful for table rendering + parent dropdown.
export function useOrganizationsFlat() {
  const { data, ...rest } = useOrganizationTree();
  const flat: OrgNode[] = [];
  const walk = (nodes: OrgNode[]) => {
    for (const n of nodes) {
      flat.push(n);
      if (n.children?.length) walk(n.children);
    }
  };
  if (data) walk(data);
  return { ...rest, data: flat };
}

export function useCreateOrganization() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (payload: OrgCreatePayload) =>
      api.post<OrgNode>('/organizations', payload).then((r) => r.data),
    onSuccess: () => qc.invalidateQueries({ queryKey: QK }),
  });
}

export function useUpdateOrganization() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: ({ id, payload }: { id: string; payload: OrgUpdatePayload }) =>
      api.patch<OrgNode>(`/organizations/${id}`, payload).then((r) => r.data),
    onSuccess: () => qc.invalidateQueries({ queryKey: QK }),
  });
}

export function useMoveOrganization() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: ({ id, new_parent_id }: { id: string; new_parent_id: string }) =>
      api
        .post<OrgNode>(`/organizations/${id}/move`, { new_parent_id })
        .then((r) => r.data),
    onSuccess: () => qc.invalidateQueries({ queryKey: QK }),
  });
}

export function useDeleteOrganization() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (id: string) =>
      api.delete(`/organizations/${id}`).then((r) => r.data),
    onSuccess: () => qc.invalidateQueries({ queryKey: QK }),
  });
}
