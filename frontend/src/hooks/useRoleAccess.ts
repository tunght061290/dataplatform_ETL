import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import api from '@/lib/api';
import type { AxiosError } from 'axios';

export type AppModule =
  | 'dashboard'
  | 'connections'
  | 'pipelines'
  | 'workspace'
  | 'monitoring'
  | 'settings';

export interface RoleDefinition {
  key: string;
  label: string;
  is_builtin?: boolean;
  base_role?: string | null;
}

export interface CustomRole {
  key: string;
  label: string;
  description: string | null;
  base_role: string;
  modules: AppModule[];
}

export interface CustomRolePayload {
  key: string;
  label: string;
  description?: string;
  base_role: string;
  modules: AppModule[];
}

export interface ModuleDefinition {
  key: AppModule;
  label_vi: string;
  label_en: string;
  route: string;
  compatible_roles: string[];
  required?: boolean;
}

export interface RoleAccessConfig {
  roles: RoleDefinition[];
  modules: ModuleDefinition[];
  matrix: Record<string, AppModule[]>;
  defaults: Record<string, AppModule[]>;
  // Optional: a server predating custom roles omits them, and the tab must
  // still render rather than going blank.
  custom_roles?: CustomRole[];
  inheritable_roles?: RoleDefinition[];
}

const ADMIN_QK = ['role-access'] as const;
const ME_QK = ['role-access', 'me'] as const;

export function myModuleAccessQueryKey(userId: string) {
  return [...ME_QK, userId] as const;
}

export function useMyModuleAccess(userId: string | undefined, enabled = true) {
  return useQuery({
    // Never share effective access between sequential logins in one browser.
    queryKey: myModuleAccessQueryKey(userId ?? 'anonymous'),
    queryFn: async () => {
      const { data } = await api.get<{ modules: AppModule[] }>('/role-access/me');
      return data.modules;
    },
    enabled: enabled && Boolean(userId),
    staleTime: 0,
    refetchOnMount: 'always',
    retry: (failureCount, error) => {
      // During rolling deploy an old API worker may answer 404. Retrying the
      // same worker only leaves the route on a full-screen spinner; fail fast
      // so ProtectedRoute can use its legacy role fallback.
      const status = (error as AxiosError | undefined)?.response?.status;
      return status !== 404 && failureCount < 1;
    },
  });
}

export function useRoleAccessConfig(enabled = true) {
  return useQuery({
    queryKey: ADMIN_QK,
    queryFn: async () => {
      const { data } = await api.get<RoleAccessConfig>('/role-access');
      return data;
    },
    enabled,
    staleTime: 30_000,
  });
}

export function useUpdateRoleAccess() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: async (matrix: Record<string, AppModule[]>) => {
      const { data } = await api.put<RoleAccessConfig>('/role-access', { matrix });
      return data;
    },
    onSuccess: (data) => {
      qc.setQueryData(ADMIN_QK, data);
      // Every signed-in browser refetches its own effective union. This tab's
      // current admin is updated immediately; other users refresh within the
      // normal visibility/refetch lifecycle.
      void qc.invalidateQueries({ queryKey: ME_QK });
    },
  });
}

function invalidateRoles(qc: ReturnType<typeof useQueryClient>) {
  void qc.invalidateQueries({ queryKey: ADMIN_QK });
  void qc.invalidateQueries({ queryKey: ME_QK });
}

export function useCreateCustomRole() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: async (payload: CustomRolePayload) => {
      const { data } = await api.post<CustomRole>('/role-access/custom-roles', payload);
      return data;
    },
    onSuccess: () => invalidateRoles(qc),
  });
}

export function useUpdateCustomRole() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: async ({ key, ...payload }: CustomRolePayload) => {
      const { data } = await api.put<CustomRole>(
        `/role-access/custom-roles/${key}`,
        payload,
      );
      return data;
    },
    onSuccess: () => invalidateRoles(qc),
  });
}

export function useDeleteCustomRole() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: async (key: string) => {
      await api.delete(`/role-access/custom-roles/${key}`);
    },
    onSuccess: () => invalidateRoles(qc),
  });
}

/**
 * Module that owns a route — the same keys the Sidebar hides by. Used to block
 * a typed/bookmarked URL for a module the admin switched off for the role
 * (the Sidebar hid the item, but the page still opened).
 */
const MODULE_PREFIXES: Array<[string, AppModule]> = [
  ['/connections', 'connections'],
  ['/pipelines', 'pipelines'],
  ['/workspace', 'workspace'],
  ['/monitoring', 'monitoring'],
  ['/settings', 'settings'],
];

export function moduleForPath(pathname: string): AppModule | null {
  if (pathname === '/' || pathname === '') return 'dashboard';
  for (const [prefix, mod] of MODULE_PREFIXES) {
    if (pathname === prefix || pathname.startsWith(`${prefix}/`)) return mod;
  }
  return null;
}
