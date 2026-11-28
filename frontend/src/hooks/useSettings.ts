// Sprint G3 — Settings hooks.
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import api from '@/lib/api';
import type { PublicBranding, SectionOut, TestResult } from '@/types/settings';

const QK = ['settings'] as const;

export function useAllSettings() {
  return useQuery({
    queryKey: [...QK, 'all'],
    queryFn: async () => {
      const { data } = await api.get<Record<string, SectionOut>>('/settings');
      return data;
    },
  });
}

export function useSettingsSection(section: string) {
  return useQuery({
    queryKey: [...QK, section],
    queryFn: async () => {
      const { data } = await api.get<SectionOut>(`/settings/${section}`);
      return data;
    },
  });
}

export function useUpdateSection() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: async ({
      section,
      items,
    }: {
      section: string;
      items: Record<string, unknown>;
    }) => {
      const { data } = await api.patch<SectionOut>(`/settings/${section}`, { items });
      return data;
    },
    onSuccess: (_d, vars) => {
      qc.invalidateQueries({ queryKey: [...QK, vars.section] });
      qc.invalidateQueries({ queryKey: [...QK, 'all'] });
    },
  });
}

// Đợt 2 #5b (2026-05-18): upload logo/favicon → MinIO public bucket. Server
// trả `{ url }`. Caller tự PATCH /settings/branding với URL nhận được —
// 2-step để admin xem preview + có thể hủy trước khi commit.
export function useUploadBrandingAsset(kind: 'logo' | 'favicon') {
  return useMutation({
    mutationFn: async (file: File) => {
      const form = new FormData();
      form.append('file', file);
      const { data } = await api.post<{ url: string }>(
        `/settings/branding/${kind}`,
        form,
        { headers: { 'Content-Type': 'multipart/form-data' } },
      );
      return data;
    },
  });
}

export function useTestEndpoint<TPayload>(
  endpoint: 'smtp' | 'telegram' | 'llm' | 'ldap',
) {
  return useMutation({
    mutationFn: async (payload: TPayload) => {
      const { data } = await api.post<TestResult>(`/settings/test/${endpoint}`, payload);
      return data;
    },
  });
}

export async function fetchPublicBranding(): Promise<PublicBranding> {
  // Use axios directly because public endpoint shouldn't require auth header.
  const r = await fetch('/api/v1/public/branding');
  if (!r.ok) {
    return {
      app_name: 'Data Platform',
      logo_url: null,
      favicon_url: null,
      primary_color: '#0ea5e9',
    };
  }
  return r.json();
}
