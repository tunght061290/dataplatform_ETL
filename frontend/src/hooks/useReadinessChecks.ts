// Phase M1a Source Readiness — React Query hooks for pipeline_readiness_checks.
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import api from '@/lib/api';
import type {
  ReadinessCheck,
  ReadinessCheckCreate,
  ReadinessCheckUpdate,
} from '@/types/pipeline';

const QK = (pipelineId: string) => ['readiness-checks', pipelineId] as const;

export function useReadinessChecks(pipelineId: string | undefined, enabled = true) {
  return useQuery({
    queryKey: QK(pipelineId ?? ''),
    queryFn: async () => {
      const { data } = await api.get<{ items: ReadinessCheck[] }>(
        `/pipelines/${pipelineId}/readiness-checks`,
      );
      return data.items;
    },
    enabled: enabled && !!pipelineId,
    staleTime: 30_000,
  });
}

export function useCreateReadinessCheck(pipelineId: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: async (payload: ReadinessCheckCreate) => {
      const { data } = await api.post<ReadinessCheck>(
        `/pipelines/${pipelineId}/readiness-checks`,
        payload,
      );
      return data;
    },
    onSuccess: () => qc.invalidateQueries({ queryKey: QK(pipelineId) }),
  });
}

export function useUpdateReadinessCheck(pipelineId: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: async (args: { checkId: string; payload: ReadinessCheckUpdate }) => {
      const { data } = await api.patch<ReadinessCheck>(
        `/pipelines/${pipelineId}/readiness-checks/${args.checkId}`,
        args.payload,
      );
      return data;
    },
    onSuccess: () => qc.invalidateQueries({ queryKey: QK(pipelineId) }),
  });
}

export function useDeleteReadinessCheck(pipelineId: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: async (checkId: string) => {
      await api.delete(`/pipelines/${pipelineId}/readiness-checks/${checkId}`);
    },
    onSuccess: () => qc.invalidateQueries({ queryKey: QK(pipelineId) }),
  });
}

export interface ValidateSqlResult {
  ok: boolean;
  error?: string | null;
  /** SQL with its variables resolved for a run started now (templated SQL only). */
  rendered?: string | null;
}

export function useValidateReadinessSql(pipelineId: string) {
  return useMutation({
    mutationFn: async (body: { sql: string; pipeline_table_id?: string | null }) => {
      const { data } = await api.post<ValidateSqlResult>(
        `/pipelines/${pipelineId}/readiness-checks/validate-sql`,
        body,
      );
      return data;
    },
  });
}
