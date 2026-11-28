// Per-table reconciliation rules (migration 061).
// CRUD + dry-run /test endpoint. Lives in its own hook file so the
// ReconciliationTab doesn't drag in all of usePipelines.ts.
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';

import api from '@/lib/api';
import type {
  ReconRule,
  ReconRuleCreatePayload,
  ReconRuleListResponse,
  ReconRuleTestResult,
  ReconRuleUpdatePayload,
} from '@/types/pipeline';

// Centralized so all mutations invalidate the exact same prefix as the list.
const rulesKey = (pipelineId: string | undefined) =>
  ['pipelines', pipelineId, 'recon-rules'] as const;

export function useReconRules(
  pipelineId: string | undefined,
  enabled = true,
) {
  return useQuery({
    queryKey: rulesKey(pipelineId),
    enabled: !!pipelineId && enabled,
    queryFn: async () => {
      const { data } = await api.get<ReconRuleListResponse>(
        `/pipelines/${pipelineId}/recon-rules`,
      );
      return data;
    },
    staleTime: 30_000,
  });
}

export function useCreateReconRule(pipelineId: string | undefined) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: async (payload: ReconRuleCreatePayload) => {
      const { data } = await api.post<ReconRule>(
        `/pipelines/${pipelineId}/recon-rules`,
        payload,
      );
      return data;
    },
    onSuccess: () => qc.invalidateQueries({ queryKey: rulesKey(pipelineId) }),
  });
}

export function useUpdateReconRule(pipelineId: string | undefined) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: async (args: {
      ruleId: string;
      payload: ReconRuleUpdatePayload;
    }) => {
      const { data } = await api.patch<ReconRule>(
        `/pipelines/${pipelineId}/recon-rules/${args.ruleId}`,
        args.payload,
      );
      return data;
    },
    onSuccess: () => qc.invalidateQueries({ queryKey: rulesKey(pipelineId) }),
  });
}

export function useDeleteReconRule(pipelineId: string | undefined) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: async (ruleId: string) => {
      await api.delete(`/pipelines/${pipelineId}/recon-rules/${ruleId}`);
    },
    onSuccess: () => qc.invalidateQueries({ queryKey: rulesKey(pipelineId) }),
  });
}

// Dry-run: returns rendered SQL + counts without writing to reconciliation_log.
// Caller renders the inline result next to the row. No cache — every press is
// a fresh request (operator may want to re-test after fixing data).
export function useTestReconRule(pipelineId: string | undefined) {
  return useMutation({
    mutationFn: async (args: { ruleId: string; ngay?: string }) => {
      const { data } = await api.post<ReconRuleTestResult>(
        `/pipelines/${pipelineId}/recon-rules/${args.ruleId}/test`,
        { ngay: args.ngay ?? null },
      );
      return data;
    },
  });
}
