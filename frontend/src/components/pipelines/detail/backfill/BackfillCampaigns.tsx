import { useState } from 'react';
import { useMutation, useQueryClient } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';
import type { TFunction } from 'i18next';
import { Link } from 'react-router-dom';
import { toast } from 'sonner';
import api from '@/lib/api';
import { extractApiError } from '@/lib/apiError';
import { formatAppDateTime } from '@/lib/formatters';
import { Button } from '@/components/ui/button';
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from '@/components/ui/alert-dialog';
import type { BackfillPolicy, Campaign } from './types';

function policyText(t: TFunction, policy: BackfillPolicy) {
  const quiet = policy.quiet_from
    ? t('batchOps.policy.summaryQuiet', { from: policy.quiet_from, to: policy.quiet_to })
    : t('batchOps.policy.summaryAnyTime');
  return `${quiet} · ${t('batchOps.policy.summaryYield', { minutes: policy.yield_minutes })}`;
}

export default function BackfillCampaigns({
  pipelineId,
  campaigns,
}: {
  pipelineId: string;
  campaigns: Campaign[];
}) {
  const { t } = useTranslation();
  const qc = useQueryClient();
  const base = `/pipelines/${pipelineId}`;
  const [cancelId, setCancelId] = useState<string | null>(null);
  const action = useMutation({
    mutationFn: async (path: string) => (await api.post(`${base}${path}`)).data,
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: ['pipelines', pipelineId] });
      toast.success(t('batchOps.saved'));
    },
    onError: (error) => toast.error(extractApiError(error, t('batchOps.error'))),
  });
  if (!campaigns.length) return null;
  return (
    <section aria-labelledby="backfill-campaigns-title" className="space-y-3 border-t pt-4">
      <h3 id="backfill-campaigns-title" className="text-sm font-semibold">
        {t('batchOps.campaigns')}
      </h3>
      {campaigns.map((campaign) => {
        const part = campaign.current_partition;
        const live = ['running', 'paused'].includes(campaign.status);
        return (
          <div key={campaign.id} className="space-y-2 rounded-lg border p-4">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <p className="break-all font-medium">{campaign.name}</p>
              <span className="text-sm">
                {t(`batchOps.campaignState.${campaign.status}`)} · {campaign.completed}/
                {campaign.total}
              </span>
            </div>
            <progress
              className="h-2 w-full accent-primary"
              max={campaign.total}
              value={campaign.completed}
              aria-label={campaign.name}
            />
            {live && part && (
              <p className="break-all text-xs text-muted-foreground">
                {t('batchOps.currentPart', {
                  n: campaign.completed + 1,
                  total: campaign.total,
                  table: part.sink_table,
                  range:
                    part.backfill_from === part.backfill_to
                      ? part.backfill_from
                      : `${part.backfill_from} … ${part.backfill_to}`,
                })}
              </p>
            )}
            {live && (
              <p className="text-xs text-muted-foreground">{policyText(t, campaign.policy)}</p>
            )}
            {campaign.wait_reason && (
              <p role="status" className="text-sm text-warning">
                {t('batchOps.waiting', {
                  reason: campaign.wait_reason,
                  since: campaign.waiting_since ? formatAppDateTime(campaign.waiting_since) : '—',
                })}
              </p>
            )}
            {campaign.error && (
              <p role="alert" className="break-words text-sm text-destructive">
                {campaign.error}
              </p>
            )}
            <div className="flex flex-wrap gap-2">
              {campaign.active_run_id && (
                <Button variant="outline" size="sm" asChild>
                  <Link to={`${base}?tab=runs&runId=${campaign.active_run_id}`}>
                    {t('batchOps.openRun')}
                  </Link>
                </Button>
              )}
              {live && (
                <>
                  <Button
                    size="sm"
                    variant="outline"
                    // Lock this campaign only (the mutation variable is its URL).
                    disabled={action.isPending && String(action.variables ?? '').startsWith(`/backfills/${campaign.id}/`)}
                    onClick={() =>
                      action.mutate(
                        `/backfills/${campaign.id}/${campaign.status === 'running' ? 'pause' : 'resume'}`,
                      )
                    }
                  >
                    {t(campaign.status === 'running' ? 'batchOps.pause' : 'batchOps.resume')}
                  </Button>
                  <Button
                    size="sm"
                    variant="destructive"
                    disabled={action.isPending && String(action.variables ?? '').startsWith(`/backfills/${campaign.id}/`)}
                    onClick={() => setCancelId(campaign.id)}
                  >
                    {t('batchOps.cancel')}
                  </Button>
                </>
              )}
            </div>
            {!!campaign.run_ids.length && (
              <details>
                <summary className="cursor-pointer text-xs">{t('batchOps.campaignRuns')}</summary>
                <div className="mt-2 flex flex-wrap gap-3">
                  {campaign.run_ids.map((rid, index) => (
                    <Link
                      className="text-xs text-primary underline"
                      key={rid}
                      to={`${base}?tab=runs&runId=${rid}`}
                    >
                      {t('batchOps.attempt', { n: index + 1 })}
                    </Link>
                  ))}
                </div>
              </details>
            )}
          </div>
        );
      })}
      <AlertDialog open={!!cancelId} onOpenChange={(open) => !open && setCancelId(null)}>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>{t('batchOps.cancel')}</AlertDialogTitle>
            <AlertDialogDescription>{t('batchOps.cancelEffect')}</AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>{t('common.cancel')}</AlertDialogCancel>
            <AlertDialogAction
              disabled={action.isPending}
              onClick={(event) => {
                event.preventDefault();
                void action
                  .mutateAsync(`/backfills/${cancelId}/cancel`)
                  .then(() => setCancelId(null))
                  .catch(() => {});
              }}
            >
              {t('batchOps.cancel')}
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </section>
  );
}
