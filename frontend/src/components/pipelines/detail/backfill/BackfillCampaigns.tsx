import { useState } from 'react';
import { useMutation, useQueryClient } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';
import { Link } from 'react-router-dom';
import { toast } from 'sonner';
import { Hourglass, Loader2, Pause, Play, Square } from 'lucide-react';
import api from '@/lib/api';
import { extractApiError } from '@/lib/apiError';
import { formatRelative } from '@/lib/formatters';
import { Button } from '@/components/ui/button';
import { Card, CardContent } from '@/components/ui/card';
import { ConfirmDialog } from '@/components/ui/confirm-dialog';
import type { Campaign } from './types';
import { timingText } from './BackfillPlanDialog';
import { formatRange } from './format';

const isLive = (c: Campaign) => c.status === 'running' || c.status === 'paused';

/** Reloads in progress: what runs now, what it waits for, pause / stop. */
export function ActiveCampaigns({ pipelineId, campaigns }: { pipelineId: string; campaigns: Campaign[] }) {
  const { t } = useTranslation();
  const qc = useQueryClient();
  const base = `/pipelines/${pipelineId}`;
  const [cancelId, setCancelId] = useState<string | null>(null);
  const action = useMutation({
    mutationFn: async (path: string) => (await api.post(`${base}${path}`)).data,
    onSuccess: () => void qc.invalidateQueries({ queryKey: ['pipelines', pipelineId] }),
    onError: (error) => toast.error(extractApiError(error, t('batchOps.error'))),
  });
  const live = campaigns.filter(isLive);
  if (!live.length) return null;
  const busy = (id: string) =>
    action.isPending && String(action.variables ?? '').startsWith(`/backfills/${id}/`);

  return (
    <Card>
      <CardContent className="space-y-4 pt-5">
        <h3 className="text-sm font-semibold">{t('batchOps.active.title')}</h3>
        {live.map((campaign) => {
          const part = campaign.current_partition;
          const running = campaign.status === 'running';
          return (
            <div key={campaign.id} className="space-y-2">
              <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-sm">
                {running ? (
                  <Loader2 className="h-4 w-4 animate-spin text-primary" />
                ) : (
                  <Pause className="h-4 w-4 text-muted-foreground" />
                )}
                <span className="min-w-0 flex-1 truncate font-medium" title={campaign.name}>
                  {campaign.name}
                </span>
                <span className="tabular-nums text-muted-foreground">
                  {t('batchOps.active.progress', { done: campaign.completed, total: campaign.total })}
                </span>
              </div>
              <progress
                className="h-1.5 w-full accent-primary"
                max={campaign.total}
                value={campaign.completed}
                aria-label={campaign.name}
              />
              {part && (
                <p className="truncate font-mono text-xs text-muted-foreground">
                  {part.sink_table} · {formatRange(part.backfill_from, part.backfill_to)}
                </p>
              )}
              {campaign.wait_reason && (
                <p role="status" className="flex items-center gap-1.5 text-xs text-warning">
                  <Hourglass className="h-3.5 w-3.5 shrink-0" />
                  {t('batchOps.active.waiting', { reason: campaign.wait_reason })}
                  {campaign.waiting_since && (
                    <span className="text-muted-foreground">· {formatRelative(campaign.waiting_since)}</span>
                  )}
                </p>
              )}
              {campaign.error && (
                <p role="alert" className="line-clamp-3 break-words text-xs text-destructive" title={campaign.error}>
                  {campaign.error}
                </p>
              )}
              <div className="flex flex-wrap items-center gap-2">
                {campaign.active_run_id && (
                  <Button variant="outline" size="sm" className="h-7 text-xs" asChild>
                    <Link to={`${base}?tab=runs&runId=${campaign.active_run_id}`}>{t('batchOps.openRun')}</Link>
                  </Button>
                )}
                <Button
                  size="sm"
                  variant="outline"
                  className="h-7 gap-1 text-xs"
                  disabled={busy(campaign.id)}
                  onClick={() => action.mutate(`/backfills/${campaign.id}/${running ? 'pause' : 'resume'}`)}
                >
                  {running ? <Pause className="h-3.5 w-3.5" /> : <Play className="h-3.5 w-3.5" />}
                  {t(running ? 'batchOps.pause' : 'batchOps.resume')}
                </Button>
                <Button
                  size="sm"
                  variant="ghost"
                  className="h-7 gap-1 text-xs text-destructive"
                  disabled={busy(campaign.id)}
                  onClick={() => setCancelId(campaign.id)}
                >
                  <Square className="h-3.5 w-3.5" />
                  {t('batchOps.cancel')}
                </Button>
                <span className="ml-auto text-[11px] text-muted-foreground">{timingText(t, campaign.policy)}</span>
              </div>
            </div>
          );
        })}
        <ConfirmDialog
          open={!!cancelId}
          onOpenChange={(open) => !open && setCancelId(null)}
          title={t('batchOps.cancelTitle')}
          description={t('batchOps.cancelEffect')}
          confirmLabel={t('batchOps.cancel')}
          tone="danger"
          onConfirm={async () => {
            if (!cancelId) return;
            await action.mutateAsync(`/backfills/${cancelId}/cancel`).catch(() => {});
            setCancelId(null);
          }}
        />
      </CardContent>
    </Card>
  );
}

/** Finished and stopped reloads, folded away. */
export function CampaignHistory({ pipelineId, campaigns }: { pipelineId: string; campaigns: Campaign[] }) {
  const { t } = useTranslation();
  const done = campaigns.filter((c) => !isLive(c));
  if (!done.length) return null;
  const base = `/pipelines/${pipelineId}`;
  return (
    <details className="rounded-lg border px-4 py-3 text-sm">
      <summary className="cursor-pointer select-none font-medium">
        {t('batchOps.history.title', { count: done.length })}
      </summary>
      <ul className="mt-3 divide-y">
        {done.map((campaign) => (
          <li key={campaign.id} className="flex flex-wrap items-center gap-x-3 gap-y-1 py-2">
            <span className="min-w-0 flex-1 truncate" title={campaign.name}>{campaign.name}</span>
            <span className={campaign.status === 'completed' ? 'text-success' : 'text-muted-foreground'}>
              {t(`batchOps.campaignState.${campaign.status}`)} · {campaign.completed}/{campaign.total}
            </span>
            <span className="text-xs text-muted-foreground">{formatRelative(campaign.created_at)}</span>
            {campaign.run_ids.length > 0 && (
              <Link
                className="text-xs text-primary underline-offset-4 hover:underline"
                to={`${base}?tab=runs&runId=${campaign.run_ids[campaign.run_ids.length - 1]}`}
              >
                {t('batchOps.history.lastRun')}
              </Link>
            )}
          </li>
        ))}
      </ul>
    </details>
  );
}
