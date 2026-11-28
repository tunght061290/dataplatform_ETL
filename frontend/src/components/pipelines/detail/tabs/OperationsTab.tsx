import { useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';
import api from '@/lib/api';
import { extractApiError } from '@/lib/apiError';
import { formatAppDateTime } from '@/lib/formatters';
import { Button } from '@/components/ui/button';
import { Card, CardContent } from '@/components/ui/card';
import type { Pipeline } from '@/types/pipeline';
import BackfillCampaigns from '../backfill/BackfillCampaigns';
import BackfillGaps from '../backfill/BackfillGaps';
import BackfillPlanDialog from '../backfill/BackfillPlanDialog';
import BackfillRangeForm from '../backfill/BackfillRangeForm';
import type { Draft, Operations } from '../backfill/types';

// [2026-10-01] "Nạp lại dữ liệu": the one place to reload data of a batch
// pipeline. It replaces both the per-table "Chạy lại theo watermark" card on
// Tổng quan and the campaign-only "Nạp bù" tab, which did the same thing
// through the same trigger. Across 8 pipelines / 34 incremental tables on the
// Lake no campaign was ever started here: the 225 history reloads of
// 27-29/09 ran from an external script, because campaigns had no quiet window
// and no queue per source, and nothing told which slices were missing. The
// tab also said incremental loads only take values above the last run's —
// true of none of those tables, which each load their own T-N slice.
//
// Order follows the job: find what is missing, reload it (or a range picked
// by hand), follow the campaigns.

export default function OperationsTab({ pipeline }: { pipeline: Pipeline }) {
  const { t } = useTranslation();
  const [draft, setDraft] = useState<Draft | null>(null);
  const query = useQuery<Operations>({
    queryKey: ['pipelines', pipeline.id, 'operations'],
    queryFn: async () => (await api.get(`/pipelines/${pipeline.id}/operations`)).data,
    refetchInterval: 10000,
  });
  if (query.isLoading)
    return (
      <p role="status" className="p-6">
        {t('common.loading')}
      </p>
    );
  if (query.isError || !query.data)
    return (
      <div role="alert" className="space-y-3 rounded-lg border p-6">
        <p>{extractApiError(query.error, t('batchOps.error'))}</p>
        <Button onClick={() => query.refetch()}>{t('common.retry')}</Button>
      </div>
    );
  const { health, campaigns, backfill_defaults: defaults } = query.data;
  return (
    <div className="space-y-4">
      {/* Context, not a control: whether the target is serving good data is
          what an operator weighs before reloading part of it. */}
      <div className="flex flex-wrap items-center gap-x-3 gap-y-1 rounded-lg border bg-muted/30 px-4 py-2.5 text-sm">
        <span
          className={
            health.state === 'ready' ? 'font-medium text-success' : 'font-medium text-warning'
          }
        >
          {t(`batchOps.healthState.${health.state}`)}
        </span>
        <span className="text-muted-foreground">
          {t('batchOps.verifiedInline', {
            done: health.verified_tables,
            total: health.total_tables,
          })}
        </span>
        {health.oldest_success_at && (
          <span className="text-muted-foreground">
            {t('batchOps.oldestInline', { at: formatAppDateTime(health.oldest_success_at) })}
          </span>
        )}
      </div>

      <Card>
        <CardContent className="space-y-4 pt-6">
          <div className="max-w-3xl space-y-1 text-sm text-muted-foreground">
            <p>{t('batchOps.backfillWhy')}</p>
            <p className="text-xs">{t('batchOps.backfillHelp')}</p>
          </div>
          <BackfillGaps pipeline={pipeline} onPlan={setDraft} />
          <BackfillRangeForm pipeline={pipeline} onPlan={setDraft} />
          <BackfillCampaigns pipelineId={pipeline.id} campaigns={campaigns} />
        </CardContent>
      </Card>
      <BackfillPlanDialog
        pipeline={pipeline}
        draft={draft}
        defaults={defaults}
        onClose={() => setDraft(null)}
      />
    </div>
  );
}
