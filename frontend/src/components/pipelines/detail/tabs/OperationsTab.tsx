import { useMemo, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';
import { AlertTriangle, CheckCircle2, Clock } from 'lucide-react';
import api from '@/lib/api';
import { extractApiError } from '@/lib/apiError';
import { formatRelative } from '@/lib/formatters';
import { usePipelineWatermarkCurrent } from '@/hooks/usePipelines';
import { Button } from '@/components/ui/button';
import type { Pipeline } from '@/types/pipeline';
import { ActiveCampaigns, CampaignHistory } from '../backfill/BackfillCampaigns';
import BackfillGaps from '../backfill/BackfillGaps';
import BackfillPlanDialog from '../backfill/BackfillPlanDialog';
import BackfillRangeDialog, { incrementalTables } from '../backfill/BackfillRangeDialog';
import { isSliced } from '../backfill/format';
import type { Draft, Operations } from '../backfill/types';

// "Nạp lại dữ liệu", top to bottom in the order an operator needs it:
// is the data whole (status line) → anything to rescue now (recovery) →
// what is reloading right now → which days/months are missing (and any
// other range) → past reloads, folded away. Every reload goes through one
// review dialog; nothing here asks for a campaign name.

export default function OperationsTab({ pipeline }: { pipeline: Pipeline }) {
  const { t } = useTranslation();
  const [draft, setDraft] = useState<Draft | null>(null);
  const [rangeOpen, setRangeOpen] = useState<{ preselect: string[] } | null>(null);
  const query = useQuery<Operations>({
    queryKey: ['pipelines', pipeline.id, 'operations'],
    queryFn: async () => (await api.get(`/pipelines/${pipeline.id}/operations`)).data,
    refetchInterval: 10000,
  });
  const cursorTables = useMemo(() => incrementalTables(pipeline), [pipeline]);
  const current = usePipelineWatermarkCurrent(pipeline.id, cursorTables.length > 0);
  const recovery = (current.data ?? []).filter((row) => row.recovery_required);

  if (query.isLoading)
    return <p role="status" className="p-6">{t('common.loading')}</p>;
  if (query.isError || !query.data)
    return (
      <div role="alert" className="space-y-3 rounded-lg border p-6">
        <p>{extractApiError(query.error, t('batchOps.error'))}</p>
        <Button onClick={() => query.refetch()}>{t('common.retry')}</Button>
      </div>
    );
  const { health, campaigns, backfill_defaults: defaults } = query.data;

  // A target dropped while its checkpoint survived: a normal run would carry
  // on past the checkpoint and never reload the history. One click prepares
  // the range the server suggests; a sliced table is picked by hand instead.
  const startRecovery = () => {
    const byName = new Map(cursorTables.map((tb) => [tb.sink_table, tb]));
    const prepared = recovery.flatMap((row) => {
      const table = byName.get(row.sink_table);
      return table && !isSliced(table) && row.suggested_backfill_from
        ? [{
            table_id: table.id,
            backfill_from: row.suggested_backfill_from,
            backfill_to: row.suggested_backfill_to ?? row.suggested_backfill_from,
            partition_by: 'range' as const,
          }]
        : [];
    });
    if (prepared.length === recovery.length && prepared.length > 0) {
      setDraft({ name: t('batchOps.recovery.name'), tables: prepared });
    } else {
      setRangeOpen({
        preselect: recovery.flatMap((row) => byName.get(row.sink_table)?.id ?? []),
      });
    }
  };

  const healthy = health.state === 'ready';
  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center gap-x-4 gap-y-1 rounded-lg border bg-muted/30 px-4 py-2.5 text-sm">
        <span className={`flex items-center gap-1.5 font-medium ${healthy ? 'text-success' : 'text-warning'}`}>
          {healthy ? <CheckCircle2 className="h-4 w-4" /> : <AlertTriangle className="h-4 w-4" />}
          {t(`batchOps.healthState.${health.state}`)}
        </span>
        <span className="text-muted-foreground">
          {t('batchOps.verifiedInline', { done: health.verified_tables, total: health.total_tables })}
        </span>
        {health.oldest_success_at && (
          <span className="flex items-center gap-1 text-muted-foreground">
            <Clock className="h-3.5 w-3.5" />
            {t('batchOps.oldestInline', { at: formatRelative(health.oldest_success_at) })}
          </span>
        )}
      </div>

      {recovery.length > 0 && (
        <div role="alert" className="flex flex-wrap items-center gap-3 rounded-lg border border-destructive/40 bg-destructive/10 px-4 py-3 text-sm">
          <AlertTriangle className="h-4 w-4 shrink-0 text-destructive" />
          <div className="min-w-0 flex-1">
            <p className="font-medium text-destructive">{t('batchOps.recovery.title', { count: recovery.length })}</p>
            <p className="truncate font-mono text-xs text-muted-foreground" title={recovery.map((r) => r.sink_table).join(', ')}>
              {recovery.map((r) => r.sink_table).join(', ')}
            </p>
          </div>
          <Button size="sm" variant="destructive" onClick={startRecovery}>
            {t('batchOps.recovery.action')}
          </Button>
        </div>
      )}

      <ActiveCampaigns pipelineId={pipeline.id} campaigns={campaigns} />

      <BackfillGaps
        pipeline={pipeline}
        onPlan={setDraft}
        onRange={() => setRangeOpen({ preselect: [] })}
      />

      <CampaignHistory pipelineId={pipeline.id} campaigns={campaigns} />

      <BackfillRangeDialog
        pipeline={pipeline}
        open={rangeOpen !== null}
        preselect={rangeOpen?.preselect}
        onClose={() => setRangeOpen(null)}
        onPlan={(d) => {
          setRangeOpen(null);
          setDraft(d);
        }}
      />
      <BackfillPlanDialog pipeline={pipeline} draft={draft} defaults={defaults} onClose={() => setDraft(null)} />
    </div>
  );
}
