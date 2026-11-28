import { useEffect, useState } from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';
import { toast } from 'sonner';
import api from '@/lib/api';
import { extractApiError } from '@/lib/apiError';
import { Checkbox } from '@/components/ui/checkbox';
import { Input } from '@/components/ui/input';
import { NumericInput } from '@/components/ui/numeric-input';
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
import type { Pipeline } from '@/types/pipeline';
import type { BackfillPolicy, Draft, Plan } from './types';

// Review before anything runs: the parts in order, and when they may start.
// The timing is the campaign's own; the deployment default only pre-fills it.

export default function BackfillPlanDialog({
  pipeline,
  draft,
  defaults,
  onClose,
}: {
  pipeline: Pipeline;
  draft: Draft | null;
  defaults: BackfillPolicy;
  onClose: () => void;
}) {
  const { t } = useTranslation();
  const qc = useQueryClient();
  const base = `/pipelines/${pipeline.id}`;
  const [quiet, setQuiet] = useState(!!defaults.quiet_from);
  const [quietFrom, setQuietFrom] = useState(defaults.quiet_from ?? '00:00');
  const [quietTo, setQuietTo] = useState(defaults.quiet_to ?? '07:30');
  const [yieldMinutes, setYieldMinutes] = useState(defaults.yield_minutes);
  // Start each new draft from the defaults — not on every refetch of them,
  // which would undo what the operator is typing.
  useEffect(() => {
    if (!draft) return;
    setQuiet(!!defaults.quiet_from);
    setQuietFrom(defaults.quiet_from ?? '00:00');
    setQuietTo(defaults.quiet_to ?? '07:30');
    setYieldMinutes(defaults.yield_minutes);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [draft]);
  const payload = draft && {
    name: draft.name,
    expected_version: pipeline.version,
    tables: draft.tables,
  };
  const preview = useQuery<Plan>({
    queryKey: ['pipelines', pipeline.id, 'backfill-preview', payload],
    queryFn: async () => (await api.post(`${base}/backfills/preview`, payload)).data,
    enabled: !!draft,
    retry: false,
  });
  const start = useMutation({
    mutationFn: async () =>
      (
        await api.post(`${base}/backfills`, {
          ...payload,
          policy: {
            quiet_from: quiet ? quietFrom : null,
            quiet_to: quiet ? quietTo : null,
            yield_minutes: yieldMinutes,
          },
        })
      ).data,
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: ['pipelines', pipeline.id] });
      toast.success(t('batchOps.started'));
      onClose();
    },
    onError: (error) => toast.error(extractApiError(error, t('batchOps.error'))),
  });
  const plan = preview.data;
  const validPolicy =
    Number.isInteger(yieldMinutes) && yieldMinutes >= 0 && yieldMinutes <= 720 &&
    (!quiet || (!!quietFrom && !!quietTo));

  return (
    <AlertDialog open={!!draft} onOpenChange={(open) => !open && onClose()}>
      <AlertDialogContent className="max-h-[90dvh] overflow-y-auto sm:max-w-2xl">
        <AlertDialogHeader>
          <AlertDialogTitle>
            {plan ? t('batchOps.reviewPlan', { count: plan.total }) : t('batchOps.preview')}
          </AlertDialogTitle>
          <AlertDialogDescription>{t('batchOps.planEffect')}</AlertDialogDescription>
        </AlertDialogHeader>
        {preview.isLoading && (
          <p role="status" className="text-sm text-muted-foreground">
            {t('common.loading')}
          </p>
        )}
        {preview.isError && (
          <p role="alert" className="text-sm text-destructive">
            {extractApiError(preview.error, t('batchOps.error'))}
          </p>
        )}
        {plan && (
          <ol className="max-h-60 space-y-1 overflow-y-auto text-sm">
            {plan.partitions.map((part, index) => (
              <li key={`${part.table_id}-${index}`} className="break-all rounded border px-2 py-1">
                {index + 1}. {part.source_table} → {part.sink_table}:{' '}
                <span className="font-mono">
                  {part.backfill_from === part.backfill_to
                    ? part.backfill_from
                    : `${part.backfill_from} … ${part.backfill_to}`}
                </span>
              </li>
            ))}
          </ol>
        )}
        <fieldset className="space-y-2 rounded border p-3 text-sm">
          <legend className="px-1 text-xs font-medium">{t('batchOps.policy.title')}</legend>
          <label className="flex items-center gap-2">
            <Checkbox checked={quiet} onCheckedChange={(value) => setQuiet(value === true)} />
            {t('batchOps.policy.quiet')}
          </label>
          {quiet && (
            <div className="flex flex-wrap items-center gap-2 pl-6">
              <Input
                type="time"
                className="w-32"
                aria-label={t('batchOps.policy.quietFrom')}
                value={quietFrom}
                onChange={(e) => setQuietFrom(e.target.value)}
              />
              <span>–</span>
              <Input
                type="time"
                className="w-32"
                aria-label={t('batchOps.policy.quietTo')}
                value={quietTo}
                onChange={(e) => setQuietTo(e.target.value)}
              />
            </div>
          )}
          <label className="flex flex-wrap items-center gap-2">
            {t('batchOps.policy.yield')}
            <NumericInput
              integer
              min={0}
              max={720}
              emptyValue={0}
              className="w-24"
              value={yieldMinutes}
              onValueChange={(v) => setYieldMinutes(v ?? 0)}
            />
            {t('batchOps.policy.minutes')}
          </label>
          <p className="text-xs text-muted-foreground">{t('batchOps.policy.help')}</p>
        </fieldset>
        {pipeline.status !== 'active' && (
          <p className="text-sm text-warning">{t('batchOps.activateFirst')}</p>
        )}
        <AlertDialogFooter>
          <AlertDialogCancel>{t('common.cancel')}</AlertDialogCancel>
          <AlertDialogAction
            disabled={!plan || !validPolicy || start.isPending || pipeline.status !== 'active'}
            onClick={(event) => {
              event.preventDefault();
              start.mutate();
            }}
          >
            {t('batchOps.start')}
          </AlertDialogAction>
        </AlertDialogFooter>
      </AlertDialogContent>
    </AlertDialog>
  );
}
