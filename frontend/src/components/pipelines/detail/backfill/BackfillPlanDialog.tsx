import { useEffect, useState } from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';
import type { TFunction } from 'i18next';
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
import { formatRange } from './format';

// Review before anything runs: the parts in order, then one line saying when
// they may run. The timing stays the deployment default unless changed here,
// and only a changed timing is sent.

export function timingText(t: TFunction, policy: BackfillPolicy) {
  const window = policy.quiet_from
    ? t('batchOps.policy.summaryQuiet', { from: policy.quiet_from, to: policy.quiet_to })
    : t('batchOps.policy.summaryAnyTime');
  return policy.yield_minutes
    ? `${window} · ${t('batchOps.policy.summaryYield', { minutes: policy.yield_minutes })}`
    : window;
}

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
  const [editing, setEditing] = useState(false);
  const [quiet, setQuiet] = useState(!!defaults.quiet_from);
  const [quietFrom, setQuietFrom] = useState(defaults.quiet_from ?? '00:00');
  const [quietTo, setQuietTo] = useState(defaults.quiet_to ?? '07:30');
  const [yieldMinutes, setYieldMinutes] = useState(defaults.yield_minutes);
  // Every new draft starts from the defaults — not every refetch of them,
  // which would undo what is being typed.
  useEffect(() => {
    if (!draft) return;
    setEditing(false);
    setQuiet(!!defaults.quiet_from);
    setQuietFrom(defaults.quiet_from ?? '00:00');
    setQuietTo(defaults.quiet_to ?? '07:30');
    setYieldMinutes(defaults.yield_minutes);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [draft]);

  const payload = draft && { name: draft.name, expected_version: pipeline.version, tables: draft.tables };
  const preview = useQuery<Plan>({
    queryKey: ['pipelines', pipeline.id, 'backfill-preview', payload],
    queryFn: async () => (await api.post(`${base}/backfills/preview`, payload)).data,
    enabled: !!draft,
    retry: false,
  });
  const policy: BackfillPolicy = {
    quiet_from: quiet ? quietFrom : null,
    quiet_to: quiet ? quietTo : null,
    yield_minutes: yieldMinutes,
  };
  const start = useMutation({
    mutationFn: async () =>
      (await api.post(`${base}/backfills`, { ...payload, ...(editing ? { policy } : {}) })).data,
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: ['pipelines', pipeline.id] });
      toast.success(t('batchOps.started'));
      onClose();
    },
    onError: (error) => toast.error(extractApiError(error, t('batchOps.error'))),
  });
  const plan = preview.data;
  const validPolicy =
    !editing ||
    (Number.isInteger(yieldMinutes) && yieldMinutes >= 0 && yieldMinutes <= 720 &&
      (!quiet || (!!quietFrom && !!quietTo)));

  return (
    <AlertDialog open={!!draft} onOpenChange={(open) => !open && onClose()}>
      <AlertDialogContent className="max-h-[90dvh] grid-cols-[minmax(0,1fr)] overflow-y-auto sm:max-w-xl">
        <AlertDialogHeader>
          <AlertDialogTitle>
            {plan ? t('batchOps.plan.title', { count: plan.total }) : t('batchOps.plan.loading')}
          </AlertDialogTitle>
          <AlertDialogDescription>{t('batchOps.plan.effect')}</AlertDialogDescription>
        </AlertDialogHeader>
        {preview.isLoading && (
          <p role="status" className="text-sm text-muted-foreground">{t('common.loading')}</p>
        )}
        {preview.isError && (
          <p role="alert" className="text-sm text-destructive">
            {extractApiError(preview.error, t('batchOps.error'))}
          </p>
        )}
        {plan && (
          <ol className="max-h-56 space-y-0.5 overflow-y-auto rounded border bg-muted/40 p-2 font-mono text-xs">
            {plan.partitions.map((part, index) => (
              <li key={`${part.table_id}-${index}`} className="flex gap-2">
                <span className="w-6 shrink-0 text-right text-muted-foreground">{index + 1}</span>
                <span className="min-w-0 flex-1 truncate" title={part.sink_table}>{part.sink_table}</span>
                <span className="shrink-0">{formatRange(part.backfill_from, part.backfill_to)}</span>
              </li>
            ))}
          </ol>
        )}
        <div className="space-y-2 text-sm">
          <div className="flex flex-wrap items-center gap-2 text-muted-foreground">
            <span>{t('batchOps.plan.timing')}:</span>
            <span className="text-foreground">{timingText(t, editing ? policy : plan?.policy ?? defaults)}</span>
            {!editing && (
              <button
                type="button"
                className="text-primary underline-offset-4 hover:underline"
                onClick={() => setEditing(true)}
              >
                {t('batchOps.plan.change')}
              </button>
            )}
          </div>
          {editing && (
            <div className="space-y-2 rounded border p-3">
              <label className="flex flex-wrap items-center gap-2">
                <Checkbox checked={quiet} onCheckedChange={(v) => setQuiet(v === true)} />
                {t('batchOps.policy.quiet')}
                {quiet && (
                  <>
                    <Input type="time" className="h-8 w-28" aria-label={t('batchOps.policy.quietFrom')}
                      value={quietFrom} onChange={(e) => setQuietFrom(e.target.value)} />
                    –
                    <Input type="time" className="h-8 w-28" aria-label={t('batchOps.policy.quietTo')}
                      value={quietTo} onChange={(e) => setQuietTo(e.target.value)} />
                  </>
                )}
              </label>
              <label className="flex flex-wrap items-center gap-2">
                {t('batchOps.policy.yield')}
                <NumericInput integer min={0} max={720} emptyValue={0} className="h-8 w-20"
                  value={yieldMinutes} onValueChange={(v) => setYieldMinutes(v ?? 0)} />
                {t('batchOps.policy.minutes')}
              </label>
            </div>
          )}
        </div>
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
