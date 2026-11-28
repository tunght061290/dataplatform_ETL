/**
 * RetryFailedButton — Proposal 002 (partial-retry).
 *
 * Renders a "Retry N failed tables" CTA on a terminal pipeline run.
 * Visible only when:
 *   - Current user has admin or de role (same RBAC as /trigger).
 *   - Run is in a terminal state where retry makes sense:
 *     'failed' | 'partial_success' | 'canceled'.
 *   - Run has ≥1 failed/skipped table (failedCount > 0).
 *
 * On click → AlertDialog confirms the subset → POST
 * /pipelines/{id}/runs/{runId}/retry-failed-tables → toast + navigate
 * to the newly-created run page. Matches the dbt retry UX: the system
 * remembers which tables failed; the operator clicks one button.
 */
import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useNavigate } from 'react-router-dom';
import { Loader2, RotateCcw } from 'lucide-react';
import { toast } from 'sonner';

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
import { Button } from '@/components/ui/button';
import {
  Tooltip,
  TooltipContent,
  TooltipTrigger,
} from '@/components/ui/tooltip';
import {
  useRetryFailedTables,
  useRunSubRunsSummary,
} from '@/hooks/usePipelines';
import { toastApiError } from '@/lib/apiError';
import { useAuthStore } from '@/stores/authStore';
import type { RunStatus } from '@/types/pipeline';
import { hasRole } from '@/lib/roles';

interface Props {
  pipelineId: string;
  runId: string;
  runNumber: number;
  runStatus: RunStatus;
  failedCount: number;
  // Optional: names of failed tables for the confirm dialog body. Caller
  // passes the slice it has from the summary (≤10) — we render a "+ N more"
  // tail when truncated. Empty array = render the count only.
  failedTableSamples?: string[];
  // [UX audit 2026-05-28] compact='icon' renders just a small RotateCcw
  // icon with a tooltip — for inline placement inside a table row where
  // the full button label would crowd the layout. Default 'button' renders
  // the labeled CTA used inside SubRunsSummaryRow.
  compact?: 'icon' | 'button';
  // [UX audit] Called BEFORE the AlertDialog opens. Lets the parent row
  // suppress its row-click handler so the dialog doesn't toggle row select.
  onBeforeOpen?: () => void;
}

const RETRYABLE_STATUSES: RunStatus[] = [
  'failed',
  'partial_success',
  'canceled',
];

export default function RetryFailedButton({
  pipelineId,
  runId,
  runNumber,
  runStatus,
  failedCount,
  failedTableSamples = [],
  compact = 'button',
  onBeforeOpen,
}: Props) {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const user = useAuthStore((s) => s.user);
  const [open, setOpen] = useState(false);
  const mutation = useRetryFailedTables();

  // RBAC gate at render time. Server enforces the same gate (require_roles)
  // so this is purely UX — hide the button when the user can't use it.
  const allowed =
    hasRole(user, 'admin', 'de');
  const eligible = RETRYABLE_STATUSES.includes(runStatus) && failedCount > 0;

  // [UX audit 2026-05-28] When the dialog is opened from the COMPACT (icon)
  // variant — i.e. directly from a run row — the caller doesn't have the
  // failed-table sample list yet (that data normally only lands inside the
  // expanded sub-runs summary). Lazy-fetch when the dialog opens so the
  // confirm copy shows "Sẽ chạy lại: branches, customers, ..." instead of
  // just a count. `enabled` gates the query on dialog open, so we don't
  // hammer the API on every page render.
  const needsLazyFetch =
    open && compact === 'icon' && failedTableSamples.length === 0;
  const summaryQ = useRunSubRunsSummary(pipelineId, runId, needsLazyFetch);
  const effectiveSamples =
    failedTableSamples.length > 0
      ? failedTableSamples
      : (summaryQ.data?.top_failures ?? []).map(
          (f) =>
            (f.source_schema ? f.source_schema + '.' : '') + f.source_table,
        );

  if (!allowed || !eligible) return null;

  const handleConfirm = async () => {
    try {
      const newRun = await mutation.mutateAsync({ pipelineId, runId });
      // Close BEFORE navigate so the dialog doesn't flash unmounted state
      // mid-animation on the destination page.
      setOpen(false);
      toast.success(
        t('pipelines.retryFailed.toastSuccess', {
          count: failedCount,
          runNumber: newRun.run_number,
        }),
      );
      // Deep-link to the new run via search param. PipelineDetailPage reads
      // `?runId=` and selects that row on mount/change so the operator lands
      // directly on the new retry's logs panel. Matches dbt retry + Dagster
      // "from failure" UX expectations.
      navigate(`/pipelines/${pipelineId}?runId=${newRun.id}`);
    } catch (err) {
      // 429 (rate limit), 403 (lost permission mid-flight), 409/422 (parent
      // mutated to a non-retryable state between render + click) all funnel
      // through the same toast — the apiError helper unwraps the Vietnamese
      // message from the server envelope.
      toastApiError(err, t('pipelines.retryFailed.toastErrorPrefix'));
    }
  };

  const handleOpenClick = (e: React.MouseEvent) => {
    e.stopPropagation();
    onBeforeOpen?.();
    setOpen(true);
  };

  const triggerElement =
    compact === 'icon' ? (
      <Tooltip>
        <TooltipTrigger asChild>
          <Button
            type="button"
            size="icon"
            variant="ghost"
            className="h-7 w-7 text-warning hover:bg-warning/10 hover:text-warning"
            onClick={handleOpenClick}
            aria-label={t('pipelines.retryFailed.button', {
              count: failedCount,
            })}
          >
            <RotateCcw className="h-3.5 w-3.5" />
          </Button>
        </TooltipTrigger>
        <TooltipContent side="top">
          {t('pipelines.retryFailed.button', { count: failedCount })}
        </TooltipContent>
      </Tooltip>
    ) : (
      <Button
        type="button"
        size="sm"
        variant="outline"
        className="gap-1.5 border-warning/40 hover:bg-warning/10"
        onClick={handleOpenClick}
      >
        <RotateCcw className="h-3.5 w-3.5" />
        {t('pipelines.retryFailed.button', { count: failedCount })}
      </Button>
    );

  return (
    <>
      {triggerElement}

      <AlertDialog open={open} onOpenChange={setOpen}>
        {/* stopPropagation: Radix portals the content to <body>, but React
            still bubbles SYNTHETIC events through the React tree — so a click
            on Cancel/confirm would bubble up to the enclosing <TableRow
            onClick={onSelect}> and select the run (URL gained ?runId on
            Cancel). Stop it at the dialog boundary. [2026-05-29] */}
        <AlertDialogContent onClick={(e) => e.stopPropagation()}>
          <AlertDialogHeader>
            <AlertDialogTitle>
              {t('pipelines.retryFailed.confirmTitle', { runNumber })}
            </AlertDialogTitle>
            <AlertDialogDescription asChild>
              <div className="space-y-2">
                <p>
                  {t('pipelines.retryFailed.confirmBody', {
                    count: failedCount,
                  })}
                </p>
                {summaryQ.isLoading && needsLazyFetch && (
                  <div className="text-xs text-muted-foreground italic">
                    {t('pipelines.retryFailed.loadingSamples')}
                  </div>
                )}
                {effectiveSamples.length > 0 && (
                  <ul className="font-mono text-xs space-y-0.5 max-h-32 overflow-y-auto pr-1 rounded border border-border bg-muted/40 p-2">
                    {effectiveSamples.map((name) => (
                      <li key={name} className="truncate">
                        • {name}
                      </li>
                    ))}
                    {failedCount > effectiveSamples.length && (
                      <li className="text-muted-foreground italic">
                        {t('pipelines.retryFailed.confirmMore', {
                          extra: failedCount - effectiveSamples.length,
                        })}
                      </li>
                    )}
                  </ul>
                )}
              </div>
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel disabled={mutation.isPending}>
              {t('common.cancel')}
            </AlertDialogCancel>
            <AlertDialogAction
              onClick={(e) => {
                e.preventDefault();
                void handleConfirm();
              }}
              disabled={mutation.isPending}
              className="bg-warning hover:bg-warning/90"
            >
              {mutation.isPending && (
                <Loader2 className="mr-1.5 h-3.5 w-3.5 animate-spin" />
              )}
              {t('pipelines.retryFailed.confirmAction', {
                count: failedCount,
              })}
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </>
  );
}
