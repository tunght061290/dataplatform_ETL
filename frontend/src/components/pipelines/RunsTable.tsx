import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { AlertTriangle, ChevronDown, ChevronRight, Loader2, RotateCcw, SearchX, StopCircle } from 'lucide-react';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { CopyButton } from '@/components/ui/copy-button';
import { rowActionProps } from '@/lib/rowLink';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import {
  Tooltip,
  TooltipContent,
  TooltipProvider,
  TooltipTrigger,
} from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { useRunSubRunsSummary } from '@/hooks/usePipelines';
import type { PipelineRun, PipelineTableRun, RunStatus } from '@/types/pipeline';
import RetryFailedButton from '@/components/pipelines/RetryFailedButton';
import { formatAppDateTime } from '@/lib/formatters';

// Item 6: highlight đỏ khi rows_written < rows_read sau khi run đã kết thúc.
// "Running" có thể read trước write nên rows_written < rows_read là bình
// thường — chỉ alert ở terminal states (không gồm canceled vì user chủ động dừng).
const TERMINAL_FOR_LOSS_CHECK: RunStatus[] = ['success', 'failed', 'partial_success'];

function isDataLoss(r: PipelineRun): boolean {
  return (
    TERMINAL_FOR_LOSS_CHECK.includes(r.status) &&
    r.rows_read > 0 &&
    r.rows_written < r.rows_read
  );
}

function StatusPill({ status }: { status: RunStatus }) {
  const { t } = useTranslation();
  if (status === 'success')
    return (
      <Badge className="bg-success text-white hover:bg-success/90">
        {t('pipelines.runStatus.success')}
      </Badge>
    );
  if (status === 'partial_success')
    return (
      <Badge variant="warning" className="gap-1">
        <AlertTriangle className="h-3 w-3" />
        {t('pipelines.runStatus.partial_success')}
      </Badge>
    );
  if (status === 'failed')
    return <Badge variant="destructive">{t('pipelines.runStatus.failed')}</Badge>;
  if (status === 'running')
    return <Badge className="bg-primary text-white">{t('pipelines.runStatus.running')}</Badge>;
  if (status === 'canceling')
    return (
      <Badge variant="warning" className="gap-1 animate-pulse">
        <StopCircle className="h-3 w-3" />
        {t('pipelines.runStatus.canceling')}
      </Badge>
    );
  if (status === 'canceled')
    return <Badge variant="outline">{t('pipelines.runStatus.canceled')}</Badge>;
  // Waiting states used to fall through to "pending", hiding WHY nothing ran.
  if (status === 'queued')
    return <Badge variant="secondary">{t('pipelines.runStatus.queued', 'Đang xếp hàng')}</Badge>;
  if (status === 'waiting_source')
    return <Badge variant="warning" className="animate-pulse">{t('pipelines.runStatus.waiting_source', 'Chờ nguồn sẵn sàng')}</Badge>;
  return <Badge variant="secondary">{t('pipelines.runStatus.pending')}</Badge>;
}

function fmtDuration(s: number | null) {
  if (s == null) return '—';
  if (s < 60) return `${s}s`;
  const m = Math.floor(s / 60);
  const r = s % 60;
  return `${m}m ${r}s`;
}

function fmtTime(t: string | null) {
  if (!t) return '—';
  try {
    return formatAppDateTime(t);
  } catch {
    return t;
  }
}

interface Props {
  pipelineId: string;
  runs: PipelineRun[];
  selectedRunId: string | null;
  onSelect: (id: string) => void;
  // Phase 3.8 (D-053 Amendment): chỉ render top N runs cho widget "Recent runs"
  // trên Tab Overview. Không truyền hoặc 0 → render đầy đủ như cũ.
  limit?: number;
  // When the empty result is caused by an active client-side filter (e.g. the
  // status dropdown in RunsTab), the parent passes these so we show a
  // "no matching results" + clear action instead of the misleading
  // "no runs yet" message.
  hasActiveFilter?: boolean;
  onClearFilter?: () => void;
}

export default function RunsTable({ pipelineId, runs, selectedRunId, onSelect, limit, hasActiveFilter, onClearFilter }: Props) {
  const { t } = useTranslation();
  // [D-028 / scale fix] Tập run đang được expand. Chỉ run nằm trong set này
  // mới fetch summary — KHÔNG eager-load N×M sub-runs ở list endpoint nữa.
  const [expanded, setExpanded] = useState<Set<string>>(new Set());
  const toggle = (id: string) =>
    setExpanded((s) => {
      const next = new Set(s);
      if (next.has(id)) next.delete(id);
      else next.add(id);
      return next;
    });

  // Apply limit BEFORE checking empty — limit=0 / undefined means "all".
  const visibleRuns = limit && limit > 0 ? runs.slice(0, limit) : runs;

  if (visibleRuns.length === 0) {
    if (hasActiveFilter) {
      return (
        <div className="flex flex-col items-center gap-2 py-6 text-center text-sm text-muted-foreground">
          <SearchX className="h-8 w-8 text-muted-foreground/60" />
          <div className="font-medium text-foreground">{t('common.noMatchTitle')}</div>
          <div className="text-xs">{t('common.noMatchHint')}</div>
          {onClearFilter && (
            <Button size="sm" variant="outline" onClick={onClearFilter}>
              {t('common.clearFilters')}
            </Button>
          )}
        </div>
      );
    }
    return (
      <div className="text-center text-sm text-muted-foreground py-6">{t('pipelines.runsEmpty')}</div>
    );
  }
  return (
    <Table>
      <TableHeader>
        <TableRow>
          <TableHead className="w-8" />
          <TableHead>#</TableHead>
          <TableHead>{t('pipelines.colRunStatus')}</TableHead>
          <TableHead>{t('pipelines.colTriggered')}</TableHead>
          <TableHead>{t('pipelines.colStarted')}</TableHead>
          <TableHead>{t('pipelines.colDuration')}</TableHead>
          <TableHead className="text-right">{t('pipelines.colRows')}</TableHead>
        </TableRow>
      </TableHeader>
      <TableBody>
        <TooltipProvider delayDuration={150}>
          {visibleRuns.map((r) => {
            const loss = isDataLoss(r);
            const isMulti = (r.total_tables ?? 0) > 1;
            const open = expanded.has(r.id);
            return (
              <ExpandableRunRow
                key={r.id}
                pipelineId={pipelineId}
                run={r}
                loss={loss}
                isMulti={isMulti}
                open={open}
                onToggle={() => toggle(r.id)}
                selected={selectedRunId === r.id}
                onSelect={() => onSelect(r.id)}
                runStatus={r.status}
                runNumber={r.run_number}
              />
            );
          })}
        </TooltipProvider>
      </TableBody>
    </Table>
  );
}

function ExpandableRunRow({
  pipelineId,
  run,
  loss,
  isMulti,
  open,
  onToggle,
  selected,
  onSelect,
  runStatus,
  runNumber,
}: {
  pipelineId: string;
  run: PipelineRun;
  loss: boolean;
  isMulti: boolean;
  open: boolean;
  onToggle: () => void;
  selected: boolean;
  onSelect: () => void;
  runStatus: RunStatus;
  runNumber: number;
}) {
  const { t } = useTranslation();
  return (
    <>
      <TableRow
        className={cn(
          'cursor-pointer border-l-2 border-l-transparent focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring',
          // Clearer selection state in both light + dark themes — bg-accent
          // alone was nearly invisible in dark mode.
          selected && 'bg-primary/10 border-l-primary hover:bg-primary/15',
          loss && 'bg-destructive/10 hover:bg-destructive/15',
        )}
        {...rowActionProps(onSelect)}
      >
        <TableCell className="w-8 p-1">
          {isMulti ? (
            <button
              type="button"
              onClick={(e) => {
                e.stopPropagation();
                onToggle();
              }}
              className="rounded hover:bg-muted p-0.5"
              aria-label={open ? 'collapse' : 'expand'}
            >
              {open ? (
                <ChevronDown className="h-4 w-4" />
              ) : (
                <ChevronRight className="h-4 w-4" />
              )}
            </button>
          ) : (
            <span />
          )}
        </TableCell>
        <TableCell className="font-mono text-xs group">
          <span className="inline-flex items-center gap-1">
            <span className="tabular">{run.run_number}</span>
            <CopyButton
              value={run.id}
              label={t('pipelines.runsTable.copyLabel')}
              successToast={t('pipelines.runsTable.copySuccess')}
            />
            {isMulti && (
              <span className="ml-1 text-muted-foreground">
                ({run.tables_succeeded ?? 0}/{run.total_tables})
              </span>
            )}
            {/* [Proposal 002] Visual flag for retry-of-N runs so the
                operator can spot lineage in the list without clicking. */}
            {run.is_retry && (
              <Tooltip>
                <TooltipTrigger asChild>
                  <span className="ml-1 inline-flex items-center text-warning">
                    <RotateCcw className="h-3 w-3" />
                  </span>
                </TooltipTrigger>
                <TooltipContent>
                  {t('pipelines.retryFailed.lineageTooltip', {
                    count: run.retry_of_table_ordinals?.length ?? 0,
                  })}
                </TooltipContent>
              </Tooltip>
            )}
          </span>
        </TableCell>
        <TableCell>
          <div className="flex items-center gap-1.5 flex-wrap">
            <StatusPill status={run.status} />
            {/* [UX audit 2026-05-28] Inline retry icon next to status badge so
                the action is reachable without expanding the row. Compact
                icon-only variant keeps the table dense; full labeled button
                still appears inside the expanded sub-runs summary for the
                "I want to see what failed first" workflow. Renders only when
                multi-table + retryable status + ≥1 failed table — render-gate
                inside the component handles RBAC. */}
            {isMulti &&
              (runStatus === 'failed' ||
                runStatus === 'partial_success' ||
                runStatus === 'canceled') &&
              (run.tables_failed ?? 0) > 0 && (
                <RetryFailedButton
                  pipelineId={pipelineId}
                  runId={run.id}
                  runNumber={runNumber}
                  runStatus={runStatus}
                  failedCount={run.tables_failed ?? 0}
                  compact="icon"
                />
              )}
          </div>
          {run.error_message && (
            <div className="text-xs text-destructive truncate max-w-xs mt-1">
              {run.error_message}
            </div>
          )}
          {(run.status === 'queued' || run.status === 'pending') &&
            (() => {
              // The dispatcher is waiting for another load to release the
              // source (up to 90 minutes). Saying so is the difference
              // between "queued behind BSS" and "stuck".
              const waiting = (run.run_metadata as { awaiting_source?: { attempt?: number; max_attempts?: number; reason?: string } } | null)
                ?.awaiting_source;
              if (!waiting) return null;
              return (
                <div
                  className="mt-1 max-w-xs truncate text-xs text-muted-foreground"
                  title={waiting.reason}
                >
                  {t('pipelines.runs.awaitingSource', {
                    defaultValue: 'Chờ nguồn rảnh (lần {{attempt}}/{{max}})',
                    attempt: waiting.attempt ?? 1,
                    max: waiting.max_attempts ?? 45,
                  })}
                </div>
              );
            })()}
        </TableCell>
        <TableCell className="text-xs" title={run.triggered_by}>{t(`pipelines.triggeredBy.${run.triggered_by}`, run.triggered_by)}</TableCell>
        <TableCell className="text-xs">{fmtTime(run.started_at)}</TableCell>
        <TableCell className="text-xs">{fmtDuration(run.duration_seconds)}</TableCell>
        <TableCell className="text-right font-mono text-xs tabular">
          <RowsCell run={run} loss={loss} />
        </TableCell>
      </TableRow>
      {isMulti && open && (
        <SubRunsSummaryRow
          pipelineId={pipelineId}
          runId={run.id}
          runStatus={runStatus}
          runNumber={runNumber}
        />
      )}
    </>
  );
}

function RowsCell({ run, loss }: { run: PipelineRun; loss: boolean }) {
  const { t } = useTranslation();
  return (
    <div className="inline-flex items-center justify-end gap-1.5">
      {loss && (
        <Tooltip>
          <TooltipTrigger asChild>
            <AlertTriangle className="h-3.5 w-3.5 text-destructive" />
          </TooltipTrigger>
          <TooltipContent>
            {t('pipelines.dataLossAlert', {
              lost: (run.rows_read - run.rows_written).toLocaleString(),
            })}
          </TooltipContent>
        </Tooltip>
      )}
      <span className={cn(loss && 'text-destructive font-semibold')}>
        {run.rows_written.toLocaleString()} / {run.rows_read.toLocaleString()}
      </span>
      {run.rows_errored > 0 && (
        <span className="text-destructive"> · {t('pipelines.runsTable.errors')} {run.rows_errored}</span>
      )}
    </div>
  );
}

// [Scale fix] Hiện inline summary KHÔNG render N sub-rows. Lazy fetch chỉ khi
// expand. Payload bounded: dict counts + max 10 top failures.
function SubRunsSummaryRow({
  pipelineId,
  runId,
  runStatus,
  runNumber,
}: {
  pipelineId: string;
  runId: string;
  runStatus: RunStatus;
  runNumber: number;
}) {
  const { t } = useTranslation();
  const { data, isLoading, isError, refetch } = useRunSubRunsSummary(
    pipelineId,
    runId,
    true,
  );

  if (isLoading) {
    return (
      <TableRow className="bg-muted/30">
        <TableCell />
        <TableCell colSpan={6} className="text-xs text-muted-foreground">
          <Loader2 className="inline h-3 w-3 mr-1 animate-spin" />
          {t('pipelines.multiTable.summary.loading')}
        </TableCell>
      </TableRow>
    );
  }

  if (isError || !data) {
    return (
      <TableRow className="bg-muted/30">
        <TableCell />
        <TableCell colSpan={6} className="text-xs text-warning">
          {t('pipelines.multiTable.summary.loadError')}{' '}
          <Button
            type="button"
            size="sm"
            variant="ghost"
            className="h-7 px-2"
            onClick={() => void refetch()}
          >
            {t('common.retry')}
          </Button>
        </TableCell>
      </TableRow>
    );
  }

  if (data.total === 0) {
    return (
      <TableRow className="bg-muted/30">
        <TableCell />
        <TableCell colSpan={6} className="text-xs text-muted-foreground">
          {t('pipelines.multiTable.summary.empty')}
        </TableCell>
      </TableRow>
    );
  }

  const success = data.by_status.success ?? 0;
  const failed = data.by_status.failed ?? 0;
  const canceled = data.by_status.canceled ?? 0;
  const retryable = failed + canceled;
  const running = data.by_status.running ?? 0;

  return (
    <TableRow className="bg-muted/30 align-top">
      <TableCell />
      <TableCell colSpan={6} className="text-xs space-y-1.5 py-2">
        <div className="flex items-center gap-3 flex-wrap">
          <span className="font-medium">
            {t('pipelines.multiTable.summary.totals', { total: data.total })}
          </span>
          <span className="text-muted-foreground">
            {t('pipelines.multiTable.summary.byStatus', {
              success,
              failed,
              canceled,
              running,
            })}
          </span>
        </div>
        {retryable > 0 ? (
          <div>
            <div className="text-muted-foreground mt-1 flex items-center gap-3">
              <span>{t('pipelines.multiTable.summary.topFailuresTitle')}</span>
              {/* [Proposal 002] Retry-failed CTA — inline with the failure
                  list header so the operator sees it at the same moment
                  they read which tables failed. Gated by the button itself
                  on RBAC + run status. */}
              <RetryFailedButton
                pipelineId={pipelineId}
                runId={runId}
                runNumber={runNumber}
                runStatus={runStatus}
                failedCount={retryable}
                failedTableSamples={data.top_failures
                  .slice(0, 10)
                  .map((f) =>
                    (f.source_schema ? f.source_schema + '.' : '') +
                    f.source_table,
                  )}
              />
            </div>
            <ul className="font-mono text-[11px] space-y-0.5 max-h-40 overflow-y-auto pr-1 mt-1">
              {data.top_failures.map((f) => (
                <FailureLine key={f.id} failure={f} />
              ))}
            </ul>
          </div>
        ) : (
          <div className="text-muted-foreground">
            {t('pipelines.multiTable.summary.noFailures')}
          </div>
        )}
      </TableCell>
    </TableRow>
  );
}

function FailureLine({ failure }: { failure: PipelineTableRun }) {
  const name =
    (failure.source_schema ? failure.source_schema + '.' : '') +
    failure.source_table +
    ' → ' +
    failure.sink_table;
  return (
    <li className="truncate">
      <span className="text-destructive">●</span> <span>{name}</span>
      {failure.error_message && (
        <span className="text-destructive ml-1"> — {failure.error_message}</span>
      )}
    </li>
  );
}
