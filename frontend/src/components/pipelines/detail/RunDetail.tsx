import { useQuery } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';
import { Link } from 'react-router-dom';
import api from '@/lib/api';
import { extractApiError } from '@/lib/apiError';
import { formatAppDateTime } from '@/lib/formatters';
import { Button } from '@/components/ui/button';
import LogsViewer from '@/components/pipelines/LogsViewer';
import type { PipelineRun } from '@/types/pipeline';
import BatchReadTrialSummary from './BatchReadTrialSummary';

export default function RunDetail({ pipelineId, runId }: { pipelineId: string; runId: string }) {
  const { t } = useTranslation();
  const query = useQuery<{ run: PipelineRun; execution: Record<string, unknown> }>({
    queryKey: ['pipelines', pipelineId, 'run-detail', runId],
    queryFn: async () => (await api.get(`/pipelines/${pipelineId}/runs/${runId}/detail`)).data,
    refetchInterval: (current) => (current.state.data?.run.finished_at ? false : 5000),
  });
  const run = query.data?.run;
  const metadata = query.data?.execution;
  const stages = [
    ['queued', run?.created_at],
    ['preparing', metadata?.preparation_started_at ?? metadata?.worker_started_at],
    ['loading', metadata?.seatunnel_submitted_at],
    ['verifying', metadata?.verification_started_at],
    ['completed', run?.finished_at],
  ] as const;
  const validTime = (value: unknown): value is string =>
    typeof value === 'string' && Number.isFinite(Date.parse(value));
  return (
    <div className="min-w-0 space-y-4">
      {query.isLoading && <p role="status">{t('common.loading')}</p>}
      {query.isError && (
        <div role="alert">
          <p className="text-destructive">{extractApiError(query.error, t('batchOps.error'))}</p>
          <Button variant="outline" onClick={() => query.refetch()}>
            {t('common.retry')}
          </Button>
        </div>
      )}
      {run && (
        <>
          <div className="flex flex-wrap gap-3 text-sm">
            <strong>Run #{run.run_number}</strong>
            <span>{t(`pipelines.runStatus.${run.status}`)}</span>
            <span>
              v
              {String(
                (metadata?.config_snapshot as { version?: number } | undefined)?.version ?? '—',
              )}
            </span>
          </div>
          {run.error_message && (
            <p className="whitespace-pre-wrap break-words rounded-md border border-destructive/40 p-3 text-sm text-destructive">
              {run.error_message}
            </p>
          )}
          <BatchReadTrialSummary metadata={run.run_metadata} />
          <ol className="grid gap-3 border-l-2 pl-4 sm:grid-cols-2 lg:grid-cols-3">
            {stages.map(([stage, timestamp], index) => {
              const next = stages.slice(index + 1).find(([, at]) => validTime(at))?.[1];
              const elapsed = validTime(timestamp) && (validTime(next) || !run.finished_at)
                ? Math.max(0, Math.round(((validTime(next) ? Date.parse(next) : Date.now()) - Date.parse(timestamp)) / 1000))
                : null;
              return <li key={stage} className="text-xs">
                <p className="font-medium">{t(`batchOps.workflow.${stage}`)}</p>
                {validTime(timestamp) ? <>
                  <time dateTime={timestamp} className="text-muted-foreground">{formatAppDateTime(timestamp)}</time>
                  {elapsed !== null && <span className="ml-2 text-muted-foreground">{elapsed}s</span>}
                </> : <span className="text-muted-foreground">—</span>}
              </li>;
            })}
          </ol>
          <p className="text-xs text-muted-foreground">{t('batchOps.timelineHelp')}</p>
          {!!metadata?.backfill_campaign_id && (
            <Link
              className="text-sm text-primary underline"
              to={`/pipelines/${pipelineId}?tab=operations`}
            >
              {t('batchOps.backToCampaign')}
            </Link>
          )}
          {['config_snapshot', 'startup_phase_ms', 'ingest_windows', 'post_run_delivery', 'batch_telegram', 'failure']
            .filter((key) => metadata?.[key])
            .map((key) => (
              <details key={key} className="rounded-md border p-3">
                <summary className="cursor-pointer text-sm">
                  {t(`batchOps.execution.${key}`)}
                </summary>
                <pre className="mt-2 max-h-64 overflow-auto whitespace-pre-wrap break-all text-xs">
                  {JSON.stringify(metadata?.[key], null, 2)}
                </pre>
              </details>
            ))}
        </>
      )}
      <LogsViewer pipelineId={pipelineId} runId={runId} />
    </div>
  );
}
