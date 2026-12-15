import { useTranslation } from 'react-i18next';
import { useSearchParams } from 'react-router-dom';
import { ChevronLeft, ChevronRight, RotateCw } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import RunsTable from '@/components/pipelines/RunsTable';
import { usePipelineRuns } from '@/hooks/usePipelines';
import { RUN_STATUSES, type RunStatus } from '@/types/pipeline';
import { appDateBoundary } from '@/lib/formatters';
import { Skeleton } from '@/components/ui/skeleton';
import { extractApiError } from '@/lib/apiError';

const PAGE_SIZE = 20;
interface Props {
  pipelineId: string;
  selectedRunId: string | null;
  onSelectRun: (id: string) => void;
}

export default function RunsTab({ pipelineId, selectedRunId, onSelectRun }: Props) {
  const { t } = useTranslation();
  const [params, setParams] = useSearchParams();
  const rawStatus = params.get('runStatus');
  const status = RUN_STATUSES.includes(rawStatus as RunStatus) ? (rawStatus as RunStatus) : 'all';
  const page = Math.max(1, Math.min(100000, Math.floor(Number(params.get('runPage'))) || 1));
  const from = params.get('runFrom') ?? '';
  const to = params.get('runTo') ?? '';
  const order = params.get('runOrder') === 'asc' ? 'asc' : 'desc';
  const invalidRange = Boolean(from && to && from > to);
  const query = usePipelineRuns(
    pipelineId,
    {
      page,
      page_size: PAGE_SIZE,
      status: status === 'all' ? undefined : status,
      since: appDateBoundary(from),
      until: appDateBoundary(to, true),
      order,
    },
    { refetchIntervalMs: 5000 },
  );
  const change = (key: string, value: string) => {
    const next = new URLSearchParams(params);
    if (value && value !== 'all') next.set(key, value);
    else next.delete(key);
    if (key !== 'runPage') next.delete('runPage');
    setParams(next, { replace: true });
  };
  const clear = () => {
    const next = new URLSearchParams(params);
    ['runStatus', 'runFrom', 'runTo', 'runPage'].forEach((key) => next.delete(key));
    setParams(next, { replace: true });
  };
  const total = query.data?.total ?? 0;
  const totalPages = Math.max(1, Math.ceil(total / PAGE_SIZE));
  return (
    <Card>
      <CardHeader className="space-y-3">
        <CardTitle className="text-base">
          {t('pipelines.detail.runs.totalRuns', { n: total })}
          {/* The page lives in the URL and the pager sits below the table:
              without this, page 2 looked like "newest first starts at 10:45". */}
          {totalPages > 1 && (
            <span
              className={`ml-2 text-sm font-normal tabular-nums ${
                page > 1 ? 'text-amber-600 dark:text-amber-400' : 'text-muted-foreground'
              }`}
            >
              · {t('pipelines.detail.runs.page', { page, total: totalPages })}
            </span>
          )}
        </CardTitle>
        <div className="flex flex-wrap items-end gap-3">
          <label className="space-y-1 text-xs">
            <span>{t('pipelines.detail.runs.filterStatus')}</span>
            <Select value={status} onValueChange={(value) => change('runStatus', value)}>
              <SelectTrigger aria-label={t('pipelines.detail.runs.filterStatus')} className="w-44">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value="all">{t('pipelines.detail.runs.statusAll')}</SelectItem>
                {RUN_STATUSES.map((value) => (
                  <SelectItem key={value} value={value}>
                    {t(`pipelines.runStatus.${value}`)}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </label>
          <label className="space-y-1 text-xs">
            <span>{t('batchWorkflow.fromDate')}</span>
            <Input type="date" value={from} onChange={(e) => change('runFrom', e.target.value)} />
          </label>
          <label className="space-y-1 text-xs">
            <span>{t('batchWorkflow.toDate')}</span>
            <Input
              type="date"
              value={to}
              min={from}
              onChange={(e) => change('runTo', e.target.value)}
            />
          </label>
          <label className="space-y-1 text-xs">
            <span>{t('batchWorkflow.order')}</span>
            <select
              className="h-9 rounded-md border bg-background px-2"
              value={order}
              onChange={(e) => change('runOrder', e.target.value)}
            >
              <option value="desc">{t('batchWorkflow.newest')}</option>
              <option value="asc">{t('batchWorkflow.oldest')}</option>
            </select>
          </label>
        </div>
      </CardHeader>
      <CardContent className="space-y-3">
        {invalidRange ? (
          <p role="alert" className="text-destructive">
            {t('batchWorkflow.invalidRange')}
          </p>
        ) : query.isLoading ? (
          <Skeleton className="h-40" aria-label={t('common.loading')} />
        ) : query.isError ? (
          <div role="alert" className="space-y-2 rounded-md border border-destructive/40 p-4">
            <p>{extractApiError(query.error, t('batchWorkflow.historyError'))}</p>
            <Button variant="outline" onClick={() => query.refetch()}>
              <RotateCw className="mr-2 h-4 w-4" />
              {t('common.retry')}
            </Button>
          </div>
        ) : (
          <RunsTable
            pipelineId={pipelineId}
            runs={query.data?.items ?? []}
            selectedRunId={selectedRunId}
            onSelect={onSelectRun}
            hasActiveFilter={status !== 'all' || Boolean(from || to)}
            onClearFilter={clear}
          />
        )}
        {!query.isError && !invalidRange && totalPages > 1 && (
          <div className="flex flex-wrap items-center justify-end gap-2">
            <Button
              variant="outline"
              size="sm"
              disabled={page <= 1 || query.isFetching}
              onClick={() => change('runPage', String(page - 1))}
            >
              <ChevronLeft className="mr-1 h-4 w-4" />
              {t('pipelines.detail.runs.prev')}
            </Button>
            <span className="text-xs tabular-nums">
              {t('pipelines.detail.runs.page', { page, total: totalPages })}
            </span>
            <Button
              variant="outline"
              size="sm"
              disabled={page >= totalPages || query.isFetching}
              onClick={() => change('runPage', String(page + 1))}
            >
              {t('pipelines.detail.runs.next')}
              <ChevronRight className="ml-1 h-4 w-4" />
            </Button>
          </div>
        )}
      </CardContent>
    </Card>
  );
}
