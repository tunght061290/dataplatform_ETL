// C6 — Cross-pipeline "Recent runs" firehose.
//
// [Plan A D5 — 2026-05-16] Migrated from the `latest_run_*` hack (which
// could only show 1 run per pipeline) to the real `GET /pipelines/runs`
// firehose endpoint with keyset cursor pagination. Status filter is now
// server-side. Operator sees the true stream of recent runs across all
// pipelines, not just "one row per pipeline".
import { useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Link, useSearchParams } from 'react-router-dom';
import { Card, CardContent } from '@/components/ui/card';
import { SearchWithSuggestions } from '@/components/ui/search-with-suggestions';
import { Button } from '@/components/ui/button';
import { Badge } from '@/components/ui/badge';
import { Skeleton } from '@/components/ui/skeleton';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import RefreshIndicator from '@/components/monitoring/RefreshIndicator';
import { PipelineTypeBadge } from '@/components/monitoring/PipelineTypeBadge';
import { useAutoRefresh } from '@/hooks/useAutoRefresh';
import { useGlobalRuns } from '@/hooks/usePipelines';
import { formatDateTime, formatRelative } from '@/lib/formatters';
import {
  RUN_STATUSES,
  type GlobalRunItem,
  type PipelineType,
  type RunStatus,
} from '@/types/pipeline';
import { cn } from '@/lib/utils';

// Order chosen so the operator's eye lands on actionable statuses first.
const STATUS_FILTER_ORDER: RunStatus[] = [
  'failed',
  'running',
  'success',
  'partial_success',
  'canceled',
  'canceling',
  'pending',
];

// Returns the badge variant + an i18n key for the status label. The caller
// resolves the key via t() so the label respects the active language.
function statusVariant(s: RunStatus | null): {
  variant: 'success' | 'destructive' | 'warning' | 'secondary' | 'outline';
  labelKey: string;
} {
  switch (s) {
    case 'success':
      return { variant: 'success', labelKey: 'monitoring.runStatus.success' };
    case 'failed':
      return { variant: 'destructive', labelKey: 'monitoring.runStatus.failed' };
    case 'running':
      return { variant: 'warning', labelKey: 'monitoring.runStatus.running' };
    case 'partial_success':
      return { variant: 'warning', labelKey: 'monitoring.runStatus.partial' };
    case 'canceled':
    case 'canceling':
      return {
        variant: 'secondary',
        labelKey: s === 'canceling' ? 'monitoring.runStatus.canceling' : 'monitoring.runStatus.canceled',
      };
    case 'pending':
      return { variant: 'outline', labelKey: 'monitoring.runStatus.pending' };
    default:
      return { variant: 'outline', labelKey: 'monitoring.runStatus.unknown' };
  }
}

export default function RecentRunsPage() {
  const { t } = useTranslation();
  const refresh = useAutoRefresh(30);
  const refetchMs = refresh.paused ? undefined : refresh.intervalSec * 1000;

  // 2026-05-18 Search Audit FE-B3: URL-persisted statuses/type/q so an oncall
  // link ("recent runs filtered to failed CDC") survives reload. Statuses
  // stored as comma-joined list for compact URL.
  const [searchParams, setSearchParams] = useSearchParams();
  const urlStatuses = searchParams.get('status') ?? '';
  const urlType = (searchParams.get('type') ?? 'all') as 'all' | PipelineType;
  const urlQ = searchParams.get('q') ?? '';
  const statusSelected = useMemo<Set<RunStatus>>(
    () =>
      new Set(urlStatuses ? (urlStatuses.split(',').filter(Boolean) as RunStatus[]) : []),
    [urlStatuses],
  );
  const typeFilter = urlType;
  const [search, setSearch] = useState(urlQ);

  const setUrlState = (next: {
    status?: Set<RunStatus>;
    type?: 'all' | PipelineType;
    q?: string;
  }) => {
    const params = new URLSearchParams(searchParams);
    if (next.status !== undefined) {
      const joined = Array.from(next.status).join(',');
      if (joined) params.set('status', joined);
      else params.delete('status');
    }
    if (next.type !== undefined) {
      if (next.type !== 'all') params.set('type', next.type);
      else params.delete('type');
    }
    if (next.q !== undefined) {
      if (next.q) params.set('q', next.q);
      else params.delete('q');
    }
    setSearchParams(params, { replace: true });
  };

  const setStatusSelected = (
    updater: (prev: Set<RunStatus>) => Set<RunStatus>,
  ) => setUrlState({ status: updater(statusSelected) });
  const onSearchChange = (next: string) => {
    setSearch(next);
    setUrlState({ q: next });
  };

  // Status filter is server-side. Name search remains client-side (cheap,
  // and we want it to filter across already-loaded pages instantly).
  const statusArr = useMemo(() => [...statusSelected], [statusSelected]);
  const {
    data,
    isLoading,
    refetch,
    isFetching,
    fetchNextPage,
    hasNextPage,
    isFetchingNextPage,
  } = useGlobalRuns(
    { page_size: 20, statuses: statusArr },
    { refetchIntervalMs: refetchMs },
  );

  const allRuns: GlobalRunItem[] = useMemo(
    () => data?.pages.flatMap((p) => p.items) ?? [],
    [data],
  );

  const toggleStatus = (s: RunStatus) =>
    setStatusSelected((prev) => {
      const next = new Set(prev);
      if (next.has(s)) next.delete(s);
      else next.add(s);
      return next;
    });

  // Client-side name search + [M14] type filter across loaded pages.
  const filtered = useMemo(() => {
    const q = search.trim().toLowerCase();
    return allRuns.filter((r) => {
      if (typeFilter !== 'all' && r.pipeline_type !== typeFilter) return false;
      if (q && !r.pipeline_name.toLowerCase().includes(q)) return false;
      return true;
    });
  }, [allRuns, search, typeFilter]);

  const hasActiveFilter =
    statusSelected.size > 0 || search.length > 0 || typeFilter !== 'all';

  const onRefreshNow = () => {
    refetch();
    refresh.resetCountdown();
  };

  // ISS-30: prefer the server's authoritative `status_counts` (single
  // GROUP BY over the full filtered set) — chips no longer drift as
  // user pages through. Fallback to client-side reduce over loaded
  // pages when the backend is older and doesn't ship the field.
  // We take counters from the LATEST page (every page payload carries
  // the same aggregate, so just read the first page for stability).
  const counts = useMemo(() => {
    const m = new Map<RunStatus, number>();
    const serverCounts = data?.pages?.[0]?.status_counts;
    if (serverCounts && Object.keys(serverCounts).length > 0) {
      (Object.entries(serverCounts) as [RunStatus, number][]).forEach(
        ([s, n]) => m.set(s, n),
      );
      return m;
    }
    // Fallback: legacy behavior over already-loaded pages.
    allRuns.forEach((r) => {
      m.set(r.status, (m.get(r.status) ?? 0) + 1);
    });
    return m;
  }, [allRuns, data]);

  return (
    <div className="space-y-4">
      <div className="flex items-center justify-between flex-wrap gap-3">
        <div>
          <h2 className="text-xl font-semibold">{t('monitoring.recentRunsTitle')}</h2>
          <p className="text-sm text-muted-foreground">
            {t('monitoring.recentRunsSubtitle')}
          </p>
        </div>
        <RefreshIndicator
          intervalSec={refresh.intervalSec}
          countdown={refresh.countdown}
          paused={refresh.paused}
          onChangeInterval={refresh.setIntervalSec}
          onTogglePause={() => refresh.setPaused(!refresh.paused)}
          onRefreshNow={onRefreshNow}
          refreshing={isFetching && !isFetchingNextPage}
        />
      </div>

      <div className="flex flex-wrap items-center gap-2">
        <div className="flex flex-wrap items-center gap-1">
          {STATUS_FILTER_ORDER.filter((s) => RUN_STATUSES.includes(s)).map((s) => {
            const active = statusSelected.has(s);
            const c = counts.get(s) ?? 0;
            const sv = statusVariant(s);
            return (
              <button
                key={s}
                type="button"
                onClick={() => toggleStatus(s)}
                className={cn(
                  'rounded-full border px-3 py-1 text-xs flex items-center gap-1 transition-colors',
                  active
                    ? 'bg-primary text-primary-foreground border-primary'
                    : 'bg-background hover:bg-muted',
                )}
                aria-pressed={active}
              >
                <span>{t(sv.labelKey)}</span>
                <span className="opacity-70">({c})</span>
              </button>
            );
          })}
        </div>
        <SearchWithSuggestions
          value={search}
          onValueChange={onSearchChange}
          placeholder={t('monitoring.searchPipelinePlaceholder')}
          storageKey="search_recent_runs"
          className="w-64"
          inputClassName="h-8 text-xs"
        />
        {hasActiveFilter && (
          <Button
            variant="ghost"
            size="sm"
            onClick={() => {
              setSearch('');
              setUrlState({ status: new Set(), type: 'all', q: '' });
            }}
          >
            {t('monitoring.clearFilter')}
          </Button>
        )}
        <span className="text-xs text-muted-foreground ml-auto">
          {t('monitoring.runsCount', { n: filtered.length })}{hasNextPage ? '+' : ''}
        </span>
      </div>

      <Card>
        <CardContent className="p-0">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead className="w-32">{t('monitoring.colStatus')}</TableHead>
                <TableHead>Pipeline</TableHead>
                <TableHead className="w-24 text-right">{t('monitoring.colRunNumber')}</TableHead>
                <TableHead className="w-48">{t('monitoring.colStarted')}</TableHead>
                <TableHead className="w-32 text-right">{t('monitoring.colOpenRun')}</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {isLoading && (
                <TableRow>
                  <TableCell colSpan={5} className="py-6">
                    <Skeleton className="h-6 w-full" />
                  </TableCell>
                </TableRow>
              )}
              {!isLoading && filtered.length === 0 && (
                <TableRow>
                  <TableCell colSpan={5} className="py-8 text-center text-sm text-muted-foreground">
                    {hasActiveFilter ? (
                      t('monitoring.noRunsMatchFilter')
                    ) : (
                      t('monitoring.noRunsYet')
                    )}
                  </TableCell>
                </TableRow>
              )}
              {filtered.map((r) => {
                const sv = statusVariant(r.status);
                // Started time falls back to created_at for pending runs that
                // haven't actually launched yet (operator still wants to see them).
                const ts = r.started_at ?? r.created_at;
                return (
                  <TableRow key={r.id} className="hover:bg-muted/40">
                    <TableCell>
                      <Badge variant={sv.variant}>{t(sv.labelKey)}</Badge>
                    </TableCell>
                    <TableCell>
                      <div className="flex items-center gap-2 min-w-0">
                        {/* [M14] Inline badge so operator never confuses
                            a streaming run with a scheduled batch run. */}
                        <PipelineTypeBadge type={r.pipeline_type} />
                        <Link
                          to={`/pipelines/${r.pipeline_id}`}
                          className="font-medium hover:underline truncate block max-w-md"
                        >
                          {r.pipeline_name}
                        </Link>
                      </div>
                    </TableCell>
                    <TableCell className="text-right text-xs tabular-nums text-muted-foreground">
                      #{r.run_number}
                    </TableCell>
                    <TableCell className="text-xs">
                      <div>{formatDateTime(ts)}</div>
                      <div className="text-muted-foreground">
                        {formatRelative(ts)}
                      </div>
                    </TableCell>
                    <TableCell className="text-right">
                      <Button asChild variant="ghost" size="sm">
                        <Link to={`/pipelines/${r.pipeline_id}?tab=runs&runId=${encodeURIComponent(r.id)}`}>
                          {t('monitoring.details')}
                        </Link>
                      </Button>
                    </TableCell>
                  </TableRow>
                );
              })}
            </TableBody>
          </Table>
        </CardContent>
      </Card>

      {hasNextPage && (
        <div className="flex justify-center">
          <Button
            variant="outline"
            size="sm"
            onClick={() => fetchNextPage()}
            disabled={isFetchingNextPage}
          >
            {isFetchingNextPage ? t('monitoring.loading') : t('monitoring.loadMore')}
          </Button>
        </div>
      )}
    </div>
  );
}
