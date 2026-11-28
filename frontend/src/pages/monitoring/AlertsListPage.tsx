import { useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Link, useSearchParams } from 'react-router-dom';
import { toast } from 'sonner';
import { Check, ExternalLink, Loader2 } from 'lucide-react';
import { QueryErrorState } from '@/components/common/QueryErrorState';
import {
  Card,
  CardContent,
  CardHeader,
  CardTitle,
} from '@/components/ui/card';
import { Button } from '@/components/ui/button';
import { Skeleton } from '@/components/ui/skeleton';
import { SearchWithSuggestions } from '@/components/ui/search-with-suggestions';
import { Tabs, TabsList, TabsTrigger, TabsContent } from '@/components/ui/tabs';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { cn } from '@/lib/utils';
import { FilterChipBar, type FilterChip } from '@/components/ui/filter-chip-bar';
import {
  SeverityBadge,
} from '@/components/monitoring/SeverityBadge';
import RefreshIndicator from '@/components/monitoring/RefreshIndicator';
import { useAutoRefresh } from '@/hooks/useAutoRefresh';
import {
  useAcknowledgeIncident,
  useAlertIncidents,
} from '@/hooks/useMonitoring';
import type { AlertIncident, AlertSeverity } from '@/types/monitoring';
import { formatAppTime, formatDateTime, formatRelative } from '@/lib/formatters';

// [M7] trigger_labels JSONB renderer + pipeline_id deep-link probe.
// PromQL alerting middleware copies any `pipeline_id` label from the matching
// series into trigger_labels, so we can deep-link to /pipelines/{id} when present.
function IncidentRow({
  inc,
  onAck,
  acking = false,
}: {
  inc: AlertIncident;
  onAck?: (id: string) => void;
  /** This incident's acknowledge request is in flight. */
  acking?: boolean;
}) {
  const { t } = useTranslation();
  const labels = inc.trigger_labels ?? {};
  const labelKeys = Object.keys(labels);
  const pipelineId = labels.pipeline_id || labels.pipelineId;
  return (
    <div className="flex items-start gap-3 border-b py-3 last:border-b-0">
      <div className="shrink-0 mt-0.5">
        <SeverityBadge severity={inc.severity_snapshot} />
      </div>
      <div className="min-w-0 flex-1 space-y-1">
        <div className="font-medium text-sm">
          {inc.message ?? t('monitoring.alert')}
        </div>
        <div className="text-xs text-muted-foreground">
          {t('monitoring.triggeredAt')}: {formatDateTime(inc.triggered_at)}{' '}
          <span className="opacity-70">({formatRelative(inc.triggered_at)})</span>
          {inc.resolved_at && (
            <>
              {' · '}
              {t('monitoring.resolvedAt')}: {formatDateTime(inc.resolved_at)}
            </>
          )}
          {inc.trigger_value != null && (
            <> · {t('monitoring.triggerValue')}: {Number(inc.trigger_value).toFixed(4)}</>
          )}
        </div>
        {labelKeys.length > 0 && (
          <div className="flex flex-wrap items-center gap-1 pt-0.5">
            {labelKeys.slice(0, 6).map((k) => (
              <span
                key={k}
                className="inline-flex items-center rounded-full border bg-muted/40 px-1.5 py-0.5 text-[10px] font-mono text-muted-foreground"
              >
                {k}={labels[k]}
              </span>
            ))}
            {labelKeys.length > 6 && (
              <span className="text-[10px] text-muted-foreground">
                +{labelKeys.length - 6}
              </span>
            )}
            {pipelineId && (
              <Link
                to={`/pipelines/${pipelineId}`}
                className="inline-flex items-center gap-0.5 text-[11px] text-primary hover:underline ml-1"
              >
                {t('monitoring.openPipeline')} <ExternalLink className="h-3 w-3" />
              </Link>
            )}
          </div>
        )}
      </div>
      <div className="flex shrink-0 items-center gap-1">
        {/* [2026-05-31] BỎ nút Snooze giả (chưa có snoozed_until + endpoint —
            trước chỉ toast "không hỗ trợ", gây hiểu nhầm). Khôi phục lại khi BE
            có cột + PATCH /incidents/{id}/snooze. */}
        {/* [M8-C2 audit round 3] Always render Ack button so auto-resolved
            incidents without ack are still auditable. Disable when already
            acknowledged or resolved-without-ack (label changes accordingly). */}
        {onAck && (() => {
          const alreadyAcked = !!inc.acknowledged_at;
          const resolvedNoAck = !!inc.resolved_at && !inc.acknowledged_at;
          const disabled = alreadyAcked || resolvedNoAck;
          const label = alreadyAcked
            ? t('monitoring.acknowledged')
            : resolvedNoAck
              ? t('monitoring.resolved')
              : t('monitoring.acknowledge');
          return (
            <Button
              variant="outline"
              size="sm"
              onClick={() => onAck(inc.id)}
              disabled={disabled || acking}
              className="shrink-0"
            >
              {acking ? <Loader2 className="h-3.5 w-3.5 mr-1 animate-spin" /> : <Check className="h-3.5 w-3.5 mr-1" />} {label}
            </Button>
          );
        })()}
      </div>
    </div>
  );
}

// C5 — severity filter chips. Order matches visual severity (info → critical).
// Multi-select: empty set = show all. Persisted only in component state since
// alerts are short-lived state.
const SEVERITIES: AlertSeverity[] = ['info', 'warning', 'error', 'critical'];

// [M6] Date-range filter — client-side because incidents are already
// bounded to 100/200 most-recent rows. No need to push to BE.
// Labels rendered via t('monitoring.dateRange.<range>').
type DateRange = 'all' | '24h' | '7d' | '30d';
const DATE_RANGE_MS: Record<DateRange, number | null> = {
  all: null,
  '24h': 24 * 60 * 60 * 1000,
  '7d': 7 * 24 * 60 * 60 * 1000,
  '30d': 30 * 24 * 60 * 60 * 1000,
};

function applyAlertFilters(
  list: AlertIncident[] | undefined,
  selected: Set<AlertSeverity>,
  search: string,
  range: DateRange,
): AlertIncident[] {
  if (!list) return [];
  const q = search.trim().toLowerCase();
  const cutoffMs = DATE_RANGE_MS[range];
  // M8-N2: cutoff uses client local clock (Date.now()) — intentional for UX:
  // users expect "last 24h" relative to their wall clock, not UTC.
  const cutoff = cutoffMs != null ? Date.now() - cutoffMs : null;
  return list.filter((inc) => {
    if (selected.size > 0 && !selected.has(inc.severity_snapshot)) return false;
    if (cutoff != null) {
      const triggeredMs = new Date(inc.triggered_at).getTime();
      if (Number.isFinite(triggeredMs) && triggeredMs < cutoff) return false;
    }
    if (q) {
      const hay = (inc.message ?? '').toLowerCase();
      if (!hay.includes(q)) return false;
    }
    return true;
  });
}

export default function AlertsListPage() {
  const { t } = useTranslation();
  // 2026-05-18 Search Audit FE-B3: URL-persisted tab + filters so an oncall
  // pager link ("alerts page filtered to critical/7d") survives reload and
  // back-nav. Severity stored as comma-joined list for compact URL.
  const [searchParams, setSearchParams] = useSearchParams();
  // [2026-05-31] Param riêng `inc` cho firing/history — KHÔNG dùng `tab` vì
  // MonitoringPage (cha) đã chiếm `tab` cho overview/pipelines/alerts/...
  // Trùng key → urlTab = 'alerts' → Radix render rỗng (không panel nào khớp).
  const urlTab = (searchParams.get('inc') ?? 'firing') as 'firing' | 'history';
  const urlSev = searchParams.get('sev') ?? '';
  const urlRange = (searchParams.get('range') ?? 'all') as DateRange;
  const urlQ = searchParams.get('q') ?? '';
  const tab = urlTab;
  const sevSelected = useMemo<Set<AlertSeverity>>(
    () =>
      new Set(
        urlSev
          ? (urlSev.split(',').filter(Boolean) as AlertSeverity[])
          : [],
      ),
    [urlSev],
  );
  const dateRange = urlRange;
  const [search, setSearch] = useState(urlQ);

  const setUrlState = (next: {
    tab?: 'firing' | 'history';
    sev?: Set<AlertSeverity>;
    range?: DateRange;
    q?: string;
  }) => {
    const params = new URLSearchParams(searchParams);
    if (next.tab !== undefined) {
      if (next.tab !== 'firing') params.set('inc', next.tab);
      else params.delete('inc');
    }
    if (next.sev !== undefined) {
      const joined = Array.from(next.sev).join(',');
      if (joined) params.set('sev', joined);
      else params.delete('sev');
    }
    if (next.range !== undefined) {
      if (next.range !== 'all') params.set('range', next.range);
      else params.delete('range');
    }
    if (next.q !== undefined) {
      if (next.q) params.set('q', next.q);
      else params.delete('q');
    }
    setSearchParams(params, { replace: true });
  };

  const setTab = (next: 'firing' | 'history') => setUrlState({ tab: next });
  const setDateRange = (next: DateRange) => setUrlState({ range: next });
  const onSearchChange = (next: string) => {
    setSearch(next);
    setUrlState({ q: next });
  };
  const setSevSelected = (
    updater: (prev: Set<AlertSeverity>) => Set<AlertSeverity>,
  ) => setUrlState({ sev: updater(sevSelected) });

  const refresh = useAutoRefresh(30);
  // [M2] Wire refresh interval/pause to actual hook polling (was hardcoded 30s).
  const refetchMs: number | false = refresh.paused
    ? false
    : refresh.intervalSec * 1000;

  const toggleSeverity = (s: AlertSeverity) => {
    setSevSelected((prev) => {
      const next = new Set(prev);
      if (next.has(s)) next.delete(s);
      else next.add(s);
      return next;
    });
  };

  const firingQ = useAlertIncidents(
    { unresolved_only: true, limit: 100 },
    refetchMs,
  );
  const historyQ = useAlertIncidents({ limit: 200 }, refetchMs);

  const firingFiltered = useMemo(
    () => applyAlertFilters(firingQ.data, sevSelected, search, dateRange),
    [firingQ.data, sevSelected, search, dateRange],
  );
  const historyFiltered = useMemo(
    () => applyAlertFilters(historyQ.data, sevSelected, search, dateRange),
    [historyQ.data, sevSelected, search, dateRange],
  );

  const hasActiveFilter =
    sevSelected.size > 0 || search.length > 0 || dateRange !== 'all';

  // [M8] FilterChipBar parity with RecentRunsPage — one chip per active filter.
  const chips: FilterChip[] = (() => {
    const result: FilterChip[] = [];
    for (const s of sevSelected) {
      result.push({
        key: `sev:${s}`,
        label: t('monitoring.chipSeverity', { value: t(`monitoring.severity.${s}`) }),
        onRemove: () =>
          setSevSelected((prev) => {
            const next = new Set(prev);
            next.delete(s);
            return next;
          }),
      });
    }
    if (dateRange !== 'all') {
      result.push({
        key: `range:${dateRange}`,
        label: t('monitoring.chipDateRange', { value: t(`monitoring.dateRange.${dateRange}`) }),
        onRemove: () => setDateRange('all'),
      });
    }
    if (search) {
      result.push({
        key: 'search',
        label: t('monitoring.chipSearch', { value: search }),
        onRemove: () => onSearchChange(''),
      });
    }
    return result;
  })();

  const clearAll = () => {
    setSearch('');
    setUrlState({ sev: new Set(), q: '', range: 'all' });
  };

  const ackMut = useAcknowledgeIncident();

  const onAck = async (id: string) => {
    try {
      await ackMut.mutateAsync(id);
      toast.success(t('monitoring.alertAcknowledged'));
    } catch {
      toast.error(t('monitoring.acknowledgeFailed'));
    }
  };

  const onRefreshNow = () => {
    firingQ.refetch();
    historyQ.refetch();
    refresh.resetCountdown();
  };

  return (
    <div className="space-y-6">
      <div className="flex items-center justify-between">
        <div>
          <h1 className="text-2xl font-semibold">{t('monitoring.alertsTitle')}</h1>
          <p className="text-sm text-muted-foreground">
            {t('monitoring.alertsSubtitle')}
          </p>
        </div>
        <RefreshIndicator
          intervalSec={refresh.intervalSec}
          countdown={refresh.countdown}
          paused={refresh.paused}
          onChangeInterval={refresh.setIntervalSec}
          onTogglePause={() => refresh.setPaused(!refresh.paused)}
          onRefreshNow={onRefreshNow}
          refreshing={firingQ.isFetching || historyQ.isFetching}
        />
      </div>

      {/* C5 — severity + search + [M6] date-range filters */}
      <div className="flex flex-wrap items-center gap-2">
        <div className="flex items-center gap-1">
          {SEVERITIES.map((s) => {
            const active = sevSelected.has(s);
            return (
              <button
                key={s}
                type="button"
                onClick={() => toggleSeverity(s)}
                className={cn(
                  'rounded-full border px-3 py-1 text-xs transition-colors',
                  active
                    ? 'bg-primary text-primary-foreground border-primary'
                    : 'bg-background hover:bg-muted',
                )}
                aria-pressed={active}
              >
                {t(`monitoring.severity.${s}`)}
              </button>
            );
          })}
        </div>
        <Select
          value={dateRange}
          onValueChange={(v) => setDateRange(v as DateRange)}
        >
          <SelectTrigger className="h-8 w-44 text-xs">
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            {(['all', '24h', '7d', '30d'] as DateRange[]).map((r) => (
              <SelectItem key={r} value={r}>
                {t(`monitoring.dateRange.${r}`)}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
        <SearchWithSuggestions
          value={search}
          onValueChange={onSearchChange}
          placeholder={t('monitoring.searchContentPlaceholder')}
          storageKey="search_recent_alerts"
          className="w-56"
          inputClassName="h-8 text-xs"
        />
      </div>

      {/* [M8] FilterChipBar — visual recap of active filters with one-tap remove. */}
      <FilterChipBar chips={chips} onClearAll={clearAll} />

      <Tabs value={tab} onValueChange={(v) => setTab(v as 'firing' | 'history')} >
        <TabsList>
          {/* [M8-C1 audit round 3] When filter active, show "Đã lọc: X / Tổng: Y"
              instead of ambiguous "X/Y". When no filter, show just the count. */}
          <TabsTrigger value="firing">
            {t('monitoring.tabFiring')}{' '}
            <span className="ml-1 text-xs text-muted-foreground">
              {hasActiveFilter && firingQ.data
                ? t('monitoring.filteredCount', { filtered: firingFiltered.length, total: firingQ.data.length })
                : `(${firingFiltered.length})`}
            </span>
          </TabsTrigger>
          <TabsTrigger value="history">
            {t('monitoring.tabHistory')}
            {hasActiveFilter && historyQ.data ? (
              <span className="ml-1 text-xs text-muted-foreground">
                {t('monitoring.filteredCount', { filtered: historyFiltered.length, total: historyQ.data.length })}
              </span>
            ) : historyQ.data ? (
              <span className="ml-1 text-xs text-muted-foreground">
                ({historyFiltered.length})
              </span>
            ) : null}
          </TabsTrigger>
        </TabsList>

        <TabsContent value="firing" className="mt-4">
          <Card>
            <CardHeader className="flex flex-row items-center justify-between gap-2 space-y-0">
              <CardTitle className="text-base">
                {t('monitoring.activeIncidents')}
              </CardTitle>
              {/* [M9] "Cập nhật lúc HH:MM" — dataUpdatedAt from React Query. */}
              {firingQ.dataUpdatedAt > 0 && (
                <span className="text-xs text-muted-foreground">
                  {t('monitoring.updatedAt')}{' '}
                  {formatAppTime(firingQ.dataUpdatedAt)}
                </span>
              )}
            </CardHeader>
            <CardContent className="p-0 px-6">
              {firingQ.isLoading ? (
                <Skeleton className="h-32 w-full" />
              ) : firingQ.isError && !firingQ.data ? (
                // A failed request is NOT "no active alerts".
                <div className="py-4">
                  <QueryErrorState
                    error={firingQ.error}
                    onRetry={() => void firingQ.refetch()}
                    retrying={firingQ.isFetching}
                    title={t('monitoring.alertsLoadFailed', 'Không tải được danh sách cảnh báo')}
                  />
                </div>
              ) : firingFiltered.length === 0 ? (
                <div className="py-8 text-center text-sm text-muted-foreground">
                  {hasActiveFilter
                    ? t('monitoring.noAlertsMatchFilter')
                    : t('monitoring.noActiveAlerts')}
                </div>
              ) : (
                <div className="divide-y">
                  {firingFiltered.map((inc) => (
                    <IncidentRow
                      key={inc.id}
                      inc={inc}
                      onAck={onAck}
                      acking={ackMut.isPending && ackMut.variables === inc.id}
                    />
                  ))}
                </div>
              )}
            </CardContent>
          </Card>
        </TabsContent>

        <TabsContent value="history" className="mt-4">
          <Card>
            <CardHeader className="flex flex-row items-center justify-between gap-2 space-y-0">
              <CardTitle className="text-base">{t('monitoring.alertHistory')}</CardTitle>
              {historyQ.dataUpdatedAt > 0 && (
                <span className="text-xs text-muted-foreground">
                  {t('monitoring.updatedAt')}{' '}
                  {formatAppTime(historyQ.dataUpdatedAt)}
                </span>
              )}
            </CardHeader>
            <CardContent className="p-0 px-6">
              {historyQ.isError && !historyQ.data ? (
                <div className="py-4">
                  <QueryErrorState
                    error={historyQ.error}
                    onRetry={() => void historyQ.refetch()}
                    retrying={historyQ.isFetching}
                    title={t('monitoring.alertsLoadFailed', 'Không tải được danh sách cảnh báo')}
                  />
                </div>
              ) : historyQ.isLoading ? (
                <Skeleton className="h-32 w-full" />
              ) : historyFiltered.length === 0 ? (
                <div className="py-8 text-center text-sm text-muted-foreground">
                  {hasActiveFilter ? t('monitoring.noMatchFilter') : t('monitoring.noHistory')}
                </div>
              ) : (
                <div className="divide-y">
                  {historyFiltered.map((inc) => (
                    <IncidentRow key={inc.id} inc={inc} />
                  ))}
                </div>
              )}
            </CardContent>
          </Card>
        </TabsContent>
      </Tabs>
    </div>
  );
}
