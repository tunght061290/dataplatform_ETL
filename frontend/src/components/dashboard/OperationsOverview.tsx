import { useEffect, useState } from 'react';
import { useSearchParams } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import { AlertTriangle, ArrowRight, Workflow } from 'lucide-react';
import { Card, CardContent } from '@/components/ui/card';
import { Skeleton } from '@/components/ui/skeleton';
import DashboardIssueQueue from '@/components/dashboard/DashboardIssueQueue';
import IncidentBanner from '@/components/dashboard/IncidentBanner';
import ServiceHealthStrip from '@/components/dashboard/ServiceHealthStrip';
import MetricTile from '@/components/dashboard/MetricTile';
import StateBar, { type StateSegment } from '@/components/dashboard/StateBar';
import StatusHeadline from '@/components/dashboard/StatusHeadline';
import type { SurfaceProps } from '@/components/dashboard/surface';
import { useAuthStore } from '@/stores/authStore';
import { useSystemHealth } from '@/hooks/useMonitoring';
import { observationStale, useDashboardActivity, useDashboardIncidents, useDashboardIssues } from '@/hooks/useDashboard';
import { formatAppDateTime, formatNumber } from '@/lib/formatters';
import { hasRole } from '@/lib/roles';

const selectClass = 'h-9 rounded-md border bg-background px-2.5 text-sm';

/** Stocks describe current metadata. Outcomes describe completed runs in one
 * rolling window. Missing/stale observations never qualify as an all-clear. */
export default function OperationsOverview({ live, refreshNonce, onStatus }: SurfaceProps) {
  const { t } = useTranslation();
  const user = useAuthStore((s) => s.user);
  const canSeeRuns = hasRole(user, 'admin', 'de', 'da');
  const canSeeInfra = hasRole(user, 'admin', 'de');
  const [params, setParams] = useSearchParams();
  const hours = params.get('dashHours') === '168' ? 168 : 24;
  const search = (params.get('dashQ') ?? '').slice(0, 200);
  const kind = ['table', 'pipeline'].includes(params.get('dashKind') ?? '') ? params.get('dashKind')! : 'all';
  const page = Math.max(1, Math.min(100000, Math.floor(Number(params.get('dashPage')) || 1)));
  const [interacting, setInteracting] = useState(false);
  const [now, setNow] = useState(Date.now);
  useEffect(() => { const id = window.setInterval(() => setNow(Date.now()), 15_000); return () => window.clearInterval(id); }, []);
  // Functional navigation preserves independent filter updates and browser Back.
  const update = (values: Record<string, string>) => setParams((previous) => {
    const next = new URLSearchParams(previous);
    Object.entries(values).forEach(([key, value]) => (value ? next.set(key, value) : next.delete(key)));
    return next;
  });
  const activity = useDashboardActivity(hours, live);
  const issues = useDashboardIssues({ page, search, kind }, canSeeRuns, live && !interacting);
  const incidents = useDashboardIncidents(canSeeInfra, live);
  const health = useSystemHealth(live ? 30_000 : false, canSeeInfra, live);
  const activityStale = observationStale(activity.data?.observed_at, now, activity.isError);
  // Roles without access to the issues feed never load it — that is not a
  // stale observation (viewers used to see "Chưa xác minh" forever).
  const issuesStale = canSeeRuns && observationStale(issues.data?.observed_at, now, issues.isError);
  const incidentStale = observationStale(incidents.data?.observed_at, now, incidents.isError);
  const healthStale = !!health.data?.is_stale || observationStale(health.data?.collected_at ?? undefined, now, health.isError);
  const summary = activity.data;
  const openIssues = issues.data?.unfiltered_total ?? 0;
  const busy = activity.isFetching || (canSeeRuns && issues.isFetching) || (canSeeInfra && (health.isFetching || incidents.isFetching));

  useEffect(() => { onStatus({ busy, stale: activityStale, observedAt: summary?.observed_at }); },
    [busy, activityStale, summary?.observed_at, onStatus]);
  // The shell owns the refresh button; a bump means the reader asked for fresh
  // numbers on every panel, not just the one that happens to be polling.
  useEffect(() => {
    if (!refreshNonce) return;
    setNow(Date.now());
    void activity.refetch();
    if (canSeeRuns) void issues.refetch();
    if (canSeeInfra) { void incidents.refetch(); void health.refetch(); }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [refreshNonce]);

  const outcomeSegments: StateSegment[] = ([
    ['success', 'success'], ['partial_success', 'warning'], ['failed', 'danger'], ['canceled', 'neutral'],
  ] as const).map(([key, tone]) => ({ key, tone, label: t(`dashboardWorkbench.${key}`), count: summary?.outcomes[key] ?? 0 }));

  const headline = () => {
    if (canSeeInfra && incidents.isLoading) return <Skeleton className="h-12 rounded-xl" />;
    if (canSeeInfra && incidentStale) return <StatusHeadline tone="warning" headline={t('dashboardWorkbench.alertsUnverified')} />;
    if (canSeeInfra && incidents.data?.items.length) return <IncidentBanner incidents={incidents.data.items} total={incidents.data.total} />;
    if (canSeeRuns && openIssues > 0) return <StatusHeadline tone="danger"
      headline={t('dashboardWorkbench.headlineIssues', { count: openIssues })}
      detail={t('dashboardWorkbench.headlineIssuesDetail')}
      action={<a href="#dashboard-issues-title" className="inline-flex min-h-8 items-center rounded text-sm font-medium underline underline-offset-4 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring">{t('dashboardWorkbench.reviewIssues')}<ArrowRight className="ml-1 h-3.5 w-3.5" /></a>} />;
    if (issuesStale || activityStale) return <StatusHeadline tone="warning" headline={t('dashboardWorkbench.unverified')} />;
    return <StatusHeadline tone="success" headline={t('dashboardWorkbench.headlineClear')} detail={t('dashboardWorkbench.headlineClearDetail')} />;
  };

  return <div className="space-y-4" data-testid="dashboard-workbench">
    {/* See PipelinePortfolio — visible title lives in the shell. */}
    <h2 className="sr-only">{t('dashboardWorkbench.title')}</h2>
    {headline()}
    {activity.isError && <p role="status" className="rounded-lg border border-warning-border bg-warning-bg p-3 text-sm text-warning-fg">{t('dashboardWorkbench.loadError')}</p>}

    <div className="flex flex-wrap items-center justify-between gap-2">
      <h2 className="text-sm font-semibold">{t('dashboardWorkbench.metrics')}</h2>
      <label className="flex items-center gap-2 text-xs text-muted-foreground">{t('dashboardWorkbench.period')}
        <select value={hours} onChange={(e) => update({ dashHours: e.target.value })} className={selectClass}>
          <option value="24">{t('dashboardWorkbench.last24h')}</option>
          <option value="168">{t('dashboardWorkbench.last7d')}</option>
        </select>
      </label>
    </div>
    <section className={`grid grid-cols-1 gap-3 sm:grid-cols-2 sm:gap-4 ${canSeeRuns ? 'xl:grid-cols-3' : 'xl:grid-cols-2'}`} aria-label={t('dashboardWorkbench.metrics')} data-tour="dashboard-kpis">
      <MetricTile label={t('dashboardWorkbench.batchRunning')} value={formatNumber(summary?.batch_running)}
        hint={t('dashboardWorkbench.batchDescription', { waiting: formatNumber(summary?.batch_waiting), enabled: formatNumber(summary?.batch_enabled) })}
        icon={<Workflow className="h-4 w-4" />} loading={activity.isLoading} stale={activityStale} staleLabel={t('dashboardWorkbench.unverified')} />
      {canSeeRuns && <MetricTile label={t('dashboardWorkbench.issueCount')} value={formatNumber(openIssues)}
        hint={t('dashboardWorkbench.issueDescription')} icon={<AlertTriangle className="h-4 w-4" />}
        tone={openIssues > 0 ? 'danger' : undefined} loading={issues.isLoading} stale={issuesStale} staleLabel={t('dashboardWorkbench.unverified')}
        footer={<a href="#dashboard-issues-title" className="inline-flex min-h-8 items-center text-xs font-medium text-primary focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring">{t('dashboardWorkbench.reviewIssues')}<ArrowRight className="ml-1 h-3 w-3" /></a>} />}
      <MetricTile label={t('dashboardWorkbench.successRate')}
        value={summary?.completed ? `${formatNumber((100 * summary.outcomes.success) / summary.completed, { maximumFractionDigits: 1 })}%` : '—'}
        hint={t('dashboardWorkbench.successDescription', { runs: formatNumber(summary?.completed), hours })}
        icon={<span className="text-xs">{hours === 24 ? '24h' : '7d'}</span>}
        loading={activity.isLoading} stale={activityStale} staleLabel={t('dashboardWorkbench.unverified')} />
    </section>

    <div className="grid items-start gap-4 xl:grid-cols-3">
      <div className="min-w-0 xl:col-span-2">
        {canSeeRuns ? <DashboardIssueQueue data={issues.data} loading={issues.isLoading} stale={issuesStale} error={issues.isError} search={search} kind={kind} page={page}
          onSearch={(v) => update({ dashQ: v, dashPage: '' })} onKind={(v) => update({ dashKind: v === 'all' ? '' : v, dashPage: '' })}
          onClear={() => update({ dashQ: '', dashKind: '', dashPage: '' })} onPage={(v) => update({ dashPage: String(v) })}
          retry={() => { void issues.refetch(); }} onInteracting={setInteracting} />
          : <Card className="rounded-xl"><CardContent className="py-6 text-sm text-muted-foreground">{t('dashboardWorkbench.restricted')}</CardContent></Card>}
      </div>
      <div className="min-w-0 space-y-4">
        {canSeeInfra && <ServiceHealthStrip metrics={health.data?.metrics} loading={health.isLoading} isStale={healthStale} observedAt={health.data?.collected_at} />}
      </div>
    </div>

    <Card className="rounded-xl" data-testid="dashboard-outcomes"><CardContent className="p-5">
      <div className="flex flex-wrap items-baseline justify-between gap-x-4 gap-y-1">
        <h2 className="text-sm font-semibold">{t('dashboardWorkbench.outcomesTitle')}</h2>
        {summary && <p className="text-xs tabular-nums text-muted-foreground">{formatAppDateTime(summary.window_start)} → {formatAppDateTime(summary.window_end)}</p>}
      </div>
      {activity.isLoading ? <Skeleton className="mt-4 h-10" /> : <StateBar className="mt-4" segments={outcomeSegments} barClassName="h-2.5" />}
      {summary?.completed === 0 && <p className="mt-3 text-sm text-muted-foreground">{t('dashboardWorkbench.noCompleted')}</p>}
      {activityStale && !activity.isLoading && <p className="mt-3 text-xs text-warning-fg">{t('dashboardWorkbench.unverified')}</p>}
    </CardContent></Card>

    <details className="rounded-xl border bg-muted/20 px-4 py-3 text-xs leading-relaxed text-muted-foreground">
      <summary className="min-h-8 cursor-pointer py-1 font-medium">{t('dashboardWorkbench.definition')}</summary>
      <p className="mt-2">{t('dashboardWorkbench.outcomesDescription')}</p>
      <p className="mt-2">{t('dashboardWorkbench.queueDescription')}</p>
      <p className="mt-2">{t('dashboardWorkbench.serviceDescription')}</p>
      <p className="mt-2">{t('dashboardWorkbench.qualityCaveat')}</p>
    </details>
  </div>;
}
