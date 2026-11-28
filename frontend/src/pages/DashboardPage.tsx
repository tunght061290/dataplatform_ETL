import { useCallback, useEffect, useState } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import { Pause, Play, Plus, RefreshCw } from 'lucide-react';
import GuidanceLightbulb from '@/guidance/GuidanceLightbulb';
import { Button } from '@/components/ui/button';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import PipelinePortfolio from '@/components/dashboard/PipelinePortfolio';
import OperationsOverview from '@/components/dashboard/OperationsOverview';
import type { SurfaceStatus } from '@/components/dashboard/surface';
import { useAuthStore } from '@/stores/authStore';
import { APP_TIMEZONE, formatAppDateTime } from '@/lib/formatters';
import { hasRole } from '@/lib/roles';

/** Overview shell.
 *
 * The two surfaces answer different questions — "did today's loads land?" and
 * "what is broken right now?" — but they share a reader and a refresh cycle.
 * Everything common to both (title, tab strip, auto-refresh, manual refresh,
 * the observation timestamp, the primary action) lives here exactly once, so
 * switching tabs moves the content and nothing else. Each surface used to
 * carry its own copy of these controls in a different corner, which is what
 * made the page feel like two unrelated dashboards stacked together. */
export default function DashboardPage() {
  const { t } = useTranslation();
  const user = useAuthStore((s) => s.user);
  const canSeePortfolio = hasRole(user, 'admin', 'de', 'da');
  const canCreate = hasRole(user, 'admin', 'de');
  const [params, setParams] = useSearchParams();
  const view = canSeePortfolio && params.get('view') !== 'operations' ? 'sync' : 'operations';
  const [live, setLive] = useState(true);
  const [refreshNonce, setRefreshNonce] = useState(0);
  const [status, setStatus] = useState<SurfaceStatus>({ busy: false, stale: false });
  // Identity is stable so a surface can report status from an effect without
  // re-triggering it every render.
  const onStatus = useCallback((next: SurfaceStatus) => {
    setStatus((previous) =>
      previous.busy === next.busy && previous.stale === next.stale && previous.observedAt === next.observedAt
        ? previous
        : next);
  }, []);
  const setView = (next: string) => setParams((previous) => {
    const updated = new URLSearchParams(previous);
    updated.set('view', next);
    return updated;
  });
  // A surface keeps its own status while mounted; drop the previous tab's
  // reading on switch so the caption never describes a panel nobody can see.
  useEffect(() => { setStatus({ busy: false, stale: false }); }, [view]);

  const surface = view === 'sync'
    ? <PipelinePortfolio live={live} refreshNonce={refreshNonce} onStatus={onStatus} />
    : <OperationsOverview live={live} refreshNonce={refreshNonce} onStatus={onStatus} />;

  const caption = <p className="flex flex-wrap items-center gap-x-2 text-xs text-muted-foreground">
    {status.observedAt && <span className="tabular-nums">{t('dashboardWorkbench.observed')}: {formatAppDateTime(status.observedAt)}</span>}
    <span>·</span>
    <span>{t(live ? 'dashboardWorkbench.live' : 'dashboardWorkbench.paused')}</span>
    <span>·</span>
    <span>{APP_TIMEZONE}</span>
  </p>;

  const controls = <div className="flex flex-wrap items-center gap-2">
    <Button variant="outline" size="sm" aria-pressed={!live} onClick={() => setLive(!live)}>
      {live ? <Pause className="h-4 w-4" /> : <Play className="h-4 w-4" />}
      <span className="hidden sm:inline">{t(live ? 'dashboardWorkbench.pause' : 'dashboardWorkbench.resume')}</span>
    </Button>
    <Button variant="outline" size="sm" disabled={status.busy} onClick={() => setRefreshNonce((n) => n + 1)}>
      <RefreshCw className={status.busy ? 'h-4 w-4 animate-spin' : 'h-4 w-4'} />{t('dashboardWorkbench.refresh')}
    </Button>
    {canCreate && <Button size="sm" asChild><Link to="/pipelines?new=1"><Plus className="h-4 w-4" />{t('dashboardWorkbench.create')}</Link></Button>}
  </div>;

  return <div className="mx-auto max-w-[1600px] space-y-4 pb-2" data-testid="overview-page">
    <header className="flex flex-wrap items-start justify-between gap-x-6 gap-y-3">
      <div className="min-w-0">
        <div className="flex items-center gap-2">
          <h1 className="text-xl font-semibold tracking-tight sm:text-2xl">{t('dashboardSections.title')}</h1>
          <GuidanceLightbulb />
        </div>
        <p className="mt-1 max-w-3xl text-sm leading-relaxed text-muted-foreground">
          {t(view === 'sync' ? 'portfolio.subtitle' : 'dashboardWorkbench.subtitle')}
        </p>
      </div>
      {controls}
    </header>
    {canSeePortfolio
      ? <Tabs value={view} onValueChange={setView} className="gap-4">
          <div className="flex flex-wrap items-center justify-between gap-x-4 gap-y-2 border-b pb-3">
            <TabsList aria-label={t('dashboardSections.title')}>
              <TabsTrigger value="sync">{t('dashboardSections.sync')}</TabsTrigger>
              <TabsTrigger value="operations">{t('dashboardSections.operations')}</TabsTrigger>
            </TabsList>
            {caption}
          </div>
          <TabsContent value={view} className="mt-0">{surface}</TabsContent>
        </Tabs>
      : <div className="space-y-4">
          <div className="flex justify-end border-b pb-3">{caption}</div>
          {surface}
        </div>}
  </div>;
}
