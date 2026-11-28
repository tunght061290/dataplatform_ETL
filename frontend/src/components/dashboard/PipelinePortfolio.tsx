import { useEffect, useMemo, useState } from 'react';
import { useSearchParams } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import { ArrowRight } from 'lucide-react';
import { Card, CardContent } from '@/components/ui/card';
import { Skeleton } from '@/components/ui/skeleton';
import { formatNumber } from '@/lib/formatters';
import { observationStale } from '@/hooks/useDashboard';
import { usePipelinePortfolio, type PortfolioCount, type PortfolioDimension, type PortfolioEntity, type PortfolioState } from '@/hooks/usePipelinePortfolio';
import StateBar, { type StateSegment } from './StateBar';
import StatusHeadline from './StatusHeadline';
import PortfolioBreakdown, { type GroupRow } from './PortfolioBreakdown';
import PortfolioObjects from './PortfolioObjects';
import { stateOrder, stateTone } from './portfolioState';
import type { SurfaceProps } from './surface';

const dimensions: PortfolioDimension[] = ['system', 'connection', 'db_type', 'pipeline_type', 'sync_mode', 'schedule_type'];
const selectClass = 'h-9 w-full rounded-md border bg-background px-2.5 text-sm';

export default function PipelinePortfolio({ live, refreshNonce, onStatus }: SurfaceProps) {
  const { t } = useTranslation();
  const [url, setUrl] = useSearchParams();
  const read = (key: string) => url.get(`pf_${key}`) ?? '';
  const dimension = dimensions.includes(read('dimension') as PortfolioDimension) ? read('dimension') as PortfolioDimension : 'system';
  const entity: PortfolioEntity = read('entity') === 'table' ? 'table' : 'pipeline';
  const state = ([...stateOrder] as string[]).includes(read('state')) ? read('state') : '';
  const page = Math.max(1, Math.min(100000, Math.floor(Number(read('page')) || 1)));
  const hours = [24, 168, 720].includes(Number(read('hours'))) ? Number(read('hours')) : 0;
  const params = {
    dimension, entity, state, page, hours,
    system: read('system'), db_type: read('db_type'),
    pipeline_type: ['batch'].includes(read('pipeline_type')) ? read('pipeline_type') : '',
    group: read('group'),
  };
  const [now, setNow] = useState(Date.now);
  useEffect(() => { const id = window.setInterval(() => setNow(Date.now()), 15_000); return () => window.clearInterval(id); }, []);
  const query = usePipelinePortfolio(params, live);
  const data = query.data;
  const stale = observationStale(data?.observed_at, now, query.isError);
  const busy = query.isFetching;
  useEffect(() => { onStatus({ busy, stale, observedAt: data?.observed_at }); }, [busy, stale, data?.observed_at, onStatus]);
  useEffect(() => {
    if (!refreshNonce) return;
    setNow(Date.now());
    void query.refetch();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [refreshNonce]);

  const update = (values: Record<string, string>) => setUrl((previous) => {
    const next = new URLSearchParams(previous);
    next.set('view', 'sync');
    if (!('page' in values)) next.delete('pf_page');
    Object.entries(values).forEach(([key, value]) => (value ? next.set(`pf_${key}`, value) : next.delete(`pf_${key}`)));
    return next;
  });
  const counts = (kind: PortfolioEntity): PortfolioCount | undefined => data?.totals.find((row) => row.entity_kind === kind);
  const pipes = counts('pipeline'); const tables = counts('table');
  const groups = useMemo<GroupRow[]>(() => {
    const result = new Map<string, Partial<Record<PortfolioEntity, PortfolioCount>>>();
    data?.groups.forEach((row) => { const key = row.group_key ?? ''; result.set(key, { ...result.get(key), [row.entity_kind]: row }); });
    return [...result.entries()].sort((a, b) =>
      ((b[1].pipeline?.failed ?? 0) + (b[1].table?.failed ?? 0)) - ((a[1].pipeline?.failed ?? 0) + (a[1].table?.failed ?? 0))
      || a[0].localeCompare(b[0]));
  }, [data]);

  // Drilling moves the reader's attention to the object list, which may be
  // several screens down; without the scroll the click looks like it did
  // nothing at all.
  const drill = (kind: PortfolioEntity, nextState: string, group = '') => {
    update({ entity: kind, state: nextState, group, page: '' });
    const target = document.getElementById('portfolio-details');
    target?.scrollIntoView({ block: 'start', behavior: 'smooth' });
    target?.focus({ preventScroll: true });
  };
  const segments = (kind: PortfolioEntity): StateSegment[] => stateOrder.map((s: PortfolioState) => ({
    key: s, tone: stateTone[s], label: t(`portfolio.states.${s}`),
    count: counts(kind)?.[s] ?? 0, onSelect: () => drill(kind, s),
  }));

  const failed = (pipes?.failed ?? 0) + (tables?.failed ?? 0);
  const filtered = !!(params.system || params.db_type || params.pipeline_type || hours);
  const headline = () => {
    if (query.isLoading) return <Skeleton className="h-12 rounded-xl" />;
    if (query.isError || stale) return <StatusHeadline tone="warning" headline={t(query.isError ? 'dashboardWorkbench.loadError' : 'dashboardWorkbench.stale')}
      action={query.isError ? <button type="button" onClick={() => void query.refetch()}
        className="inline-flex min-h-8 items-center rounded text-sm font-medium underline underline-offset-4 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring">
        {t('common.retry', 'Thử lại')}</button> : undefined} />;
    // Nothing in scope is not "all good": a green "0/0 thành công" read as a pass.
    if ((pipes?.total ?? 0) + (tables?.total ?? 0) === 0) return <StatusHeadline tone="neutral"
      headline={t('portfolio.headlineEmpty', 'Chưa có pipeline hoặc bảng nào trong phạm vi này')} />;
    if (failed > 0) return <StatusHeadline tone="danger"
      headline={t('portfolio.headlineFailed', { count: failed })}
      detail={t('portfolio.headlineFailedDetail', { pipelines: formatNumber(pipes?.failed ?? 0), tables: formatNumber(tables?.failed ?? 0) })}
      action={<button type="button" onClick={() => drill(pipes?.failed ? 'pipeline' : 'table', 'failed')}
        className="inline-flex min-h-8 items-center rounded text-sm font-medium underline underline-offset-4 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring">
        {t('portfolio.viewObjects')}<ArrowRight className="ml-1 h-3.5 w-3.5" /></button>} />;
    return <StatusHeadline tone="success" headline={t('portfolio.headlineClear')}
      detail={t('portfolio.headlineClearDetail', {
        pipelines: formatNumber(pipes?.success ?? 0), pipelineTotal: formatNumber(pipes?.total ?? 0),
        tables: formatNumber(tables?.success ?? 0), tableTotal: formatNumber(tables?.total ?? 0),
      })} />;
  };

  const filter = (key: string, label: string, options: { value: string; label: string }[], value: string) =>
    <label key={key} className="grid min-w-40 flex-1 gap-1 text-xs text-muted-foreground">{label}
      <select className={selectClass} value={value} onChange={(e) => update({ [key]: e.target.value, group: '' })}>
        {options.map((o) => <option key={o.value} value={o.value}>{o.label}</option>)}
      </select>
    </label>;
  const list = (values: (string | undefined)[], all: string) =>
    [{ value: '', label: all }, ...[...new Set(values.filter(Boolean) as string[])].map((v) => ({ value: v, label: v }))];

  return <div className="space-y-4" data-testid="pipeline-portfolio">
    {/* The shell renders the visible page title; repeating it here would be
        visual noise, but the panel still needs a heading to be navigable. */}
    <h2 className="sr-only">{t('portfolio.title')}</h2>
    <div className="flex flex-wrap items-end gap-3 rounded-xl border bg-card p-3">
      {filter('system', t('portfolio.system'), list([...(data?.facets.systems ?? []), params.system], t('portfolio.allSystems')), params.system)}
      {filter('db_type', t('portfolio.db_type'), list([...(data?.facets.db_types ?? []), params.db_type], t('portfolio.allDbTypes')), params.db_type)}
      {filter('hours', t('portfolio.period'), [
        { value: '0', label: t('portfolio.latest') }, { value: '24', label: t('dashboardWorkbench.last24h') },
        { value: '168', label: t('dashboardWorkbench.last7d') }, { value: '720', label: t('portfolio.last30d') }], String(hours))}
      {filtered && <button type="button" onClick={() => update({ system: '', db_type: '', pipeline_type: '', hours: '', group: '' })}
        className="min-h-9 rounded-md px-2 text-xs font-medium text-primary hover:bg-muted focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring">
        {t('dashboardWorkbench.clear')}</button>}
    </div>

    {headline()}

    <Card className="rounded-xl"><CardContent className="p-5">
      <div className="grid gap-6 sm:grid-cols-2 sm:gap-10">
        {(['pipeline', 'table'] as const).map((kind) => <section key={kind} aria-label={t(kind === 'pipeline' ? 'portfolio.pipelinesTotal' : 'portfolio.tablesTotal')}>
          <h3 className="text-xs font-medium text-muted-foreground">{t(kind === 'pipeline' ? 'portfolio.pipelineLevel' : 'portfolio.tableLevel')}</h3>
          {query.isLoading ? <Skeleton className="mt-2 h-9 w-32" /> : <p className="mt-1 flex flex-wrap items-baseline gap-x-2">
            <span className="text-3xl font-semibold tracking-tight tabular-nums">{formatNumber(counts(kind)?.success)}</span>
            <span className="text-sm text-muted-foreground">{t('portfolio.successOfTotal', { total: formatNumber(counts(kind)?.total) })}</span>
          </p>}
          <StateBar className="mt-3" barClassName="h-2.5" segments={segments(kind)} />
        </section>)}
      </div>
      {data && <p className="mt-5 flex flex-wrap gap-x-5 gap-y-1 border-t pt-4 text-xs text-muted-foreground">
        <span>{t('portfolio.verification', { count: pipes?.verified ?? 0 })}</span>
        <span>{t('portfolio.distinctTables', { count: data.distinct_source_tables })}</span>
        <span>{t('portfolio.missingInventory', { count: data.pipelines_without_table_inventory })}</span>
      </p>}
    </CardContent></Card>

    <PortfolioBreakdown groups={groups} dimension={dimension} dimensions={dimensions} loading={query.isLoading} stale={stale}
      onDimension={(value) => update({ dimension: value, group: '' })} onDrill={drill} />

    <PortfolioObjects data={data} loading={query.isLoading} stale={stale} entity={entity} state={state} group={params.group} page={page}
      onChange={(values) => update(values)} />

    <details className="rounded-xl border bg-muted/20 px-4 py-3 text-xs leading-relaxed text-muted-foreground">
      <summary className="min-h-8 cursor-pointer py-1 font-medium">{t('portfolio.definitions')}</summary>
      <p className="mt-2">{t('portfolio.counting')}</p>
      <p className="mt-2">{t('portfolio.periodHelp')}</p>
      <p className="mt-2">{t('portfolio.systemHelp')}</p>
    </details>
  </div>;
}
