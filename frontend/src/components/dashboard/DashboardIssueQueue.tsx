import { useEffect, useState } from 'react';
import { Link } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import { AlertTriangle, ArrowRight, CheckCircle2, Search } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Badge } from '@/components/ui/badge';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Dialog, DialogTrigger, DialogContent, DialogHeader, DialogTitle, DialogDescription } from '@/components/ui/dialog';
import { Skeleton } from '@/components/ui/skeleton';
import { formatAppDateTime, formatRelative } from '@/lib/formatters';
import { issueRunUrl, type DashboardIssues, type DashboardIssue } from '@/hooks/useDashboard';
import { useAuthStore } from '@/stores/authStore';
import { hasRole } from '@/lib/roles';

interface Props {
  data?: DashboardIssues;
  loading: boolean;
  stale: boolean;
  error: boolean;
  search: string;
  kind: string;
  page: number;
  onSearch: (value: string) => void;
  onKind: (value: string) => void;
  onPage: (value: number) => void;
  onClear: () => void;
  retry: () => void;
  onInteracting: (value: boolean) => void;
}
export default function DashboardIssueQueue(p: Props) {
  const {t} = useTranslation();
  // Pipeline pages are admin/DE only — a DA sees the evidence but no link
  // that would land on a page their role cannot open.
  const canOpenPipelines = hasRole(useAuthStore((s) => s.user), 'admin', 'de');
  const [search, setSearch] = useState(p.search);
  useEffect(() => setSearch(p.search), [p.search]);
  const [openIssue, setOpenIssue] = useState<string | null>(null);
  const total = p.data?.total ?? 0;
  const pages = Math.max(1, Math.ceil(total / 6));
  const qualified = (row: DashboardIssue) => [row.source_schema, row.source_table].filter(Boolean).join('.');
  return <Card className="overflow-hidden rounded-xl" data-testid="dashboard-issues"
    onFocusCapture={() => p.onInteracting(true)}
    onBlurCapture={e => {if (!e.currentTarget.contains(e.relatedTarget as Node) && !openIssue) p.onInteracting(false);}}>
    <CardHeader className="pb-4"><CardTitle id="dashboard-issues-title" tabIndex={-1} className="flex items-center gap-2 text-base">
      {t('dashboardWorkbench.queueTitle')}
      {p.data && <Badge variant="secondary" className="tabular-nums">{total.toLocaleString()}</Badge>}
    </CardTitle></CardHeader>
    <form className="flex flex-wrap gap-2 border-y bg-muted/20 px-4 py-3 sm:px-6" onSubmit={e => {e.preventDefault();p.onSearch(search);}}>
      <div className="relative min-w-40 flex-1"><Search className="pointer-events-none absolute left-3 top-3 h-4 w-4 text-muted-foreground" aria-hidden/>
        <Input aria-label={t('dashboardWorkbench.searchLabel')} placeholder={t('dashboardWorkbench.searchPlaceholder')} value={search} onChange={e => setSearch(e.target.value)} className="h-10 pl-9" maxLength={200}/></div>
      <Button type="submit" variant="outline" className="h-10">{t('dashboardWorkbench.search')}</Button>
      <select aria-label={t('dashboardWorkbench.kindLabel')} className="h-10 max-w-full rounded-md border bg-background px-3 text-sm" value={p.kind} onChange={e => p.onKind(e.target.value)}>
        <option value="all">{t('dashboardWorkbench.allIssues')}</option><option value="table">{t('dashboardWorkbench.tableIssue')}</option><option value="pipeline">{t('dashboardWorkbench.pipelineIssue')}</option>
      </select>
    </form>
    {(p.error || (p.data && p.stale)) && <div role="status" className="flex flex-wrap items-center gap-2 border-b bg-warning-bg px-6 py-3 text-sm text-warning-fg"><AlertTriangle className="h-4 w-4 shrink-0"/>
      <span className="flex-1">{t(p.error ? 'dashboardWorkbench.loadError' : 'dashboardWorkbench.stale')}{p.data && <> · {formatAppDateTime(p.data.observed_at)}</>}</span>
      <Button variant="outline" size="sm" onClick={p.retry}>{t('common.retry')}</Button></div>}
    {p.loading ? <CardContent className="space-y-4 pt-5"><Skeleton className="h-24"/><Skeleton className="h-24"/></CardContent> : !p.data ?
      <p className="px-6 py-10 text-center text-sm text-muted-foreground">{t('dashboardWorkbench.unverified')}</p> : p.data.items.length === 0 ?
      <div className="px-6 py-10 text-center">
        {!p.stale && !p.search && p.kind === 'all' && p.page <= pages && <CheckCircle2 className="mx-auto mb-3 h-6 w-6 text-success"/>}
        <p className="font-medium">{t(p.stale ? 'dashboardWorkbench.unverified' : p.search || p.kind !== 'all' || p.page > pages ? 'dashboardWorkbench.noMatches' : 'dashboardWorkbench.noFailures')}</p>
        <p className="mt-2 text-xs text-muted-foreground">{t('dashboardWorkbench.notDataGuarantee')}</p>
        {(p.search || p.kind !== 'all') && <Button variant="link" onClick={() => {setSearch('');p.onClear();}}>{t('dashboardWorkbench.clear')}</Button>}
      </div> : <div className="divide-y">{p.data.items.map(row => <article key={row.id} className="px-4 py-3.5 sm:px-6">
        <div className="flex flex-wrap items-start justify-between gap-x-3 gap-y-1.5">
          <div className="flex min-w-0 flex-1 flex-wrap items-center gap-2">
            <Badge variant="danger" className="shrink-0">{t(`dashboardWorkbench.${row.kind === 'table' ? 'tableIssue' : 'pipelineIssue'}`)}</Badge>
            <h3 className="min-w-0 break-words text-sm font-semibold [overflow-wrap:anywhere]">{row.source_table ? qualified(row) : row.pipeline_name}</h3>
          </div>
          <Dialog open={openIssue === row.id} onOpenChange={open => {setOpenIssue(open ? row.id : null);p.onInteracting(open);}}>
            <DialogTrigger asChild><Button size="sm" variant="outline" className="shrink-0 text-primary" aria-label={`${t('dashboardWorkbench.evidence')}: ${qualified(row) || row.pipeline_name}`}>{t('dashboardWorkbench.evidence')}<ArrowRight className="ml-2 h-3.5 w-3.5"/></Button></DialogTrigger>
            <DialogContent className="max-h-[90dvh] max-w-2xl overflow-y-auto"><DialogHeader><DialogTitle className="break-words pr-5 leading-relaxed [overflow-wrap:anywhere]">{qualified(row) || row.pipeline_name}</DialogTitle><DialogDescription>{t('dashboardWorkbench.evidenceDescription')}</DialogDescription></DialogHeader>
              <dl className="grid grid-cols-[auto_minmax(0,1fr)] gap-x-4 gap-y-3 text-sm"><dt className="text-muted-foreground">Pipeline</dt><dd className="break-all">{row.pipeline_name}</dd>
                <dt className="text-muted-foreground">Run ID</dt><dd className="break-all font-mono text-xs">{row.run_id}</dd>
                <dt className="text-muted-foreground">{t('dashboardWorkbench.owner')}</dt><dd>{row.owner || t('dashboardWorkbench.noOwner')}</dd>
                <dt className="text-muted-foreground">{t('dashboardWorkbench.observed')}</dt><dd>{formatAppDateTime(row.observed_at)}</dd>
                {row.sink_table && <><dt className="text-muted-foreground">{t('dashboardWorkbench.target')}</dt><dd className="break-all font-mono text-xs">{row.sink_table}</dd></>}
              </dl>
              <div className="rounded-lg border border-danger-border bg-danger-bg p-4"><h4 className="mb-2 text-sm font-semibold text-danger-fg">{t('dashboardWorkbench.recordedError')}</h4><pre className="max-h-56 overflow-y-auto whitespace-pre-wrap break-words text-xs text-danger-fg [overflow-wrap:anywhere]">{row.error_message || t('dashboardWorkbench.noErrorDetail')}</pre></div>
              <p className="text-sm leading-relaxed text-muted-foreground">{t('dashboardWorkbench.nextAction')}</p>
              {canOpenPipelines && <Button asChild><Link to={issueRunUrl(row)}>{t('dashboardWorkbench.openRun')}<ArrowRight className="ml-2 h-4 w-4"/></Link></Button>}
            </DialogContent>
          </Dialog>
        </div>
        <p className="mt-2 line-clamp-2 break-words text-sm text-muted-foreground [overflow-wrap:anywhere]">{row.error_message || t('dashboardWorkbench.noErrorDetail')}</p>
        <p className="mt-1.5 flex flex-wrap gap-x-2 text-xs text-muted-foreground">
          {row.source_table && <span className="break-all font-mono">{row.pipeline_name}</span>}
          {row.source_table && <span aria-hidden>·</span>}
          <span>{t('dashboardWorkbench.owner')}: {row.owner || t('dashboardWorkbench.noOwner')}</span>
          <span aria-hidden>·</span>
          <span title={formatAppDateTime(row.observed_at)}>{formatRelative(row.observed_at)}</span>
        </p>
      </article>)}</div>}
    {p.data && <div className="flex flex-wrap items-center justify-between gap-3 border-t bg-muted/20 px-4 py-3 text-xs text-muted-foreground sm:px-6">
      <span>{t('dashboardWorkbench.resultCount', {shown: p.data.items.length, total})}</span><div className="flex items-center gap-2">
        <Button variant="outline" size="sm" disabled={p.page <= 1} onClick={() => p.onPage(p.page - 1)}>{t('dashboardWorkbench.previous')}</Button><span>{p.page} / {pages}</span><Button variant="outline" size="sm" disabled={p.page >= pages} onClick={() => p.onPage(p.page + 1)}>{t('dashboardWorkbench.next')}</Button>
      </div></div>}
  </Card>;
}
