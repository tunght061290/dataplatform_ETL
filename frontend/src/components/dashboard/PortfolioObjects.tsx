import { Link } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import { ArrowRight } from 'lucide-react';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Skeleton } from '@/components/ui/skeleton';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { formatAppDateTime, formatNumber } from '@/lib/formatters';
import { issueRunUrl } from '@/hooks/useDashboard';
import { useAuthStore } from '@/stores/authStore';
import { hasRole } from '@/lib/roles';
import { portfolioStates, type Portfolio, type PortfolioEntity, type PortfolioItem } from '@/hooks/usePipelinePortfolio';
import { stateTone, toneBadge } from './portfolioState';

const selectClass = 'h-9 max-w-full rounded-md border bg-background px-2.5 text-sm';

function objectUrl(item: PortfolioItem) {
  if (item.run_id) return issueRunUrl({ ...item, run_id: item.run_id });
  return `/pipelines/${item.pipeline_id}`;
}

interface Props {
  data?: Portfolio;
  loading: boolean;
  stale: boolean;
  entity: PortfolioEntity;
  state: string;
  group: string;
  page: number;
  onChange: (values: Record<string, string>) => void;
}

/** The matching objects, as a table rather than a stack of cards.
 *
 * Every object carries the same five facts, so a card each spends ~95px on
 * what a row says in ~52px and forces the eye to re-find the status badge on
 * every item. Databricks job runs, Fivetran connectors and Airbyte connections
 * are all tables for exactly this reason. The error message stays on its own
 * line under the name — it is the one field that varies in length. */
export default function PortfolioObjects({ data, loading, stale, entity, state, group, page, onChange }: Props) {
  const canOpenPipelines = hasRole(useAuthStore((st) => st.user), 'admin', 'de');
  const { t } = useTranslation();
  const pages = Math.max(1, Math.ceil((data?.detail_total ?? 0) / 10));
  return <Card className="rounded-xl" data-testid="portfolio-details">
    <CardHeader className="gap-3 pb-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <CardTitle id="portfolio-details" tabIndex={-1} className="flex items-center gap-2 text-base">
          {t('portfolio.details')}
          {data && <Badge variant="secondary" className="tabular-nums">{formatNumber(data.detail_total)}</Badge>}
        </CardTitle>
        <div className="flex flex-wrap items-center gap-2">
          <select aria-label={t('portfolio.entity')} className={selectClass} value={entity} onChange={(e) => onChange({ entity: e.target.value })}>
            <option value="pipeline">Pipeline</option>
            <option value="table">{t('portfolio.table')}</option>
          </select>
          <select aria-label={t('portfolio.state')} className={selectClass} value={state} onChange={(e) => onChange({ state: e.target.value })}>
            <option value="">{t('portfolio.allStates')}</option>
            {portfolioStates.map((s) => <option key={s} value={s}>{t(`portfolio.states.${s}`)}</option>)}
          </select>
          {group && <Button variant="outline" size="sm" onClick={() => onChange({ group: '' })}>{group} ×</Button>}
        </div>
      </div>
    </CardHeader>
    <CardContent className="px-0 pb-0">
      {loading ? <div className="px-6 pb-6"><Skeleton className="h-40" /></div>
        : !data || data.items.length === 0
          ? <p className="px-6 pb-6 text-sm text-muted-foreground">{t(stale || !data ? 'dashboardWorkbench.unverified' : 'portfolio.noObjects')}</p>
          : <Table>
              <TableHeader>
                <TableRow className="hover:bg-transparent">
                  <TableHead className="px-4 text-xs">{t('portfolio.objectColumn')}</TableHead>
                  <TableHead className="hidden px-4 text-xs lg:table-cell">{t('portfolio.sourceColumn')}</TableHead>
                  <TableHead className="hidden px-4 text-xs sm:table-cell">{t('portfolio.state')}</TableHead>
                  <TableHead className="hidden px-4 text-right text-xs sm:table-cell">{t('dashboardWorkbench.observed')}</TableHead>
                  <TableHead className="px-4 text-right text-xs"><span className="sr-only">{t('portfolio.openPipeline')}</span></TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {data.items.map((item) => {
                  const tone = stateTone[item.state];
                  return <TableRow key={item.entity_id}>
                    <TableCell className="max-w-sm px-4 py-3 align-top">
                      <span className="block break-words text-sm font-medium [overflow-wrap:anywhere]">
                        {item.table_name ? [item.table_schema, item.table_name].filter(Boolean).join('.') : item.pipeline_name}
                      </span>
                      {item.table_name && <span className="mt-0.5 block break-all text-xs text-muted-foreground">{item.pipeline_name}</span>}
                      <span className="mt-0.5 block break-all text-xs text-muted-foreground lg:hidden">{item.connection} · {item.db_type} · {item.pipeline_type}</span>
                      {item.verified && <span className="mt-0.5 block text-xs text-success-fg sm:hidden">{t('portfolio.verifiedBadge')}</span>}
                      {item.error_message && <span className="mt-1 line-clamp-2 block break-words text-xs text-danger-fg [overflow-wrap:anywhere]">{item.error_message}</span>}
                      <span className="mt-1.5 flex flex-wrap items-center gap-x-2 sm:hidden">
                        <Badge variant={toneBadge[tone]} className="whitespace-normal text-left">{t(`portfolio.states.${item.state}`)}</Badge>
                        <span className="text-xs tabular-nums text-muted-foreground">{item.observed_at ? formatAppDateTime(item.observed_at) : t('portfolio.noObservation')}</span>
                      </span>
                    </TableCell>
                    <TableCell className="hidden max-w-48 px-4 py-3 align-top text-xs text-muted-foreground lg:table-cell">
                      <span className="block break-all">{item.connection}</span>
                      <span className="block break-all">{item.db_type} · {item.pipeline_type}</span>
                    </TableCell>
                    <TableCell className="hidden px-4 py-3 align-top sm:table-cell">
                      <Badge variant={toneBadge[tone]} className="whitespace-normal text-left">{t(`portfolio.states.${item.state}`)}</Badge>
                      {item.verified && <span className="mt-1 block text-xs text-success-fg">{t('portfolio.verifiedBadge')}</span>}
                    </TableCell>
                    <TableCell className="hidden px-4 py-3 text-right align-top text-xs tabular-nums text-muted-foreground sm:table-cell">
                      {item.observed_at ? formatAppDateTime(item.observed_at) : t('portfolio.noObservation')}
                    </TableCell>
                    <TableCell className="px-4 py-3 text-right align-top">
                      {canOpenPipelines && <Button variant="ghost" size="sm" asChild>
                        <Link to={objectUrl(item)} aria-label={`${t(!item.run_id ? 'portfolio.openPipeline' : 'dashboardWorkbench.openRun')}: ${item.table_name ?? item.pipeline_name}`}>
                          <span className="hidden xl:inline">{t(!item.run_id ? 'portfolio.openPipeline' : 'dashboardWorkbench.openRun')}</span>
                          <ArrowRight className="h-4 w-4" />
                        </Link>
                      </Button>}
                    </TableCell>
                  </TableRow>;
                })}
              </TableBody>
            </Table>}
      {data && <div className="flex flex-wrap items-center justify-between gap-3 border-t bg-muted/20 px-4 py-3 text-xs text-muted-foreground">
        <span>{t('portfolio.resultCount', { shown: data.items.length, total: data.detail_total })}</span>
        <div className="flex items-center gap-2">
          <Button variant="outline" size="sm" disabled={page <= 1} onClick={() => onChange({ page: String(page - 1) })}>{t('dashboardWorkbench.previous')}</Button>
          <span className="tabular-nums">{page} / {pages}</span>
          <Button variant="outline" size="sm" disabled={page >= pages} onClick={() => onChange({ page: String(page + 1) })}>{t('dashboardWorkbench.next')}</Button>
        </div>
      </div>}
    </CardContent>
  </Card>;
}
