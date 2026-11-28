import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Skeleton } from '@/components/ui/skeleton';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { cn } from '@/lib/utils';
import { formatNumber } from '@/lib/formatters';
import type { PortfolioCount, PortfolioDimension, PortfolioEntity } from '@/hooks/usePipelinePortfolio';

const PAGE = 12;
export type GroupRow = [string, Partial<Record<PortfolioEntity, PortfolioCount>>];

interface Props {
  groups: GroupRow[];
  dimension: PortfolioDimension;
  dimensions: PortfolioDimension[];
  loading: boolean;
  stale: boolean;
  onDimension: (value: PortfolioDimension) => void;
  onDrill: (kind: PortfolioEntity, state: string, group: string) => void;
}

/** Counts per dimension, with the two object levels kept visually apart.
 *
 * Six same-looking numeric columns read as one undifferentiated block, so the
 * pipeline and table groups get a spanning header and a divider — the reader
 * can then aim at a half of the table instead of counting columns. Zeros stay
 * plain text: a link that leads to an empty list is a promise the table cannot
 * keep, and making every cell blue removes the contrast that makes a non-zero
 * failure count jump out. */
export default function PortfolioBreakdown({ groups, dimension, dimensions, loading, stale, onDimension, onDrill }: Props) {
  const { t } = useTranslation();
  const [page, setPage] = useState(1);
  const pages = Math.max(1, Math.ceil(groups.length / PAGE));
  const current = Math.min(page, pages);
  const columns = (['pipeline', 'table'] as const).flatMap((kind) => (['', 'success', 'failed'] as const).map((state) => ({ kind, state })));

  const cell = (row: GroupRow[1], kind: PortfolioEntity, state: string, group: string) => {
    const count = state ? (row[kind]?.[state as 'success' | 'failed'] ?? 0) : (row[kind]?.total ?? 0);
    const label = t(`portfolio.${kind === 'pipeline' ? 'pipelines' : 'tables'}${state === 'success' ? 'Successful' : state === 'failed' ? 'Failed' : 'Total'}`);
    if (!count) return <span className="text-muted-foreground/50">0</span>;
    return <button type="button" onClick={() => onDrill(kind, state, group)} aria-label={`${label}: ${group} (${count})`}
      className={cn('min-h-8 rounded px-1.5 font-medium tabular-nums underline-offset-4 hover:bg-muted hover:underline focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring',
        state === 'failed' ? 'text-danger-fg' : state === 'success' ? 'text-success-fg' : 'text-foreground')}>
      {formatNumber(count)}
    </button>;
  };

  return <Card className="rounded-xl">
    <CardHeader className="flex flex-row flex-wrap items-center justify-between gap-3 pb-4">
      <CardTitle className="text-base">{t('portfolio.breakdown')}</CardTitle>
      <label className="flex flex-wrap items-center gap-2 text-xs text-muted-foreground">{t('portfolio.groupBy')}
        <select className="h-9 max-w-full rounded-md border bg-background px-2.5 text-sm" value={dimension} onChange={(e) => { setPage(1); onDimension(e.target.value as PortfolioDimension); }}>
          {dimensions.map((d) => <option key={d} value={d}>{t(`portfolio.${d}`)}</option>)}
        </select>
      </label>
    </CardHeader>
    <CardContent className="px-0 pb-0">
      {loading ? <div className="px-6 pb-6"><Skeleton className="h-40" /></div>
        : groups.length === 0
          ? <p className="px-6 pb-6 text-sm text-muted-foreground">{t(stale ? 'dashboardWorkbench.unverified' : 'portfolio.noObjects')}</p>
          : <Table className="min-w-[640px]">
              <TableHeader>
                <TableRow className="hover:bg-transparent">
                  <TableHead rowSpan={2} className="h-auto w-[30%] px-4 py-2 align-bottom text-xs">{t(`portfolio.${dimension}`)}</TableHead>
                  <TableHead colSpan={3} className="h-auto border-l px-4 py-2 text-center text-xs font-semibold text-foreground">Pipeline</TableHead>
                  <TableHead colSpan={3} className="h-auto border-l px-4 py-2 text-center text-xs font-semibold text-foreground">{t('portfolio.table')}</TableHead>
                </TableRow>
                <TableRow className="hover:bg-transparent">
                  {columns.map(({ kind, state }, index) => <TableHead key={`${kind}-${state}`}
                    className={cn('h-auto px-2 py-2 text-right text-xs font-normal', index % 3 === 0 && 'border-l')}>
                    {t(state === 'success' ? 'portfolio.colSuccess' : state === 'failed' ? 'portfolio.colFailed' : 'portfolio.colTotal')}
                  </TableHead>)}
                </TableRow>
              </TableHeader>
              <TableBody>
                {groups.slice((current - 1) * PAGE, current * PAGE).map(([key, row]) => <TableRow key={key}>
                  <TableCell className="max-w-64 break-words px-4 py-2.5 text-sm font-medium [overflow-wrap:anywhere]">{key}</TableCell>
                  {columns.map(({ kind, state }, index) => <TableCell key={`${kind}-${state}`}
                    className={cn('px-2 py-2.5 text-right text-sm', index % 3 === 0 && 'border-l')}>
                    {cell(row, kind, state, key)}
                  </TableCell>)}
                </TableRow>)}
              </TableBody>
            </Table>}
      {groups.length > PAGE && <div className="flex items-center justify-end gap-3 border-t bg-muted/20 px-4 py-3 text-xs text-muted-foreground">
        <Button variant="outline" size="sm" disabled={current === 1} onClick={() => setPage(current - 1)}>{t('dashboardWorkbench.previous')}</Button>
        <span className="tabular-nums">{current} / {pages}</span>
        <Button variant="outline" size="sm" disabled={current >= pages} onClick={() => setPage(current + 1)}>{t('dashboardWorkbench.next')}</Button>
      </div>}
    </CardContent>
  </Card>;
}
