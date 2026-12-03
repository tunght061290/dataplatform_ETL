// Cross-pipeline reconciliation grid (Pipelines page → tab Đối soát).
// Mirrors the IngestionList visual pattern: 4 KPI tiles
// (Total / Match / Unmatch / Error) on top with click-to-filter, a row
// of filters (pipeline picker + table search + window), and a table.
//
// Per-pipeline recon tab still exists on the detail page — this is the
// global aggregate. Clicking a row navigates into the per-pipeline view
// so users can see the full SQL + condition for that pipeline.
import { useMemo, useState } from 'react';
import { useNavigate, useSearchParams } from 'react-router-dom';
import { useDebounce } from '@/hooks/useDebounce';
import { useTranslation } from 'react-i18next';
import {
  AlertOctagon,
  AlertTriangle,
  CheckCircle2,
  ExternalLink,
  History,
  Loader2,
  RefreshCw,
  SearchX,
  ShieldCheck,
} from 'lucide-react';

import { Button } from '@/components/ui/button';
import { Card, CardContent } from '@/components/ui/card';
import { EmptyState } from '@/components/ui/empty-state';
import { Input } from '@/components/ui/input';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import {
  Tooltip,
  TooltipContent,
  TooltipProvider,
  TooltipTrigger,
} from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import {
  useGlobalReconciliationLogs,
  usePipelines,
} from '@/hooks/usePipelines';
import type { ReconciliationStatus } from '@/types/pipeline';
import { formatAppDateTime } from '@/lib/formatters';
import { rowLinkProps } from '@/lib/rowLink';

const ANY = '__any__';
const PAGE_SIZE = 50;
type StatusFilter = ReconciliationStatus | typeof ANY;
// 2026-05-26: Batch vs CDC come from different sensors with different cadence
// (event-driven vs T+1 schedule). Operators triaging an overnight delta want
// to see ONE class at a time so the KPI tiles + diff column are apples-to-
// apples — hence a BE-side filter, not a client-side post-filter (otherwise
// the KPI counters would still aggregate both).
type TypeFilter = 'all' | 'batch' | 'snapshot';

const STATUS_BADGE: Record<ReconciliationStatus, string> = {
  OBSERVED: 'bg-blue-50 text-blue-700 border-blue-200 dark:bg-blue-950 dark:text-blue-300 dark:border-blue-800',
  MATCH:
    'bg-emerald-50 text-emerald-700 border-emerald-200 dark:bg-emerald-950 dark:text-emerald-300 dark:border-emerald-800',
  UNMATCH:
    'bg-amber-50 text-amber-700 border-amber-200 dark:bg-amber-950 dark:text-amber-300 dark:border-amber-800',
  ERROR:
    'bg-red-50 text-red-700 border-red-200 dark:bg-red-950 dark:text-red-300 dark:border-red-800',
};

function fmtNum(n: number | null): string {
  if (n == null) return '—';
  return n.toLocaleString('vi-VN');
}

function fmtDateTime(iso: string): string {
  // App timezone, not the viewer's machine: the same log must read the same
  // on every desktop.
  return formatAppDateTime(iso);
}

interface KpiTileProps {
  label: string;
  value: number;
  active: boolean;
  onClick: () => void;
  icon: typeof ShieldCheck;
  tone: 'neutral' | 'success' | 'warning' | 'danger';
}

function KpiTile({ label, value, active, onClick, icon: Icon, tone }: KpiTileProps) {
  const toneCls = {
    neutral: 'text-foreground',
    success: 'text-success',
    warning: 'text-warning',
    danger: 'text-destructive',
  }[tone];
  return (
    <button
      type="button"
      onClick={onClick}
      className={cn(
        'flex items-center gap-3 rounded-lg border bg-card px-3 py-2 text-left transition-all hover:shadow-sm',
        active ? 'ring-2 ring-primary border-primary' : 'border-border',
      )}
    >
      <Icon className={cn('h-4 w-4 shrink-0', toneCls)} />
      <div className="min-w-0">
        <div className="text-[10px] uppercase text-muted-foreground tracking-wide">
          {label}
        </div>
        <div className={cn('text-xl font-semibold tabular leading-tight', toneCls)}>
          {value.toLocaleString('vi-VN')}
        </div>
      </div>
    </button>
  );
}

export default function ReconciliationListView() {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const [searchParams] = useSearchParams();

  const [statusFilter, setStatusFilter] = useState<StatusFilter>(ANY);
  const [pipelineFilter, setPipelineFilter] = useState<string>(
    searchParams.get('pipeline_id') || ANY,
  );
  const [typeFilter, setTypeFilter] = useState<TypeFilter>('all');
  const [tableSearch, setTableSearch] = useState('');
  const [days, setDays] = useState<number>(30);
  const [page, setPage] = useState(1);

  // Pipelines dropdown (page_size large enough for one deployment; past 100
  // pipelines switch to an async search like Connections).
  const pipelinesQ = usePipelines({ page: 1, page_size: 100 });

  // Auto-poll cadence chọn 30s vì recon sensor cadence (event-driven sau ingest
  // + grace delay) là phút-scale, không phải giây — 5s như Batch list sẽ thừa
  // và gây query load không cần thiết trên reconciliation_log.
  // Debounced: each keystroke in the table box used to fire a request.
  const debouncedTable = useDebounce(tableSearch.trim(), 300);
  const recon = useGlobalReconciliationLogs(
    {
      status: statusFilter !== ANY ? (statusFilter as ReconciliationStatus) : undefined,
      pipeline_id: pipelineFilter !== ANY ? pipelineFilter : undefined,
      pipeline_type: typeFilter === 'all' ? undefined : typeFilter,
      table: debouncedTable || undefined,
      days,
      page,
      size: PAGE_SIZE,
    },
    { refetchIntervalMs: 30_000 },
  );

  const items = recon.data?.items ?? [];
  const summary = recon.data?.summary ?? { total: 0, match: 0, unmatch: 0, error: 0 };
  const total = recon.data?.total ?? 0;
  const totalPages = Math.max(1, Math.ceil(total / PAGE_SIZE));

  const pipelineNameMap = useMemo(() => {
    const m = new Map<string, string>();
    for (const p of pipelinesQ.data?.items ?? []) m.set(p.id, p.name);
    return m;
  }, [pipelinesQ.data]);

  const setStatus = (s: StatusFilter) => {
    setStatusFilter(s);
    setPage(1);
  };

  // For the pipeline link in the row — point at the Reconciliation tab so
  // the user lands directly on the full per-pipeline grid + config (with
  // SQL/condition fields visible) without an extra click.
  const reconHref = (pipelineId: string, pipelineType?: string) =>
    pipelineType?.toLowerCase() === 'snapshot'
      ? `/pipelines/${pipelineId}`
      : `/pipelines/${pipelineId}?tab=reconciliation`;

  return (
    <div className="space-y-3">
      {/* KPI tile strip — counts invariant under status tile click, only
          item rows re-filter. Click again to clear. */}
      <div className="grid grid-cols-2 gap-2 sm:grid-cols-4">
        <KpiTile
          label={t('pipelines.recon.kpi.total', 'Tổng')}
          value={summary.total}
          active={statusFilter === ANY}
          onClick={() => setStatus(ANY)}
          icon={ShieldCheck}
          tone="neutral"
        />
        <KpiTile
          label={t('pipelines.recon.kpi.match', 'Khớp')}
          value={summary.match}
          active={statusFilter === 'MATCH'}
          onClick={() => setStatus(statusFilter === 'MATCH' ? ANY : 'MATCH')}
          icon={CheckCircle2}
          tone="success"
        />
        <KpiTile
          label={t('pipelines.recon.kpi.unmatch', 'Lệch')}
          value={summary.unmatch}
          active={statusFilter === 'UNMATCH'}
          onClick={() => setStatus(statusFilter === 'UNMATCH' ? ANY : 'UNMATCH')}
          icon={AlertTriangle}
          tone="warning"
        />
        <KpiTile
          label={t('pipelines.recon.kpi.error', 'Lỗi')}
          value={summary.error}
          active={statusFilter === 'ERROR'}
          onClick={() => setStatus(statusFilter === 'ERROR' ? ANY : 'ERROR')}
          icon={AlertOctagon}
          tone="danger"
        />
      </div>

      <div className="flex flex-wrap items-center gap-2">
        {/* All / Batch / thư mục snapshot segmented control. */}
        <div className="inline-flex rounded-md border bg-card p-0.5">
          {(['all', 'batch', 'snapshot'] as const).map((v) => (
            <button
              key={v}
              type="button"
              onClick={() => {
                setTypeFilter(v);
                setPage(1);
              }}
              className={cn(
                'px-3 py-1 text-xs font-medium rounded transition',
                typeFilter === v
                  ? 'bg-primary text-primary-foreground'
                  : 'text-muted-foreground hover:text-foreground',
              )}
            >
              {v === 'all'
                ? t('pipelines.recon.filter.typeAll', 'Tất cả')
                : v === 'batch'
                  ? t('pipelines.recon.filter.typeBatch', 'Batch')
                  : 'Thư mục snapshot'}
            </button>
          ))}
        </div>

        <Select
          value={pipelineFilter}
          onValueChange={(v: string) => {
            setPipelineFilter(v);
            setPage(1);
          }}
        >
          <SelectTrigger className="w-64">
            <SelectValue placeholder={t('pipelines.recon.filter.pipeline', 'Tất cả pipeline')} />
          </SelectTrigger>
          <SelectContent>
            <SelectItem value={ANY}>
              {t('pipelines.recon.filter.pipelineAll', 'Tất cả pipeline')}
            </SelectItem>
            {(pipelinesQ.data?.items ?? []).map((p: any) => (
              <SelectItem key={p.id} value={p.id}>
                {p.name}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>

        <Input
          value={tableSearch}
          onChange={(e) => {
            setTableSearch(e.target.value);
            setPage(1);
          }}
          placeholder={t('pipelines.recon.filter.tablePlaceholder', 'Tìm theo tên bảng…')}
          className="w-56"
        />

        <Select
          value={String(days)}
          onValueChange={(v: string) => {
            setDays(Number(v));
            setPage(1);
          }}
        >
          <SelectTrigger className="w-32">
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            <SelectItem value="7">{t('pipelines.recon.filter.days7', '7 ngày')}</SelectItem>
            <SelectItem value="30">{t('pipelines.recon.filter.days30', '30 ngày')}</SelectItem>
            <SelectItem value="90">{t('pipelines.recon.filter.days90', '90 ngày')}</SelectItem>
          </SelectContent>
        </Select>

        <div className="ml-auto flex items-center gap-2">
          <span className="text-xs text-muted-foreground">
            {t('pipelines.recon.totalRows', '{{count}} dòng', { count: total })}
          </span>
          <TooltipProvider delayDuration={300}>
            <Tooltip>
              <TooltipTrigger asChild>
                <Button
                  variant="ghost"
                  size="icon"
                  className="h-8 w-8"
                  onClick={() => recon.refetch()}
                  disabled={recon.isFetching}
                  aria-label={t('common.refresh', { defaultValue: 'Refresh' })}
                >
                  <RefreshCw
                    className={cn('h-4 w-4', recon.isFetching && 'animate-spin')}
                  />
                </Button>
              </TooltipTrigger>
              <TooltipContent>
                {t('pipelines.recon.autoRefreshHint', {
                  defaultValue:
                    'Tự cập nhật mỗi 30 giây. Click để làm mới ngay.',
                })}
              </TooltipContent>
            </Tooltip>
          </TooltipProvider>
        </div>
      </div>

      <Card>
        <CardContent className="p-0">
          {recon.isLoading ? (
            <div className="p-8 text-center text-sm text-muted-foreground">
              <Loader2 className="inline h-4 w-4 mr-2 animate-spin" />
              {t('common.loading')}
            </div>
          ) : items.length === 0 ? (
            statusFilter !== ANY ||
            pipelineFilter !== ANY ||
            typeFilter !== 'all' ||
            tableSearch.trim() !== '' ||
            days !== 30 ? (
              <EmptyState
                icon={SearchX}
                title={t('common.noMatchTitle')}
                description={t('common.noMatchHint')}
                action={
                  <Button
                    size="sm"
                    variant="outline"
                    onClick={() => {
                      setStatusFilter(ANY);
                      setPipelineFilter(ANY);
                      setTypeFilter('all');
                      setTableSearch('');
                      setDays(30);
                      setPage(1);
                    }}
                  >
                    {t('common.clearFilters')}
                  </Button>
                }
              />
            ) : (
              <EmptyState
                icon={History}
                title={t('pipelines.recon.emptyTitle', 'Chưa có bản ghi đối soát')}
                description={t(
                  'pipelines.recon.emptyDescription',
                  'Bật đối soát trong từng pipeline để bắt đầu ghi log. Mỗi lần sensor chạy sẽ thêm 1 dòng vào đây.',
                )}
              />
            )
          ) : (
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead className="w-[140px]">
                    {t('pipelines.recon.col.time', 'Thời điểm')}
                  </TableHead>
                  <TableHead>
                    {t('pipelines.recon.col.pipeline', 'Pipeline')}
                  </TableHead>
                  <TableHead>
                    {t('pipelines.recon.col.table', 'Bảng')}
                  </TableHead>
                  <TableHead className="w-[100px]">
                    {t('pipelines.recon.col.status', 'Trạng thái')}
                  </TableHead>
                  <TableHead className="text-right">
                    {t('pipelines.recon.col.source', 'Nguồn')}
                  </TableHead>
                  <TableHead className="text-right">
                    {t('pipelines.recon.col.dest', 'Đích')}
                  </TableHead>
                  <TableHead className="text-right">
                    {t('pipelines.recon.col.diff', 'Lệch')}
                  </TableHead>
                  <TableHead className="text-right w-[90px]">
                    {t('pipelines.recon.col.duration', 'Thời gian')}
                  </TableHead>
                  <TableHead className="w-12" />
                </TableRow>
              </TableHeader>
              <TableBody>
                {items.map((row: any) => (
                  <TableRow
                    key={row.id}
                    className="group cursor-pointer hover:bg-muted/30 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
                    {...rowLinkProps(reconHref(row.pipeline_id, row.pipeline_type), navigate)}
                  >
                    <TableCell className="font-mono text-xs">
                      {fmtDateTime(row.log_time)}
                    </TableCell>
                    <TableCell>
                      <div className="font-medium text-sm flex items-center gap-1.5">
                        <span className="truncate">
                          {row.pipeline_name ||
                            pipelineNameMap.get(row.pipeline_id) ||
                            row.pipeline_id.slice(0, 8)}
                        </span>
                        {row.pipeline_type === 'snapshot' && (
                          <span className="inline-flex items-center rounded border border-teal-200 bg-teal-50 px-1.5 py-0 text-[10px] font-medium text-teal-700 dark:border-teal-800 dark:bg-teal-950 dark:text-teal-300">
                            SNAPSHOT
                          </span>
                        )}
                      </div>
                    </TableCell>
                    <TableCell className="text-sm font-mono min-w-[240px]">
                      <div className="text-[12px] leading-tight space-y-0.5">
                        <div className="break-all text-foreground">
                          {row.table_name}
                        </div>
                        {/* [2026-06-25] Hiển thị bảng đích Iceberg song song
                            với source để operator biết đang chấm cặp nào. */}
                        {row.sink_table && (
                          <div className="text-[11px] text-muted-foreground break-all">
                            <span className="text-muted-foreground/60">↳ </span>
                            {row.sink_table}
                          </div>
                        )}
                      </div>
                    </TableCell>
                    <TableCell>
                      <span
                        className={cn(
                          'inline-flex items-center rounded border px-2 py-0.5 text-[11px] font-medium',
                          STATUS_BADGE[row.status as ReconciliationStatus] ?? '',
                        )}
                      >
                        {row.status}
                      </span>
                    </TableCell>
                    <TableCell className="text-right font-mono text-xs">
                      {fmtNum(row.count_source)}
                    </TableCell>
                    <TableCell className="text-right font-mono text-xs">
                      {fmtNum(row.count_dest)}
                    </TableCell>
                    {/* Same color convention as per-pipeline grid: red↓ for
                        loss, green↑ for gain, neutral for zero/null. */}
                    <TableCell
                      className={cn(
                        'text-right font-mono text-xs',
                        row.diff_count != null && row.diff_count < 0 && 'text-destructive',
                        // More rows at the target than the source is a
                        // problem (duplicates), not a success.
                        row.diff_count != null && row.diff_count > 0 && 'text-warning-fg',
                      )}
                    >
                      {row.diff_count != null && row.diff_count < 0
                        ? `${fmtNum(row.diff_count)} \u2193`
                        : row.diff_count != null && row.diff_count > 0
                          ? `+${fmtNum(row.diff_count)} \u2191`
                          : fmtNum(row.diff_count)}
                    </TableCell>
                    <TableCell className="text-right font-mono text-xs text-muted-foreground">
                      {row.duration_ms == null ? '—' : `${row.duration_ms}ms`}
                    </TableCell>
                    <TableCell className="text-right opacity-40 group-hover:opacity-100 focus-within:opacity-100 transition">
                      <ExternalLink className="inline h-3.5 w-3.5 text-muted-foreground" />
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          )}
        </CardContent>
      </Card>

      {totalPages > 1 && (
        <div className="flex items-center justify-end gap-2 text-xs text-muted-foreground">
          <span>
            {t('common.pageInfo', 'Trang {{page}}/{{total}}', {
              page,
              total: totalPages,
            })}
          </span>
          <Button
            variant="outline"
            size="sm"
            disabled={page <= 1}
            onClick={() => setPage((p) => Math.max(1, p - 1))}
          >
            {t('common.prev', 'Trước')}
          </Button>
          <Button
            variant="outline"
            size="sm"
            disabled={page >= totalPages}
            onClick={() => setPage((p) => Math.min(totalPages, p + 1))}
          >
            {t('common.next', 'Sau')}
          </Button>
        </div>
      )}
    </div>
  );
}
