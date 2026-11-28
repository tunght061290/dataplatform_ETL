// [FINAL_BATCH 18+21+64 observability 2026-08-17] Admin dashboard for
// the per-source-table planner state fed by finalize_hooks.record_run
// _samples after each successful pipeline_table_run.  Ops watches this
// to verify the EWMA is stabilising + the adaptive-DOP controller is
// promoting when source has headroom.
import { useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useQuery } from '@tanstack/react-query';
import { Activity, RefreshCw } from 'lucide-react';
import api from '@/lib/api';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Skeleton } from '@/components/ui/skeleton';
import { formatDateTime } from '@/lib/formatters';

interface PlannerStateRow {
  source_slug: string;
  source_schema: string;
  source_table: string;
  ewma_bytes_per_sec: number;
  ewma_avg_row_width: number | null;
  lifetime_bytes: number;
  lifetime_rows: number;
  sample_count: number;
  current_dop: number;
  healthy_samples: number;
  last_dop_change_at: string | null;
  last_gain_pct: number | null;
  updated_at: string;
}

interface PlannerSummary {
  total_tables: number;
  total_samples: number;
  total_bytes_observed: number;
  dop_histogram: Record<string, number>;
}

function humanBytes(n: number): string {
  if (n === 0) return '0 B';
  const units = ['B', 'KB', 'MB', 'GB', 'TB'];
  const i = Math.min(units.length - 1, Math.floor(Math.log(n) / Math.log(1024)));
  return `${(n / Math.pow(1024, i)).toFixed(1)} ${units[i]}`;
}

function humanRate(bytesPerSec: number): string {
  return `${humanBytes(bytesPerSec)}/s`;
}

export default function BatchPlannerStatePage() {
  const { t } = useTranslation();
  const [slugFilter, setSlugFilter] = useState('');
  const summary = useQuery({
    queryKey: ['batch-planner', 'summary'],
    queryFn: async () => {
      const { data } = await api.get<PlannerSummary>(
        '/batch/planner-state/summary',
      );
      return data;
    },
    staleTime: 15_000,
  });
  const rows = useQuery({
    queryKey: ['batch-planner', 'list', slugFilter],
    queryFn: async () => {
      const { data } = await api.get<PlannerStateRow[]>(
        '/batch/planner-state',
        { params: slugFilter ? { source_slug: slugFilter } : undefined },
      );
      return data;
    },
    staleTime: 15_000,
  });

  const dopBadgeVariant = (dop: number): 'default' | 'secondary' | 'success' => {
    if (dop >= 4) return 'success';
    if (dop >= 2) return 'default';
    return 'secondary';
  };

  const list = rows.data ?? [];

  const dopBuckets = useMemo(() => {
    if (!summary.data) return [] as [string, number][];
    return Object.entries(summary.data.dop_histogram).sort(
      (a, b) => Number(a[0]) - Number(b[0]),
    );
  }, [summary.data]);

  return (
    <div className="space-y-6 max-w-6xl">
      <div className="flex items-center justify-between">
        <div>
          <h1 className="text-2xl font-semibold flex items-center gap-2">
            <Activity className="h-5 w-5" />
            {t('batch.planner.title', 'Batch planner state')}
          </h1>
          <p className="text-sm text-muted-foreground mt-1">
            {t(
              'batch.planner.subtitle',
              'EWMA throughput + adaptive DOP per source table (FINAL_BATCH Section 18 + 21 + 64). Cập nhật sau mỗi pipeline_table_run success.',
            )}
          </p>
        </div>
        <Button
          variant="outline"
          size="sm"
          onClick={() => {
            summary.refetch();
            rows.refetch();
          }}
        >
          <RefreshCw className="h-4 w-4 mr-1" />
          {t('common.refresh', 'Làm mới')}
        </Button>
      </div>

      <div className="grid grid-cols-1 md:grid-cols-4 gap-3">
        <Card>
          <CardHeader className="pb-2">
            <CardTitle className="text-xs uppercase text-muted-foreground">
              {t('batch.planner.tables', 'Bảng có state')}
            </CardTitle>
          </CardHeader>
          <CardContent>
            <div className="text-3xl font-semibold">
              {summary.isLoading ? '—' : summary.data?.total_tables ?? 0}
            </div>
          </CardContent>
        </Card>
        <Card>
          <CardHeader className="pb-2">
            <CardTitle className="text-xs uppercase text-muted-foreground">
              {t('batch.planner.samples', 'Tổng samples')}
            </CardTitle>
          </CardHeader>
          <CardContent>
            <div className="text-3xl font-semibold">
              {summary.isLoading ? '—' : summary.data?.total_samples ?? 0}
            </div>
          </CardContent>
        </Card>
        <Card>
          <CardHeader className="pb-2">
            <CardTitle className="text-xs uppercase text-muted-foreground">
              {t('batch.planner.bytesTotal', 'Bytes observed')}
            </CardTitle>
          </CardHeader>
          <CardContent>
            <div className="text-3xl font-semibold">
              {summary.isLoading
                ? '—'
                : humanBytes(summary.data?.total_bytes_observed ?? 0)}
            </div>
          </CardContent>
        </Card>
        <Card>
          <CardHeader className="pb-2">
            <CardTitle className="text-xs uppercase text-muted-foreground">
              {t('batch.planner.dopDist', 'Phân bổ DOP')}
            </CardTitle>
          </CardHeader>
          <CardContent>
            <div className="flex flex-wrap gap-2">
              {dopBuckets.length === 0 ? (
                <span className="text-sm text-muted-foreground">—</span>
              ) : (
                dopBuckets.map(([dop, count]) => (
                  <Badge key={dop} variant={dopBadgeVariant(Number(dop))}>
                    DOP={dop}: {count}
                  </Badge>
                ))
              )}
            </div>
          </CardContent>
        </Card>
      </div>

      <Card>
        <CardHeader>
          <CardTitle className="text-base">
            {t('batch.planner.list', 'Chi tiết per-table state')}
          </CardTitle>
          <div className="pt-2">
            <Input
              placeholder={t(
                'batch.planner.filterSlug',
                'Lọc theo source slug (vd: oracle_bidata)',
              )}
              value={slugFilter}
              onChange={(e) => setSlugFilter(e.target.value)}
              className="max-w-sm"
            />
          </div>
        </CardHeader>
        <CardContent>
          {rows.isLoading ? (
            <div className="space-y-2">
              <Skeleton className="h-10" />
              <Skeleton className="h-10" />
              <Skeleton className="h-10" />
            </div>
          ) : list.length === 0 ? (
            <div className="text-sm text-muted-foreground py-8 text-center">
              {t(
                'batch.planner.empty',
                'Chưa có sample nào. Chạy 1 pipeline batch success → planner sẽ nạp EWMA + DOP.',
              )}
            </div>
          ) : (
            <div className="overflow-x-auto">
              <table className="w-full text-sm">
                <thead className="text-left border-b text-xs uppercase text-muted-foreground">
                  <tr>
                    <th className="py-2 pr-3">Source</th>
                    <th className="py-2 pr-3">Table</th>
                    <th className="py-2 pr-3 text-right">EWMA rate</th>
                    <th className="py-2 pr-3 text-right">Row width</th>
                    <th className="py-2 pr-3 text-right">DOP</th>
                    <th className="py-2 pr-3 text-right">Healthy</th>
                    <th className="py-2 pr-3 text-right">Samples</th>
                    <th className="py-2 pr-3">Last change</th>
                  </tr>
                </thead>
                <tbody>
                  {list.map((r) => (
                    <tr
                      key={`${r.source_slug}.${r.source_schema}.${r.source_table}`}
                      className="border-b last:border-0 hover:bg-muted/30"
                    >
                      <td className="py-2 pr-3">
                        <code className="text-xs">{r.source_slug}</code>
                      </td>
                      <td className="py-2 pr-3 font-medium">
                        <code className="text-xs">
                          {r.source_schema ? `${r.source_schema}.` : ''}
                          {r.source_table}
                        </code>
                      </td>
                      <td className="py-2 pr-3 text-right tabular-nums">
                        {humanRate(r.ewma_bytes_per_sec)}
                      </td>
                      <td className="py-2 pr-3 text-right tabular-nums text-muted-foreground">
                        {r.ewma_avg_row_width
                          ? `${r.ewma_avg_row_width.toFixed(0)} B`
                          : '—'}
                      </td>
                      <td className="py-2 pr-3 text-right">
                        <Badge variant={dopBadgeVariant(r.current_dop)}>
                          {r.current_dop}
                        </Badge>
                      </td>
                      <td className="py-2 pr-3 text-right tabular-nums text-muted-foreground">
                        {r.healthy_samples}
                      </td>
                      <td className="py-2 pr-3 text-right tabular-nums text-muted-foreground">
                        {r.sample_count}
                      </td>
                      <td className="py-2 pr-3 text-xs text-muted-foreground">
                        {r.last_dop_change_at
                          ? formatDateTime(r.last_dop_change_at)
                          : '—'}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </CardContent>
      </Card>
    </div>
  );
}
