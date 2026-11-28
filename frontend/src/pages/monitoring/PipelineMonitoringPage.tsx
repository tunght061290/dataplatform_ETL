import { useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import {
  Bar,
  BarChart,
  CartesianGrid,
  Legend,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Skeleton } from '@/components/ui/skeleton';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import RefreshIndicator from '@/components/monitoring/RefreshIndicator';
import { PipelineTypeBadge } from '@/components/monitoring/PipelineTypeBadge';
import { useAutoRefresh } from '@/hooks/useAutoRefresh';
import { useAggregateTimeline } from '@/hooks/useMonitoring';
import { usePipelines } from '@/hooks/usePipelines';
import type { PipelineType } from '@/types/pipeline';

type TypeFilter = 'all' | PipelineType;

export default function PipelineMonitoringPage() {
  const { t } = useTranslation();
  const refresh = useAutoRefresh(60);
  const [rangeIdx, setRangeIdx] = useState(1);
  const [selectedPid, setSelectedPid] = useState<string>('');
  // Type filter — narrows the pipeline picker by pipeline type.
  const [typeFilter, setTypeFilter] = useState<TypeFilter>('all');

  const DAYS_OPTIONS = [
    { label: t('monitoring.days7'), days: 7 },
    { label: t('monitoring.days30'), days: 30 },
    { label: t('monitoring.days90'), days: 90 },
  ];

  const range = DAYS_OPTIONS[rangeIdx];
  // [M1/M2] Wire RefreshIndicator interval/pause to actual hook polling.
  const refetchMs = refresh.paused ? false : refresh.intervalSec * 1000;
  const timeline = useAggregateTimeline(
    range.days,
    selectedPid || undefined,
    refetchMs,
    typeFilter === 'all' ? undefined : typeFilter,
  );
  const pipelines = usePipelines({ page_size: 200 });

  // [M14] Apply type filter to pipeline picker. If the currently-selected
  // pipeline no longer matches the filter, clear the selection (the chart
  // falls back to "All pipelines" so the operator isn't stuck).
  const filteredPipelines = useMemo(() => {
    const items = pipelines.data?.items ?? [];
    if (typeFilter === 'all') return items;
    return items.filter((p) => p.pipeline_type === typeFilter);
  }, [pipelines.data, typeFilter]);

  const onRefreshNow = () => {
    timeline.refetch();
    refresh.resetCountdown();
  };

  return (
    <div className="space-y-6">
      <div className="flex items-center justify-between flex-wrap gap-3">
        <div>
          <h1 className="text-2xl font-semibold">{t('monitoring.pipelineTitle')}</h1>
          <p className="text-sm text-muted-foreground">
            {t('monitoring.pipelineSubtitle')}
          </p>
        </div>
        <RefreshIndicator
          intervalSec={refresh.intervalSec}
          countdown={refresh.countdown}
          paused={refresh.paused}
          onChangeInterval={refresh.setIntervalSec}
          onTogglePause={() => refresh.setPaused(!refresh.paused)}
          onRefreshNow={onRefreshNow}
          refreshing={timeline.isFetching}
        />
      </div>

      <div className="flex gap-3 flex-wrap">
        <Select
          value={String(rangeIdx)}
          onValueChange={(v) => setRangeIdx(Number(v))}
        >
          <SelectTrigger className="w-32">
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            {DAYS_OPTIONS.map((o, i) => (
              <SelectItem key={i} value={String(i)}>
                {o.label}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>

        {/* Pipeline type filter. */}
        <Select
          value={typeFilter}
          onValueChange={(v) => {
            const next = v as TypeFilter;
            setTypeFilter(next);
            // Clear selected pipeline if it no longer matches the new filter.
            if (next !== 'all' && selectedPid) {
              const sel = (pipelines.data?.items ?? []).find(
                (p) => p.id === selectedPid,
              );
              if (sel && sel.pipeline_type !== next) setSelectedPid('');
            }
          }}
        >
          <SelectTrigger className="w-36">
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            <SelectItem value="all">{t('monitoring.allTypes')}</SelectItem>
            <SelectItem value="batch">Batch</SelectItem>
          </SelectContent>
        </Select>

        <Select
          value={selectedPid || 'all'}
          onValueChange={(v) => setSelectedPid(v === 'all' ? '' : v)}
        >
          <SelectTrigger className="w-72">
            <SelectValue placeholder={t('monitoring.allPipelines')} />
          </SelectTrigger>
          <SelectContent>
            <SelectItem value="all">{t('monitoring.allPipelines')}</SelectItem>
            {filteredPipelines.map((p) => (
              <SelectItem key={p.id} value={p.id}>
                <span className="flex items-center gap-2">
                  <PipelineTypeBadge type={p.pipeline_type} />
                  <span>{p.name}</span>
                </span>
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
      </div>

      <Card>
        <CardHeader>
          <CardTitle className="text-base">{t('monitoring.runHistory')}</CardTitle>
        </CardHeader>
        <CardContent style={{ height: 350 }}>
          {timeline.isLoading ? (
            <Skeleton className="h-full w-full" />
          ) : !timeline.data || timeline.data.every((d) => d.success === 0 && d.failed === 0) ? (
            <div className="h-full flex items-center justify-center text-sm text-muted-foreground">
              {t('monitoring.noDataInRange')}
            </div>
          ) : (
            <ResponsiveContainer width="100%" height="100%">
              <BarChart data={timeline.data}>
                <CartesianGrid strokeDasharray="3 3" />
                <XAxis dataKey="date" tick={{ fontSize: 11 }} />
                <YAxis allowDecimals={false} />
                {/* [Module8 P1-6 / 2026-05-19] Custom formatter ensures the
                    tooltip rows show VI labels (Thành công / Lỗi) instead of
                    raw dataKey ("success"/"failed") regardless of Bar.name. */}
                <Tooltip
                  formatter={(value: number, name: string) => [
                    value,
                    t(`monitoring.status.${name}`, name),
                  ]}
                />
                <Legend />
                <Bar
                  dataKey="success"
                  stackId="a"
                  fill="#22c55e"
                  name={t('monitoring.success')}
                />
                <Bar dataKey="failed" stackId="a" fill="#ef4444" name={t('monitoring.failed')} />
              </BarChart>
            </ResponsiveContainer>
          )}
        </CardContent>
      </Card>
    </div>
  );
}
