import { useTranslation } from 'react-i18next';
import type { TFunction } from 'i18next';
import {
  Activity,
  CalendarClock,
  CheckCircle2,
  Minus,
  TrendingDown,
  TrendingUp,
} from 'lucide-react';
import { Card, CardContent } from '@/components/ui/card';
import { Skeleton } from '@/components/ui/skeleton';
import { usePipelineMetrics } from '@/hooks/usePipelines';
import { checkCron } from '@/lib/cron';
import { cn } from '@/lib/utils';
import type { DurationTrend, MetricsNextRun } from '@/types/pipeline';
import { formatRelative } from '@/lib/formatters';

// 4 cards trên Tab Overview — operator scan trong 2 giây:
// 1. Success rate 7d   2. Last success
// 3. Avg duration + trend  4. Next run

function fmtDuration(s: number | null | undefined) {
  if (s == null || s === 0) return '—';
  if (s < 60) return `${s}s`;
  const m = Math.floor(s / 60);
  const r = s % 60;
  return r === 0 ? `${m}m` : `${m}m ${r}s`;
}

function fmtRelative(iso: string): string {
  // The shared formatter follows the UI language ("49 phút trước"). This used
  // to hardcode English, so the tile read "49m ago" beside a table row that
  // said "50 phút trước" on the same screen.
  return formatRelative(iso);
}

function MetricCard({
  icon,
  label,
  value,
  sub,
  tone,
}: {
  icon: React.ReactNode;
  label: string;
  value: React.ReactNode;
  sub?: React.ReactNode;
  tone?: 'success' | 'destructive' | 'warning' | 'muted';
}) {
  const toneCls =
    tone === 'success'
      ? 'text-success'
      : tone === 'destructive'
      ? 'text-destructive'
      : tone === 'warning'
      ? 'text-warning'
      : 'text-foreground';
  return (
    <Card>
      <CardContent className="pt-5">
        <div className="flex items-start gap-3">
          <div className={cn('rounded-md bg-muted p-2 shrink-0', toneCls)}>
            {icon}
          </div>
          <div className="flex-1 min-w-0">
            <p className="text-xs text-muted-foreground">{label}</p>
            <p className={cn('text-xl font-semibold mt-0.5 truncate', toneCls)}>
              {value}
            </p>
            {sub && (
              <p className="text-xs text-muted-foreground mt-0.5 truncate">
                {sub}
              </p>
            )}
          </div>
        </div>
      </CardContent>
    </Card>
  );
}

function TrendIcon({ trend }: { trend: DurationTrend }) {
  if (trend === 'increasing') return <TrendingUp className="h-3 w-3 text-warning" />;
  if (trend === 'decreasing') return <TrendingDown className="h-3 w-3 text-success" />;
  return <Minus className="h-3 w-3 text-muted-foreground" />;
}

function fmtCountdown(iso: string, t: TFunction): string {
  const diffSec = Math.round((new Date(iso).getTime() - Date.now()) / 1000);
  if (diffSec <= 0) return t('pipelines.detail.metrics.countdownSoon');
  if (diffSec < 60) return t('pipelines.detail.metrics.countdownSec', { n: diffSec });
  if (diffSec < 3600) return t('pipelines.detail.metrics.countdownMin', { n: Math.floor(diffSec / 60) });
  if (diffSec < 86400) {
    const h = Math.floor(diffSec / 3600);
    const m = Math.floor((diffSec % 3600) / 60);
    return m === 0
      ? t('pipelines.detail.metrics.countdownHour', { h })
      : t('pipelines.detail.metrics.countdownHourMin', { h, m });
  }
  return t('pipelines.detail.metrics.countdownDay', { n: Math.floor(diffSec / 86400) });
}

function fmtAbsoluteVN(iso: string): string {
  // [2026-05-22] BE returns tz-aware ISO in APP_TIMEZONE (Asia/Ho_Chi_Minh).
  // Render in the same tz so operators see the wall-clock time the scheduler
  // will fire at, regardless of viewer's browser locale.
  return new Date(iso).toLocaleString('vi-VN', {
    timeZone: 'Asia/Ho_Chi_Minh',
    day: '2-digit',
    month: '2-digit',
    year: 'numeric',
    hour: '2-digit',
    minute: '2-digit',
    hour12: false,
  });
}

function NextRunValue({ next }: { next: MetricsNextRun }) {
  const { t } = useTranslation();
  if (next.type === 'manual') return <>{t('pipelines.detail.metrics.nextRunManual')}</>;
  if (next.type === 'event') return <>{t('pipelines.detail.metrics.nextRunEvent')}</>;
  // scheduled — prefer concrete datetime from BE (computed via croniter in
  // APP_TIMEZONE). Fall back to raw cron text only if BE failed to parse.
  if (next.next_run_at) {
    return (
      <span
        className="text-base tabular-nums"
        title={next.cron ?? undefined}
      >
        {fmtAbsoluteVN(next.next_run_at)}
      </span>
    );
  }
  const cronHuman = next.cron ? checkCron(next.cron) : null;
  return (
    <span className="text-sm" title={next.cron ?? undefined}>
      {cronHuman?.description ?? next.cron ?? t('pipelines.detail.metrics.nextRunManual')}
    </span>
  );
}

export default function MetricCards({
  pipelineId,
}: {
  pipelineId: string;
}) {
  const { t } = useTranslation();
  const { data, isLoading } = usePipelineMetrics(pipelineId, '7d');

  if (isLoading || !data) {
    return (
      <div className="grid grid-cols-2 lg:grid-cols-4 gap-3 sm:gap-4">
        {[0, 1, 2, 3].map((i) => (
          <Card key={i}>
            <CardContent className="pt-5">
              <Skeleton className="h-14 w-full" />
            </CardContent>
          </Card>
        ))}
      </div>
    );
  }

  const { success_rate, last_success, avg_duration_seconds, duration_trend, next_run } = data;

  const srTone: 'success' | 'destructive' | 'warning' | 'muted' =
    success_rate.total === 0
      ? 'muted'
      : success_rate.percent >= 90
      ? 'success'
      : success_rate.percent >= 70
      ? 'warning'
      : 'destructive';

  const trendLabel =
    duration_trend === 'increasing'
      ? t('pipelines.detail.metrics.trendIncreasing')
      : duration_trend === 'decreasing'
      ? t('pipelines.detail.metrics.trendDecreasing')
      : t('pipelines.detail.metrics.trendStable');

  return (
    <div className="grid grid-cols-2 lg:grid-cols-4 gap-3 sm:gap-4">
      <MetricCard
        icon={<Activity className="h-4 w-4" />}
        label={t('pipelines.detail.metrics.successRate')}
        value={success_rate.total === 0 ? '—' : `${success_rate.percent}%`}
        sub={t('pipelines.detail.metrics.successRateSub', {
          success: success_rate.success,
          total: success_rate.total,
        })}
        tone={srTone}
      />
      <MetricCard
        icon={<CheckCircle2 className="h-4 w-4" />}
        label={t('pipelines.detail.metrics.lastSuccess')}
        value={
          last_success
            ? fmtRelative(last_success.at)
            : t('pipelines.detail.metrics.lastSuccessNone')
        }
        sub={
          last_success
            ? t('pipelines.detail.metrics.rowsWritten', {
                rows: last_success.rows.toLocaleString(),
              })
            : undefined
        }
        tone={last_success ? 'success' : 'muted'}
      />
      <MetricCard
        icon={<Activity className="h-4 w-4" />}
        label={t('pipelines.detail.metrics.avgDuration')}
        value={fmtDuration(avg_duration_seconds)}
        sub={
          <span className="inline-flex items-center gap-1">
            <TrendIcon trend={duration_trend} />
            {trendLabel}
          </span>
        }
      />
      <MetricCard
        icon={<CalendarClock className="h-4 w-4" />}
        label={t('pipelines.detail.metrics.nextRun')}
        value={<NextRunValue next={next_run} />}
        sub={
          next_run.type === 'scheduled' && next_run.next_run_at
            ? fmtCountdown(next_run.next_run_at, t)
            : undefined
        }
      />
    </div>
  );
}
