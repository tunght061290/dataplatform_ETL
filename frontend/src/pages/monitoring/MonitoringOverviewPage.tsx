import { useNavigate } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import {
  AlertOctagon,
  CheckCircle2,
  Database,
  PlayCircle,
} from 'lucide-react';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Skeleton } from '@/components/ui/skeleton';
import KpiCard from '@/components/monitoring/KpiCard';
import RefreshIndicator from '@/components/monitoring/RefreshIndicator';
import { SeverityBadge } from '@/components/monitoring/SeverityBadge';
import { useAutoRefresh } from '@/hooks/useAutoRefresh';
import {
  useAlertIncidents,
  useOverviewKpis,
} from '@/hooks/useMonitoring';
import {
  formatCompact,
  formatNumber,
  formatRelative,
} from '@/lib/formatters';

export default function MonitoringOverviewPage() {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const refresh = useAutoRefresh(30);
  const refetchMs: number | false = refresh.paused
    ? false
    : refresh.intervalSec * 1000;
  const { data, isLoading, refetch, dataUpdatedAt } = useOverviewKpis(refetchMs);
  // [M2] Wire RefreshIndicator to incidents poll cadence (was hardcoded 30s).
  const incidents = useAlertIncidents(
    { unresolved_only: true, limit: 10 },
    refetchMs,
  );

  const onRefreshNow = () => {
    refetch();
    incidents.refetch();
    refresh.resetCountdown();
  };

  const success = data?.pipelines_success_24h ?? 0;
  const failed = data?.pipelines_failed_24h ?? 0;
  const total = success + failed;
  const successRate = total > 0 ? (success / total) * 100 : null;

  return (
    <div className="space-y-6">
      <div className="flex items-center justify-between">
        <div>
          <h1 className="text-2xl font-semibold">{t('monitoring.overviewTitle')}</h1>
          <p className="text-sm text-muted-foreground">
            {t('monitoring.overviewSubtitle')}
          </p>
        </div>
        <RefreshIndicator
          intervalSec={refresh.intervalSec}
          countdown={refresh.countdown}
          paused={refresh.paused}
          onChangeInterval={refresh.setIntervalSec}
          onTogglePause={() => refresh.setPaused(!refresh.paused)}
          onRefreshNow={onRefreshNow}
        />
      </div>

      {/* [M9] Footer "Cập nhật lúc HH:MM:SS" — phân biệt data tươi vs cached. */}
      {dataUpdatedAt > 0 && (
        <div className="text-xs text-muted-foreground -mb-2">
          {t('monitoring.updatedAt')}{' '}
          {new Date(dataUpdatedAt).toLocaleTimeString('vi-VN', {
            hour: '2-digit',
            minute: '2-digit',
            second: '2-digit',
          })}
        </div>
      )}

      <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-4">
        <KpiCard
          title={t('monitoring.pipelineSuccess24h')}
          value={data == null ? '–' : formatNumber(Math.round(success))}
          icon={CheckCircle2}
          hint={
            successRate !== null ? `${successRate.toFixed(0)}% ${t('monitoring.ofTotal')}` : ''
          }
          tone={
            successRate === null
              ? 'default'
              : successRate >= 95
                ? 'success'
                : successRate >= 80
                  ? 'warning'
                  : 'error'
          }
          loading={isLoading}
        />
        <KpiCard
          title={t('monitoring.pipelineFailed24h')}
          value={data == null ? '–' : formatNumber(Math.round(failed))}
          icon={AlertOctagon}
          tone={failed > 0 ? 'error' : 'default'}
          loading={isLoading}
        />
        <KpiCard
          title={t('monitoring.running')}
          value={data == null ? '–' : formatNumber(Math.round(data.active_pipelines ?? 0))}
          icon={PlayCircle}
          loading={isLoading}
        />
        <KpiCard
          title={t('monitoring.rowsSynced24h')}
          value={formatCompact(data?.rows_synced_24h)}
          icon={Database}
          hint={t('monitoring.rowsSyncedSource')}
          loading={isLoading}
        />
      </div>

      <Card>
        <CardHeader className="flex flex-row items-center justify-between gap-2 space-y-0">
          <CardTitle className="text-base">{t('monitoring.activeAlerts')}</CardTitle>
          {/* [M9] "Cập nhật lúc HH:MM:SS" — dataUpdatedAt từ React Query. */}
          {incidents.dataUpdatedAt > 0 && (
            <span className="text-xs text-muted-foreground">
              {t('monitoring.updatedAt')}{' '}
              {new Date(incidents.dataUpdatedAt).toLocaleTimeString('vi-VN', {
                hour: '2-digit',
                minute: '2-digit',
                second: '2-digit',
              })}
            </span>
          )}
        </CardHeader>
        <CardContent>
          {incidents.isLoading ? (
            <div className="space-y-2">
              <Skeleton className="h-12" />
              <Skeleton className="h-12" />
            </div>
          ) : (incidents.data?.length ?? 0) === 0 ? (
            <div className="text-sm text-muted-foreground py-6 text-center">
              {t('monitoring.noActiveAlerts')}
            </div>
          ) : (
            <ul className="divide-y">
              {incidents.data!.map((inc) => (
                <li
                  key={inc.id}
                  className="flex items-center justify-between gap-3 py-2.5 cursor-pointer hover:bg-accent/40 rounded px-2"
                  onClick={() => navigate('/monitoring/alerts')}
                >
                  <div className="min-w-0 flex-1">
                    <div className="font-medium text-sm truncate">
                      {inc.message ?? t('monitoring.alert')}
                    </div>
                    <div className="text-xs text-muted-foreground">
                      {formatRelative(inc.triggered_at)}
                    </div>
                  </div>
                  <SeverityBadge severity={inc.severity_snapshot} />
                </li>
              ))}
            </ul>
          )}
        </CardContent>
      </Card>
    </div>
  );
}
