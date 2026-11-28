import { useTranslation } from 'react-i18next';
import { Cpu, Activity } from 'lucide-react';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Skeleton } from '@/components/ui/skeleton';
import { Badge } from '@/components/ui/badge';
import { EmptyState } from '@/components/ui/empty-state';
import GaugeCard from '@/components/monitoring/GaugeCard';
import RefreshIndicator from '@/components/monitoring/RefreshIndicator';
import ServiceStatusCard from '@/components/monitoring/ServiceStatusCard';
import MinioStorageCard from '@/components/monitoring/MinioStorageCard';
import SeaTunnelHealthCard from '@/components/monitoring/SeaTunnelHealthCard';
import RuntimeProcessesCard from '@/components/monitoring/RuntimeProcessesCard';
import DbInternalsCard from '@/components/monitoring/DbInternalsCard';
import NodesCard from '@/components/monitoring/NodesCard';
import HelpHint from '@/components/monitoring/HelpHint';
import SnapshotMeta, { SnapshotStaleBanner } from '@/components/monitoring/SnapshotMeta';
import { useAutoRefresh } from '@/hooks/useAutoRefresh';
import { useSystemHealth, usePromTargets } from '@/hooks/useMonitoring';

function formatBytes(b: number): string {
  const units = ['B', 'KB', 'MB', 'GB', 'TB'];
  let v = b;
  let i = 0;
  while (v >= 1024 && i < units.length - 1) {
    v /= 1024;
    i++;
  }
  return `${v.toFixed(1)} ${units[i]}`;
}

export default function SystemHealthPage() {
  const { t } = useTranslation();
  const refresh = useAutoRefresh(30);
  const refetchMs = refresh.paused ? false : refresh.intervalSec * 1000;

  // `false` must reach the hooks: `false || undefined` fell back to their
  // 30 s default, so "Tạm dừng" kept polling.
  const health = useSystemHealth(refetchMs);
  const targets = usePromTargets(refetchMs);

  const onRefreshNow = () => {
    health.refetch();
    targets.refetch();
    refresh.resetCountdown();
  };

  // [2026-06-09] Endpoint trả wrapper {metrics, collected_at, age_seconds, ...}.
  // Khi mới mount (chưa có data) → metrics undefined → cards rơi vào loading skeleton.
  const metrics = health.data?.metrics;
  const hostData = metrics?.host;
  // node_exporter có data? → NodesCard là nguồn host CPU/mem/đĩa chính; nếu không
  // có thì mới rơi về gauge Host memory + Load (fallback).
  const hasNodes = (metrics?.nodes?.nodes?.length ?? 0) > 0;
  // Chỉ skeleton ở LẦN LOAD ĐẦU. Refetch sau đó dùng placeholderData (keep
  // previous) → cards không chớp qua giữa các refetch.
  const showSkeleton = health.isLoading && !health.data;

  return (
    <div className="space-y-6">
      <div className="flex items-center justify-between gap-4 flex-wrap">
        <div>
          <h1 className="text-2xl font-semibold">{t('monitoring.systemHealthTitle')}</h1>
          <p className="text-sm text-muted-foreground">
            {t('monitoring.systemHealthSubtitle')}
          </p>
        </div>
        <div className="flex items-center gap-4">
          <div className="flex items-center gap-1">
            <SnapshotMeta
              collectedAt={health.data?.collected_at ?? null}
              collectionMs={health.data?.collection_ms ?? null}
              ageSeconds={health.data?.age_seconds ?? null}
              isStale={health.data?.is_stale ?? false}
              source={health.data?.source ?? null}
            />
            <HelpHint section="snapshot" />
          </div>
          <RefreshIndicator
            intervalSec={refresh.intervalSec}
            countdown={refresh.countdown}
            paused={refresh.paused}
            onChangeInterval={refresh.setIntervalSec}
            onTogglePause={() => refresh.setPaused(!refresh.paused)}
            onRefreshNow={onRefreshNow}
            refreshing={health.isFetching || targets.isFetching}
          />
        </div>
      </div>

      {/* [2026-06-09] Cảnh báo stale: snapshot lỡ ít nhất 1 chu kỳ cron (>75s).
          Background collector có thể đang trễ — báo cho user biết data đang cũ. */}
      {health.data?.is_stale && (
        <SnapshotStaleBanner ageSeconds={health.data?.age_seconds ?? null} />
      )}

      {/* ── Datastores: PostgreSQL + Redis (gauge) ── */}
      <div className="grid grid-cols-1 md:grid-cols-3 gap-4">
        {/* Scale = the server's real max_connections when the collector
            reports it; 300 only as a fallback for older snapshots. */}
        <GaugeCard
          title="PostgreSQL connections"
          value={metrics?.pg_connections}
          max={metrics?.pg_detail?.max_connections || 300}
          warnAt={(metrics?.pg_detail?.max_connections || 300) * 0.6}
          errorAt={(metrics?.pg_detail?.max_connections || 300) * 0.8}
          loading={showSkeleton}
          format={(v) => `${v.toFixed(0)}`}
          help={<HelpHint section="pgConnections" />}
        />
        <GaugeCard
          title="PostgreSQL DB size"
          value={metrics?.pg_db_size_bytes}
          max={50 * 1024 ** 3}
          warnAt={10 * 1024 ** 3}
          errorAt={30 * 1024 ** 3}
          loading={showSkeleton}
          format={formatBytes}
          help={<HelpHint section="pgSize" />}
        />
        {/* [2026-06-10 audit] max Redis = maxmemory THẬT (từ INFO) thay vì 1GB
            cứng → tránh báo đỏ giả. maxmemory=0 (no limit) → fallback. */}
        <GaugeCard
          title="Redis memory"
          value={metrics?.redis_memory_bytes}
          max={metrics?.redis_detail?.maxmemory_bytes || 4 * 1024 ** 3}
          warnAt={(metrics?.redis_detail?.maxmemory_bytes || 4 * 1024 ** 3) * 0.7}
          errorAt={(metrics?.redis_detail?.maxmemory_bytes || 4 * 1024 ** 3) * 0.9}
          loading={showSkeleton}
          format={formatBytes}
          help={<HelpHint section="redisMem" />}
        />
      </div>

      {/* PostgreSQL + Redis internals (chiều sâu) — ngay dưới gauge của chúng */}
      <DbInternalsCard
        pg={metrics?.pg_detail}
        redis={metrics?.redis_detail}
        loading={showSkeleton}
      />

      {/* ── Object storage (MinIO): dung lượng cụm + danh sách bucket (gộp 1 card) ── */}
      <MinioStorageCard
        buckets={metrics?.minio_buckets}
        capacity={metrics?.minio_capacity}
        loading={showSkeleton}
      />

      {/* ── Compute / query engine ── */}
      <ServiceStatusCard
        starrocks={metrics?.starrocks}
        openmetadata={metrics?.openmetadata}
        dagster={metrics?.dagster}
        loading={showSkeleton}
      />

      {/* ── Hosts & topology: CPU/mem/đĩa per host + tool nền tảng ── */}
      <NodesCard
        nodes={metrics?.nodes}
        hostServices={metrics?.host_services}
        loading={showSkeleton}
      />

      {/* [2026-06-10 audit] Host memory + Load CHỈ là fallback khi node_exporter
          chưa có (NodesCard đã hiển thị đầy đủ hơn). Tránh trùng lặp. */}
      {!showSkeleton && !hasNodes && hostData && (
        <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
          <GaugeCard
            title="Host memory"
            value={hostData.memory_used_bytes}
            max={hostData.memory_total_bytes || 64 * 1024 ** 3}
            warnAt={(hostData.memory_total_bytes || 64 * 1024 ** 3) * 0.7}
            errorAt={(hostData.memory_total_bytes || 64 * 1024 ** 3) * 0.9}
            format={formatBytes}
            help={<HelpHint section="hostMem" />}
          />
          <Card>
            <CardHeader className="pb-3">
              <CardTitle className="text-base flex items-center gap-2">
                <Cpu className="h-4 w-4" />
                Host Load Average
                <HelpHint section="hostLoad" className="ml-1" />
              </CardTitle>
            </CardHeader>
            <CardContent>
              <div className="grid grid-cols-3 gap-4 text-center">
                <div>
                  <div className="text-2xl font-semibold tabular-nums">{hostData.load_1m.toFixed(2)}</div>
                  <div className="text-xs text-muted-foreground">1 min</div>
                </div>
                <div>
                  <div className="text-2xl font-semibold tabular-nums">{hostData.load_5m.toFixed(2)}</div>
                  <div className="text-xs text-muted-foreground">5 min</div>
                </div>
                <div>
                  <div className="text-2xl font-semibold tabular-nums">{hostData.load_15m.toFixed(2)}</div>
                  <div className="text-xs text-muted-foreground">15 min</div>
                </div>
              </div>
            </CardContent>
          </Card>
        </div>
      )}

      {/* Runtime processes (heartbeats) + SeaTunnel cluster liveness. */}
      <RuntimeProcessesCard runtime={metrics?.runtime} loading={showSkeleton} />

      <SeaTunnelHealthCard seatunnel={metrics?.seatunnel} loading={showSkeleton} />

      {/* Prometheus scrape targets (diagnostics) — [2026-06-10 audit] tự ẩn khi
          không có target nào (tránh card rỗng chiếm chỗ). */}
      {(targets.isLoading || (targets.data?.length ?? 0) > 0) && (
      <Card>
        <CardHeader className="pb-3">
          <CardTitle className="text-base flex items-center gap-2">
            <Activity className="h-4 w-4" />
            {t('monitoring.scrapeTargets')}
            <HelpHint section="promTargets" className="ml-1" />
          </CardTitle>
        </CardHeader>
        <CardContent>
          {targets.isLoading ? (
            <div className="space-y-2">
              <Skeleton className="h-8 w-full" />
              <Skeleton className="h-8 w-full" />
              <Skeleton className="h-8 w-full" />
            </div>
          ) : !targets.data || targets.data.length === 0 ? (
            <EmptyState
              icon={Activity}
              size="sm"
              title={t('monitoring.noTargets')}
              description={t('monitoring.noTargetsHint')}
            />
          ) : (
            <ul className="divide-y text-sm">
              {targets.data.map((tg, i) => (
                <li
                  key={`${tg.scrape_url}-${i}`}
                  className="flex items-center justify-between gap-3 py-2"
                >
                  <div className="min-w-0 flex-1">
                    <div className="font-mono text-xs truncate">
                      {tg.labels?.job ?? tg.scrape_url}
                    </div>
                    {(tg.labels?.instance || tg.labels?.pod_name) && (
                      <div className="font-mono text-[10px] text-muted-foreground truncate">
                        {tg.labels?.instance ?? tg.labels?.pod_name}
                      </div>
                    )}
                    {tg.last_error && (
                      <div className="text-xs text-destructive truncate">
                        {tg.last_error}
                      </div>
                    )}
                  </div>
                  <Badge
                    variant={
                      tg.health === 'up'
                        ? 'default'
                        : tg.health === 'down'
                          ? 'destructive'
                          : 'secondary'
                    }
                  >
                    {tg.health}
                  </Badge>
                </li>
              ))}
            </ul>
          )}
        </CardContent>
      </Card>
      )}
    </div>
  );
}
