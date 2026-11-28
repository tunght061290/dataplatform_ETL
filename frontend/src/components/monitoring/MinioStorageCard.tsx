import { HardDrive, Zap, List, CheckCircle2, XCircle, Folder } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Skeleton } from '@/components/ui/skeleton';
import { Badge } from '@/components/ui/badge';
import {
  Tooltip,
  TooltipContent,
  TooltipProvider,
  TooltipTrigger,
} from '@/components/ui/tooltip';
import MeterBar from './MeterBar';
import HelpHint from './HelpHint';
import type { MinioBucket, MinioCapacity } from '@/types/monitoring';

interface Props {
  buckets: MinioBucket[] | null | undefined;
  capacity: MinioCapacity | null | undefined;
  loading: boolean;
}

// Nhãn mục đích cho bucket đã biết → để admin hiểu mỗi bucket dùng làm gì.
const BUCKET_PURPOSE: Record<string, string> = {
  iceberg: 'minio.purpose.iceberg',
  warehouse: 'minio.purpose.warehouse',
  'iceberg-checkpoints': 'minio.purpose.checkpoints',
  rawdata: 'minio.purpose.rawdata',
  starrocks: 'minio.purpose.starrocks',
  'platform-assets': 'minio.purpose.assets',
};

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

/**
 * MinIO — Object Storage (gộp dung lượng cụm + danh sách bucket).
 * Trên: capacity cụm (usable/raw, nodes/drives) → con số để xin cấp thêm.
 * Dưới: bucket list (online status + nhãn mục đích).
 */
export default function MinioStorageCard({ buckets, capacity, loading }: Props) {
  const { t } = useTranslation();
  const cluster = capacity?.cluster;
  const source = buckets?.[0]?.source;
  const hasSizes = source === 'prometheus';
  const hasBuckets = (buckets?.length ?? 0) > 0;

  // Ẩn card chỉ khi KHÔNG có cả capacity lẫn bucket (và không loading).
  if (!loading && !cluster && !hasBuckets) return null;

  return (
    <Card>
      <CardHeader className="pb-3">
        <CardTitle className="text-base flex items-center justify-between gap-2">
          <span className="flex items-center gap-2">
            <HardDrive className="h-4 w-4" />
            {t('monitoring.minio.cardTitle')}
            <HelpHint section="minio" />
          </span>
          {source && <SourceBadge source={source} />}
        </CardTitle>
      </CardHeader>
      <CardContent>
        {loading ? (
          <Skeleton className="h-40 w-full" />
        ) : (
          <div className="space-y-4">
            {/* ── Dung lượng cụm (con số để xin cấp thêm) ── */}
            {cluster && (
              <div className="rounded-md bg-muted/40 p-3 space-y-3">
                {cluster.usable_total_bytes != null && cluster.usable_free_bytes != null && (
                  <MeterBar
                    pct={cluster.usable_used_pct}
                    warnAt={70}
                    errorAt={85}
                    label={t('monitoring.minioCapacity.clusterUsable')}
                    valueText={t('monitoring.minioCapacity.freeOfTotal', {
                      free: formatBytes(cluster.usable_free_bytes),
                      total: formatBytes(cluster.usable_total_bytes),
                      pct: cluster.usable_used_pct != null ? cluster.usable_used_pct.toFixed(0) : '—',
                    })}
                  />
                )}
                {cluster.raw_total_bytes != null && cluster.raw_free_bytes != null && (
                  <MeterBar
                    pct={cluster.raw_used_pct}
                    warnAt={70}
                    errorAt={85}
                    label={t('monitoring.minioCapacity.clusterRaw')}
                    valueText={t('monitoring.minioCapacity.freeOfTotal', {
                      free: formatBytes(cluster.raw_free_bytes),
                      total: formatBytes(cluster.raw_total_bytes),
                      pct: cluster.raw_used_pct != null ? cluster.raw_used_pct.toFixed(0) : '—',
                    })}
                  />
                )}
                {(cluster.drives_online != null || cluster.nodes_online != null) && (
                  <div className="flex items-center gap-3 text-[11px] text-muted-foreground pt-1">
                    {cluster.nodes_online != null && (
                      <span className="flex items-center gap-1">
                        {/* Red when any node is offline — it showed a green tick regardless. */}
                        {(cluster.nodes_offline ?? 0) > 0 ? (
                          <XCircle className="h-3 w-3 text-red-600" />
                        ) : (
                          <CheckCircle2 className="h-3 w-3 text-emerald-600" />
                        )}
                        {t('monitoring.minioCapacity.nodesStat', {
                          on: cluster.nodes_online,
                          off: cluster.nodes_offline ?? 0,
                        })}
                      </span>
                    )}
                    {cluster.drives_online != null && (
                      <span className="flex items-center gap-1">
                        {(cluster.drives_offline ?? 0) > 0 ? (
                          <XCircle className="h-3 w-3 text-red-600" />
                        ) : (
                          <CheckCircle2 className="h-3 w-3 text-emerald-600" />
                        )}
                        {t('monitoring.minioCapacity.drivesStat', {
                          on: cluster.drives_online,
                          off: cluster.drives_offline ?? 0,
                        })}
                      </span>
                    )}
                  </div>
                )}
              </div>
            )}

            {/* ── Danh sách bucket ── */}
            {hasBuckets && (
              <div className="space-y-2">
                <div className="flex items-center justify-between border-b pb-2">
                  <span className="flex items-center gap-1.5 text-sm font-medium text-emerald-600 dark:text-emerald-400">
                    <CheckCircle2 className="h-4 w-4" />
                    {t('monitoring.minio.online')}
                  </span>
                  <span className="text-xs text-muted-foreground">
                    {t('monitoring.minio.bucketCount', { n: buckets!.length })}
                  </span>
                </div>
                <div className="space-y-1 max-h-40 overflow-y-auto">
                  {buckets!.map((bucket) => {
                    const purposeKey = BUCKET_PURPOSE[bucket.name];
                    return (
                      <div key={bucket.name} className="flex items-center gap-2 text-sm py-0.5">
                        <Folder className="h-3.5 w-3.5 text-muted-foreground/70 shrink-0" />
                        <span className="font-mono text-xs truncate">{bucket.name}</span>
                        {purposeKey && (
                          <span className="text-[11px] text-muted-foreground truncate">
                            · {t(`monitoring.${purposeKey}`)}
                          </span>
                        )}
                        {hasSizes && (
                          <span className="text-muted-foreground text-xs ml-auto tabular-nums shrink-0">
                            {formatBytes(bucket.size_bytes ?? 0)}
                          </span>
                        )}
                      </div>
                    );
                  })}
                </div>
                {!hasSizes && (
                  <div className="text-[11px] text-muted-foreground pt-1 border-t">
                    {t('monitoring.minio.sizesInAnalytics')}
                  </div>
                )}
              </div>
            )}
          </div>
        )}
      </CardContent>
    </Card>
  );
}

function SourceBadge({ source }: { source: 'prometheus' | 'list_buckets' }) {
  const { t } = useTranslation();
  const isProm = source === 'prometheus';
  const Icon = isProm ? Zap : List;
  return (
    <TooltipProvider delayDuration={150}>
      <Tooltip>
        <TooltipTrigger asChild>
          <Badge
            variant={isProm ? 'default' : 'secondary'}
            className="flex items-center gap-1 font-normal text-[10px] h-5"
          >
            <Icon className="h-3 w-3" />
            {isProm ? 'prom' : 'list'}
          </Badge>
        </TooltipTrigger>
        <TooltipContent side="bottom" className="text-xs max-w-xs">
          {isProm
            ? t('monitoring.minio.tooltipProm')
            : t('monitoring.minio.tooltipList')}
        </TooltipContent>
      </Tooltip>
    </TooltipProvider>
  );
}
