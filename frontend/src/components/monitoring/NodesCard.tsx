import { useTranslation } from 'react-i18next';
import { Server, CheckCircle2, XCircle } from 'lucide-react';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Skeleton } from '@/components/ui/skeleton';
import { cn } from '@/lib/utils';
import MeterBar from './MeterBar';
import HelpHint from './HelpHint';
import type {
  NodesHealth,
  NodeFilesystem,
  HostServices,
  HostService,
} from '@/types/monitoring';

interface Props {
  nodes: NodesHealth | null | undefined;
  hostServices: HostServices | null | undefined;
  loading: boolean;
}

function formatGB(b: number): string {
  const gb = b / 1024 ** 3;
  if (gb >= 1024) return `${(gb / 1024).toFixed(1)} TB`;
  return `${gb.toFixed(gb < 10 ? 1 : 0)} GB`;
}

/**
 * Multi-host: CPU/mem/disk/load mỗi host từ node_exporter (qua Prometheus).
 * Tự ẩn khi chưa deploy node_exporter (nodes=null) — card chỉ xuất hiện khi
 * có ít nhất 1 host được scrape.
 */
export default function NodesCard({ nodes, hostServices, loading }: Props) {
  const { t } = useTranslation();

  if (!loading && (!nodes || nodes.nodes.length === 0)) return null;

  return (
    <Card>
      <CardHeader className="pb-3">
        <CardTitle className="text-base flex items-center gap-2">
          <Server className="h-4 w-4" />
          {t('monitoring.nodes.title')}
          <HelpHint section="nodes" />
        </CardTitle>
      </CardHeader>
      <CardContent>
        {loading ? (
          <Skeleton className="h-32 w-full" />
        ) : (
          <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-4">
            {nodes!.nodes.map((n) => (
              <div key={n.instance} className="rounded-lg border p-3 space-y-2.5">
                <div className="flex items-center gap-2">
                  {n.up ? (
                    <CheckCircle2 className="h-4 w-4 text-emerald-600 shrink-0" />
                  ) : (
                    <XCircle className="h-4 w-4 text-red-600 shrink-0" />
                  )}
                  <span className="font-medium text-sm truncate">{n.instance}</span>
                  {n.load1 != null && (
                    <span className="ml-auto text-[11px] text-muted-foreground tabular-nums">
                      {t('monitoring.nodes.load', { v: n.load1.toFixed(2) })}
                    </span>
                  )}
                </div>
                {n.up ? (
                  <>
                    <MeterBar pct={n.cpu_pct} label={t('monitoring.nodes.cpu')} warnAt={75} errorAt={90} />
                    <MeterBar pct={n.mem_pct} label={t('monitoring.nodes.mem')} warnAt={80} errorAt={92} />
                    {/* Chi tiết từng phân vùng đĩa: % dùng + GB còn lại (xin cấp thêm). */}
                    {n.filesystems && n.filesystems.length > 0 ? (
                      <div className="space-y-2 pt-0.5">
                        {n.filesystems.map((fs) => (
                          <FsBar key={fs.mountpoint} fs={fs} />
                        ))}
                      </div>
                    ) : (
                      <MeterBar pct={n.disk_pct} label={t('monitoring.nodes.disk')} warnAt={75} errorAt={88} />
                    )}
                    {/* Tool nền tảng chạy trên host này + trạng thái từng cái. */}
                    {hostServices?.[n.instance] && hostServices[n.instance].length > 0 && (
                      <div className="pt-1.5 border-t mt-1">
                        <div className="text-[10px] uppercase text-muted-foreground mb-1.5">
                          {t('monitoring.nodes.services')}
                        </div>
                        <div className="flex flex-wrap gap-1.5">
                          {hostServices[n.instance].map((svc) => (
                            <ServiceChip key={svc.key} svc={svc} />
                          ))}
                        </div>
                      </div>
                    )}
                  </>
                ) : (
                  <div className="text-xs text-destructive">{t('monitoring.nodes.down')}</div>
                )}
              </div>
            ))}
          </div>
        )}
      </CardContent>
    </Card>
  );
}

/** Chip 1 service: dot màu trạng thái + tên. */
function ServiceChip({ svc }: { svc: HostService }) {
  const dot =
    svc.status === 'up'
      ? 'bg-emerald-500'
      : svc.status === 'down'
        ? 'bg-red-500'
        : 'bg-muted-foreground/40';
  return (
    <span
      className={cn(
        'inline-flex items-center gap-1.5 rounded-md border px-2 py-0.5 text-[11px]',
        svc.status === 'down' && 'border-red-500/40 text-red-600 dark:text-red-400',
      )}
      title={svc.status}
    >
      <span className={cn('h-1.5 w-1.5 rounded-full', dot)} />
      {svc.name}
    </span>
  );
}

/** 1 phân vùng: thanh % dùng + nhãn mountpoint + "còn X GB / tổng Y GB". */
function FsBar({ fs }: { fs: NodeFilesystem }) {
  const { t } = useTranslation();
  return (
    <MeterBar
      pct={fs.used_pct}
      warnAt={75}
      errorAt={88}
      label={`${t('monitoring.nodes.disk')} ${fs.mountpoint}`}
      valueText={t('monitoring.nodes.freeOfTotal', {
        free: formatGB(fs.free_bytes),
        total: formatGB(fs.total_bytes),
        pct: fs.used_pct != null ? fs.used_pct.toFixed(0) : '—',
      })}
    />
  );
}
