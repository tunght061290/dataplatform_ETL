// Worker/API processes as reported by `metrics.runtime` — memory against the
// container limit, OOM kills, heartbeat age. The Home health strip warned on
// these, but System Health had no section for them, so the warning led to a
// page with nothing to look at.
import { useTranslation } from 'react-i18next';
import { Cpu } from 'lucide-react';
import { Badge } from '@/components/ui/badge';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Skeleton } from '@/components/ui/skeleton';
import { formatRelative } from '@/lib/formatters';
import type { RuntimeComponent } from '@/types/monitoring';

const MEMORY_WARN = 0.85;

function bytes(n: number | null): string {
  if (n == null) return '—';
  const gb = n / 1024 ** 3;
  return gb >= 1 ? `${gb.toFixed(1)} GB` : `${Math.round(n / 1024 ** 2)} MB`;
}

export default function RuntimeProcessesCard({
  runtime,
  loading,
}: {
  runtime: RuntimeComponent[] | null | undefined;
  loading: boolean;
}) {
  const { t } = useTranslation();
  if (!loading && (!runtime || runtime.length === 0)) return null;
  return (
    <Card>
      <CardHeader className="pb-3">
        <CardTitle className="text-base flex items-center gap-2">
          <Cpu className="h-4 w-4" />
          {t('monitoring.runtime.title', 'Tiến trình nền tảng')}
        </CardTitle>
      </CardHeader>
      <CardContent>
        {loading ? (
          <Skeleton className="h-24 w-full" />
        ) : (
          <div className="overflow-x-auto">
            <table className="w-full text-sm">
              <thead className="text-xs text-muted-foreground">
                <tr className="border-b">
                  <th className="py-1.5 pr-3 text-left font-medium">{t('monitoring.runtime.component', 'Thành phần')}</th>
                  <th className="py-1.5 pr-3 text-left font-medium">{t('monitoring.runtime.state', 'Trạng thái')}</th>
                  <th className="py-1.5 pr-3 text-right font-medium">{t('monitoring.runtime.memory', 'Bộ nhớ / giới hạn')}</th>
                  <th className="py-1.5 pr-3 text-right font-medium">{t('monitoring.runtime.oom', 'Bị kill do hết RAM')}</th>
                  <th className="py-1.5 text-right font-medium">{t('monitoring.runtime.heartbeat', 'Báo cáo lần cuối')}</th>
                </tr>
              </thead>
              <tbody>
                {(runtime ?? []).map((c) => {
                  const high = c.memory_ratio != null && c.memory_ratio >= MEMORY_WARN;
                  return (
                    <tr key={`${c.component}-${c.hostname}-${c.pid}`} className="border-b last:border-0">
                      <td className="py-1.5 pr-3">
                        <div className="font-medium">{c.component}</div>
                        <div className="text-[11px] text-muted-foreground">{c.hostname} · pid {c.pid}</div>
                      </td>
                      <td className="py-1.5 pr-3">
                        {c.stale ? (
                          <Badge variant="secondary">{t('monitoring.runtime.stale', 'Không báo cáo')}</Badge>
                        ) : high ? (
                          <Badge variant="warning">{t('monitoring.runtime.highMemory', 'RAM cao')}</Badge>
                        ) : (
                          <Badge variant="success">{t('monitoring.runtime.ok', 'Bình thường')}</Badge>
                        )}
                      </td>
                      <td className="py-1.5 pr-3 text-right tabular-nums">
                        {bytes(c.memory_used_bytes)} / {bytes(c.memory_limit_bytes)}
                        {c.memory_ratio != null && (
                          <span className={high ? ' text-warning-fg' : ' text-muted-foreground'}>
                            {' '}({Math.round(c.memory_ratio * 100)}%)
                          </span>
                        )}
                      </td>
                      <td className={`py-1.5 pr-3 text-right tabular-nums ${c.oom_kill_count > 0 ? 'text-danger-fg font-medium' : ''}`}>
                        {c.oom_kill_count}
                      </td>
                      <td className="py-1.5 text-right text-xs text-muted-foreground" title={c.published_at}>
                        {formatRelative(c.published_at)}
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        )}
      </CardContent>
    </Card>
  );
}
