import { useTranslation } from 'react-i18next';
import { Database, Activity, AlertTriangle } from 'lucide-react';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Skeleton } from '@/components/ui/skeleton';
import { cn } from '@/lib/utils';
import HelpHint from './HelpHint';
import type { PgDetail, RedisDetail } from '@/types/monitoring';

interface Props {
  pg: PgDetail | null | undefined;
  redis: RedisDetail | null | undefined;
  loading: boolean;
}

/**
 * Chiều sâu PostgreSQL + Redis — bổ sung cho gauge cơ bản (connections/memory).
 * PG: cache hit, locks chờ, deadlocks, replication, idle-in-txn, query lâu nhất.
 * Redis: hit rate, clients, evicted, ops/sec, fragmentation.
 */
export default function DbInternalsCard({ pg, redis, loading }: Props) {
  const { t } = useTranslation();

  return (
    <Card>
      <CardHeader className="pb-3">
        <CardTitle className="text-base flex items-center gap-2">
          <Database className="h-4 w-4" />
          {t('monitoring.dbInternals.title')}
          <HelpHint section="dbInternals" />
        </CardTitle>
      </CardHeader>
      <CardContent>
        {loading ? (
          <Skeleton className="h-32 w-full" />
        ) : (
          <div className="grid grid-cols-1 md:grid-cols-2 gap-x-8 gap-y-4">
            {/* PostgreSQL */}
            <div className="space-y-2">
              <div className="text-xs font-semibold uppercase text-muted-foreground">
                PostgreSQL
              </div>
              {pg ? (
                <div className="space-y-1.5">
                  <Stat
                    label={t('monitoring.dbInternals.cacheHit')}
                    value={pg.cache_hit_ratio != null ? `${(pg.cache_hit_ratio * 100).toFixed(2)}%` : '—'}
                    warn={pg.cache_hit_ratio != null && pg.cache_hit_ratio < 0.9}
                  />
                  <Stat
                    label={t('monitoring.dbInternals.locksWaiting')}
                    value={pg.locks_waiting}
                    warn={pg.locks_waiting > 0}
                  />
                  <Stat
                    label={t('monitoring.dbInternals.deadlocks')}
                    value={pg.deadlocks}
                    warn={pg.deadlocks > 0}
                  />
                  <Stat
                    label={t('monitoring.dbInternals.idleInTxn')}
                    value={pg.idle_in_transaction}
                    warn={pg.idle_in_transaction > 2}
                  />
                  <Stat
                    label={t('monitoring.dbInternals.replication')}
                    value={pg.replication_clients}
                  />
                  <Stat
                    label={t('monitoring.dbInternals.longestQuery')}
                    value={t('monitoring.dbInternals.seconds', { n: pg.longest_active_sec.toFixed(1) })}
                    warn={pg.longest_active_sec > 30}
                  />
                </div>
              ) : (
                <NotAvailable />
              )}
            </div>

            {/* Redis */}
            <div className="space-y-2">
              <div className="text-xs font-semibold uppercase text-muted-foreground flex items-center gap-1.5">
                <Activity className="h-3 w-3" />
                Redis
              </div>
              {redis ? (
                <div className="space-y-1.5">
                  <Stat
                    label={t('monitoring.dbInternals.hitRate')}
                    value={redis.hit_rate != null ? `${(redis.hit_rate * 100).toFixed(1)}%` : '—'}
                  />
                  <Stat
                    label={t('monitoring.dbInternals.clients')}
                    value={redis.connected_clients}
                  />
                  <Stat
                    label={t('monitoring.dbInternals.opsPerSec')}
                    value={redis.ops_per_sec.toLocaleString()}
                  />
                  <Stat
                    label={t('monitoring.dbInternals.evicted')}
                    value={redis.evicted_keys.toLocaleString()}
                    warn={redis.evicted_keys > 0}
                  />
                  <Stat
                    label={t('monitoring.dbInternals.fragmentation')}
                    value={redis.mem_fragmentation_ratio != null ? redis.mem_fragmentation_ratio.toFixed(2) : '—'}
                    warn={redis.mem_fragmentation_ratio != null && redis.mem_fragmentation_ratio > 1.5}
                  />
                  <Stat
                    label={t('monitoring.dbInternals.uptime')}
                    value={t('monitoring.dbInternals.days', { n: redis.uptime_days })}
                  />
                </div>
              ) : (
                <NotAvailable />
              )}
            </div>
          </div>
        )}
      </CardContent>
    </Card>
  );
}

function Stat({
  label,
  value,
  warn,
}: {
  label: string;
  value: string | number;
  warn?: boolean;
}) {
  return (
    <div className="flex items-center justify-between text-sm">
      <span className="text-muted-foreground flex items-center gap-1.5">
        {warn && <AlertTriangle className="h-3 w-3 text-amber-500" />}
        {label}
      </span>
      <span className={cn('tabular-nums font-medium', warn && 'text-amber-600 dark:text-amber-400')}>
        {value}
      </span>
    </div>
  );
}

function NotAvailable() {
  const { t } = useTranslation();
  return <div className="text-xs text-muted-foreground py-2">{t('monitoring.serviceStatus.notConnected')}</div>;
}
