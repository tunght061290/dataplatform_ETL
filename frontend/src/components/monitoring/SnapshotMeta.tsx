import { useEffect, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { AlertTriangle, Database } from 'lucide-react';
import { Tooltip, TooltipContent, TooltipProvider, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';

interface Props {
  collectedAt: string | null;
  collectionMs: number | null;
  ageSeconds: number | null;
  isStale: boolean;
  source: 'cron' | 'api_cold_start' | null;
}

/**
 * Hiển thị trạng thái snapshot health metrics: dot màu + age + tooltip
 * meta. Phụ trợ trên header SystemHealth, ngay cạnh RefreshIndicator.
 *
 * 3 trạng thái:
 * - initializing: snapshot=null (worker chưa boot lần đầu) → dot xám, "Đang khởi tạo..."
 * - fresh: is_stale=false → dot xanh, "Cập nhật 12s trước"
 * - stale: is_stale=true → dot vàng, "Cập nhật 90s trước" + banner riêng
 */
export default function SnapshotMeta({
  collectedAt,
  collectionMs,
  ageSeconds,
  isStale,
  source,
}: Props) {
  const { t } = useTranslation();
  // [2026-06-09] Đếm tăng age ở client mỗi 1s để badge "tươi" không bị
  // đứng yên giữa các lần refetch (refetch interval 30s, nhưng cron 60s).
  const [tickedAge, setTickedAge] = useState(ageSeconds ?? 0);
  useEffect(() => {
    setTickedAge(ageSeconds ?? 0);
    if (ageSeconds == null) return;
    const id = window.setInterval(() => setTickedAge((a) => a + 1), 1000);
    return () => window.clearInterval(id);
  }, [ageSeconds, collectedAt]);

  const initializing = ageSeconds == null || collectedAt == null;
  const dotClass = initializing
    ? 'bg-muted-foreground/40'
    : isStale
      ? 'bg-amber-500 animate-pulse'
      : 'bg-emerald-500';

  const ageLabel = initializing
    ? t('monitoring.snapshotInitializing')
    : t('monitoring.snapshotFresh', { age: formatAge(tickedAge, t) });

  const sourceLabel =
    source === 'cron'
      ? t('monitoring.snapshotSourceCron')
      : source === 'api_cold_start'
        ? t('monitoring.snapshotSourceColdStart')
        : '—';

  return (
    <TooltipProvider delayDuration={150}>
      <Tooltip>
        <TooltipTrigger asChild>
          <div className="flex items-center gap-1.5 text-xs text-muted-foreground select-none cursor-help">
            <span className={cn('inline-block h-2 w-2 rounded-full', dotClass)} />
            <span className="tabular-nums">{ageLabel}</span>
          </div>
        </TooltipTrigger>
        <TooltipContent side="bottom" className="text-xs">
          <div className="flex items-center gap-1.5 mb-0.5 font-medium">
            <Database className="h-3 w-3" />
            <span>{collectedAt ?? '—'}</span>
          </div>
          <div className="text-muted-foreground">
            {t('monitoring.snapshotMetaTooltip', {
              ms: collectionMs ?? '—',
              source: sourceLabel,
            })}
          </div>
        </TooltipContent>
      </Tooltip>
    </TooltipProvider>
  );
}

/** Banner cảnh báo khi snapshot quá cũ — render riêng phía trên gauges. */
export function SnapshotStaleBanner({
  ageSeconds,
}: {
  ageSeconds: number | null;
}) {
  const { t } = useTranslation();
  if (ageSeconds == null) return null;
  return (
    <div
      role="status"
      aria-live="polite"
      className="flex items-start gap-3 rounded-md border border-amber-500/40 bg-amber-500/10 px-4 py-3 text-sm"
    >
      <AlertTriangle className="h-5 w-5 text-amber-600 dark:text-amber-400 flex-shrink-0 mt-0.5" />
      <div className="min-w-0">
        <div className="font-medium text-amber-900 dark:text-amber-200">
          {t('monitoring.snapshotStaleTitle')}
        </div>
        <div className="text-amber-800/90 dark:text-amber-300/90 text-xs mt-0.5">
          {t('monitoring.snapshotStaleBody', {
            age: formatAge(ageSeconds, t),
          })}
        </div>
      </div>
    </div>
  );
}

function formatAge(seconds: number, t: (k: string, p?: Record<string, unknown>) => string): string {
  const s = Math.max(0, Math.floor(seconds));
  if (s < 2) return t('monitoring.snapshotJustNow');
  if (s < 60) return t('monitoring.snapshotSecondsAgo', { n: s });
  const m = Math.floor(s / 60);
  return t('monitoring.snapshotMinutesAgo', { n: m });
}
