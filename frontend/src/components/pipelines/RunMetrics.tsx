import { useTranslation } from 'react-i18next';
import { Activity, Database, Loader2, Info } from 'lucide-react';
import { cn } from '@/lib/utils';
import type { PipelineRun } from '@/types/pipeline';
import { formatNumber } from '@/lib/formatters';
import {
  Tooltip,
  TooltipContent,
  TooltipProvider,
  TooltipTrigger,
} from '@/components/ui/tooltip';

interface Props {
  run: PipelineRun;
  /** Source row count cho progress bar (null = unknown/error/skipped). */
  sourceCount?: number | null;
}

function fmtBytes(bytes: number): string {
  const mb = bytes / 1024 / 1024;
  if (mb >= 1024) return `${formatNumber(mb / 1024, { maximumFractionDigits: 2 })} GB`;
  return `${formatNumber(mb, { maximumFractionDigits: 2 })} MB`;
}

// Phase 3.4 Items 4 + 5:
// - Throughput "X rec/s · Y MB/s" tính từ rows_x / bytes_x / duration.
// - Progress bar Full Load "X / Y (Z%)" khi có sourceCount.
// Component nhỏ — KHÔNG fetch data, parent truyền vào.
export default function RunMetrics({ run, sourceCount }: Props) {
  const { t } = useTranslation();

  // [2026-06-23] Duration cho rec/s: ưu tiên data_started_at (thời điểm
  // SeaTunnel thực sự ghi dòng đầu) thay vì started_at (submit). Loại bỏ
  // 30-60s overhead pre-submit khiến throughput hiển thị thấp 2-5×.
  // Terminal run: dùng duration_seconds (đã chuẩn). Live + chưa có data
  // → fallback started_at (giữ behavior cũ tránh chia 0).
  const durationSec = (() => {
    if (run.duration_seconds != null && run.duration_seconds > 0)
      return run.duration_seconds;
    const baseline = run.data_started_at || run.started_at;
    if (baseline) {
      const elapsed = (Date.now() - new Date(baseline).getTime()) / 1000;
      return elapsed > 0 ? elapsed : 0;
    }
    return 0;
  })();

  const recPerSec = durationSec > 0 ? run.rows_written / durationSec : 0;
  const mbPerSec =
    run.bytes_written != null && durationSec > 0
      ? run.bytes_written / durationSec / 1024 / 1024
      : null;

  // [2026-06-23] "Đang khởi tạo…" thay cho "0.0 rec/s rất lâu": khi run còn
  // in-flight nhưng SeaTunnel chưa ghi dòng nào (data_started_at null & rows=0)
  // throughput=0 không có nghĩa "chậm" mà là "chưa bắt đầu ghi" — single-table
  // re-run thường mất 30-60s connect/split trước dòng đầu. Hiện spinner-text
  // để user biết đang chạy chứ không treo.
  const inFlight = ['pending', 'running', 'queued', 'waiting_source', 'canceling'].includes(
    run.status,
  );
  const isInitializing =
    inFlight && run.data_started_at == null && run.rows_written === 0;
  // [SS fork 2026-08-07] "Đang khởi tạo (Xm)" — user quan sát được job có
  // stuck hay không. SeaTunnel JDBC MIN/MAX split trên bảng lớn không index
  // partition_column có thể mất 5-15 phút → hiển thị elapsed để phân biệt
  // "đang chuẩn bị" vs "chết ngầm".
  const initElapsedMin = run.started_at
    ? Math.max(0, Math.floor((Date.now() - new Date(run.started_at).getTime()) / 60000))
    : 0;

  const hasProgress = sourceCount != null && sourceCount > 0;
  const percent = hasProgress
    ? Math.min(100, Math.round((run.rows_written / sourceCount!) * 100))
    : 0;

  return (
    <TooltipProvider delayDuration={200}>
    <div className="space-y-2">
      <div className="flex flex-wrap items-center gap-x-4 gap-y-1 text-xs">
        <div className="inline-flex items-center gap-1.5">
          <Activity className="h-3.5 w-3.5 text-primary" />
          <span className="text-muted-foreground">{t('pipelines.throughput')}:</span>
          {isInitializing ? (
            <Tooltip>
              <TooltipTrigger asChild>
                <span className="inline-flex items-center gap-1 text-muted-foreground cursor-help">
                  <Loader2 className="h-3 w-3 animate-spin" />
                  {t('pipelines.initializing')}
                  {initElapsedMin > 0 && (
                    <span className="tabular-nums text-warning">
                      {' '}({initElapsedMin}m)
                    </span>
                  )}
                  <Info className="h-3 w-3 text-muted-foreground/70" />
                </span>
              </TooltipTrigger>
              <TooltipContent className="max-w-sm text-xs whitespace-pre-line">
                {t('pipelines.initializingHint')}
              </TooltipContent>
            </Tooltip>
          ) : (
            <>
              <span className="font-mono">
                {recPerSec >= 100
                  ? formatNumber(Math.round(recPerSec))
                  : formatNumber(recPerSec, { maximumFractionDigits: 1 })}{' '}
                {t('pipelines.recPerSec')}
                {mbPerSec != null && (
                  <>
                    {' · '}
                    {formatNumber(mbPerSec, { maximumFractionDigits: 2 })} {t('pipelines.mbPerSec')}
                  </>
                )}
              </span>
              <Tooltip>
                <TooltipTrigger asChild>
                  <Info className="h-3 w-3 text-muted-foreground/70 cursor-help" />
                </TooltipTrigger>
                <TooltipContent className="max-w-sm text-xs">
                  {t('pipelines.throughputHint')}
                </TooltipContent>
              </Tooltip>
            </>
          )}
        </div>
        {run.bytes_written != null && (
          <div className="inline-flex items-center gap-1.5">
            <Database className="h-3.5 w-3.5 text-muted-foreground" />
            <span className="text-muted-foreground">{t('pipelines.bytesWritten')}:</span>
            <span className="font-mono">{fmtBytes(run.bytes_written)}</span>
          </div>
        )}
      </div>

      {hasProgress && (
        <div className="space-y-1">
          <div className="flex justify-between text-xs">
            <span className="text-muted-foreground">{t('pipelines.progress')}</span>
            <span className="font-mono">
              {run.rows_written.toLocaleString()} / {sourceCount!.toLocaleString()} ({percent}%)
            </span>
          </div>
          <div className="h-2 rounded-full bg-muted overflow-hidden">
            <div
              className={cn(
                'h-full transition-all duration-500',
                percent >= 100 ? 'bg-success' : 'bg-primary',
              )}
              style={{ width: `${percent}%` }}
            />
          </div>
        </div>
      )}
    </div>
    </TooltipProvider>
  );
}
