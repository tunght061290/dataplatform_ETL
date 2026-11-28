import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { ChevronDown, ChevronRight, Zap } from 'lucide-react';
import { Card } from '@/components/ui/card';
import { cn } from '@/lib/utils';
import { useConnection } from '@/hooks/useConnections';
import { useAppConfig } from '@/hooks/useAppConfig';
import type { Pipeline } from '@/types/pipeline';

// Compact config card (D-053 redesign 2026-05-14): 4 mini-tile (Source / Sink /
// Schedule / Post-ingest) + footer "Performance tuning" với link Edit. Layout
// cũ 3 card chi tiết bị bỏ — operator hiếm khi cần xem từng field; muốn xem
// đầy đủ thì mở wizard. Goal: scan-nhanh 30 giây thấy được pipeline làm gì.

function formatNumberShort(n: number): string {
  if (n >= 1_000_000) return (n / 1_000_000).toFixed(n % 1_000_000 ? 1 : 0) + 'M';
  if (n >= 1_000) return (n / 1_000).toFixed(n % 1_000 ? 1 : 0) + 'K';
  return String(n);
}

function MiniTile({
  label,
  primary,
  secondary,
}: {
  label: string;
  primary: string;
  secondary: string;
}) {
  // `title` on the wrapper so hovering anywhere in the tile shows the full
  // primary/secondary text — covers the case where ellipsis hides crucial
  // info (e.g. "postgresql · Full load · 6 tables" cut to "postgresql · …").
  return (
    <div
      className="rounded-md bg-muted/40 px-4 py-3 min-w-0"
      title={`${primary}\n${secondary}`}
    >
      <div className="text-xs text-muted-foreground">{label}</div>
      <div className="text-sm font-semibold truncate mt-0.5">{primary}</div>
      <div className="text-xs font-mono text-muted-foreground truncate mt-0.5">
        {secondary}
      </div>
    </div>
  );
}

interface Props {
  pipe: Pipeline;
  defaultOpen?: boolean;
  onEdit?: () => void;
  /** True while a run is in flight. The header's Edit button already refuses
   *  to open the wizard then; this footer link was the one way around it. */
  editDisabled?: boolean;
}

export default function ConfigCollapsible({
  pipe,
  defaultOpen = true,
  onEdit,
  editDisabled = false,
}: Props) {
  const { t } = useTranslation();
  const [open, setOpen] = useState(defaultOpen);
  const appConfig = useAppConfig();
  // Resolve UUID → tên connection. Chỉ fetch khi card expanded.
  const connQ = useConnection(open ? pipe.source_connection_id : undefined);
  const connName =
    connQ.data?.name ??
    t('pipelines.detail.config.connectionFallback', {
      id: pipe.source_connection_id.slice(0, 8) + '…',
    });

  // Source secondary: db_type · sync mode · optional N tables.
  // db_type chỉ render khi connection đã fetch xong (open + cache hit). Khi
  // chưa có thì fallback về 2-field (mode · N tables) để tránh layout shift.
  const sourceSecondary = (() => {
    // The tables carry the load mode. `pipe.sync_mode` is a legacy default the
    // wizard leaves at full_load, so it read "Nạp lại toàn bộ" on a pipeline
    // built to reload a single period.
    const modes = [...new Set(pipe.tables.map((tb) => tb.sync_mode).filter(Boolean))];
    const mode = (modes.length > 0 ? modes : [pipe.sync_mode])
      .map((m) => t(`pipelines.syncMode.${m}`))
      .join(' + ');
    const dbType = connQ.data?.db_type;
    const tail =
      pipe.tables.length > 1
        ? `${mode} · ${t('pipelines.detail.config.tablesCount', { n: pipe.tables.length })}`
        : mode;
    return dbType ? `${dbType} · ${tail}` : tail;
  })();

  const sinkLabel = appConfig.data?.sink_label ?? 'Lakehouse';
  // The pipeline's own namespace first: it can differ from the current
  // ingest default (`raw` pipelines created before 2026-09-27).
  const sinkDatabase =
    pipe.sink_database || appConfig.data?.lakehouse_database || '';
  const sinkSecondary = pipe.tables.length > 1
    ? `${sinkDatabase} · ${t('pipelines.detail.config.tablesCount', { n: pipe.tables.length })}`
    : `${sinkDatabase}.${pipe.tables[0]?.sink_table ?? pipe.sink_table}`;

  // Failed batch writes are retried explicitly after operator review. Showing
  // legacy retry_count here previously promised automation that did not exist.
  const scheduleSecondary = t('pipelines.detail.config.manualRetryLabel');

  // Post-ingest secondary
  const dbtPrimary = pipe.dbt_model_name ?? '—';
  const dbtSecondary = pipe.dbt_model_name
    ? t('pipelines.detail.config.dbtSubtitle')
    : t('pipelines.detail.config.noDbt');

  return (
    <Card className="overflow-hidden">
      <button
        type="button"
        onClick={() => setOpen((v) => !v)}
        className={cn(
          'w-full flex items-center gap-2 px-6 py-3 text-left',
          'hover:bg-muted/30 transition-colors',
        )}
        aria-expanded={open}
      >
        {open ? (
          <ChevronDown className="h-4 w-4 text-muted-foreground" />
        ) : (
          <ChevronRight className="h-4 w-4 text-muted-foreground" />
        )}
        <span className="text-base font-semibold">
          {t('pipelines.detail.config.title')}
        </span>
      </button>
      {open && (
        <div className="px-6 pb-4 space-y-3">
          <div className="grid grid-cols-2 lg:grid-cols-4 gap-3">
            <MiniTile
              label={t('pipelines.cardSource')}
              primary={connName}
              secondary={sourceSecondary}
            />
            <MiniTile
              label={t('pipelines.cardSink')}
              primary={sinkLabel}
              secondary={sinkSecondary}
            />
            <MiniTile
              label={t('pipelines.cardSchedule')}
              primary={t(`pipelines.scheduleType.${pipe.schedule_type}`)}
              secondary={scheduleSecondary}
            />
            <MiniTile
              label={t('pipelines.detail.config.postIngest')}
              primary={dbtPrimary}
              secondary={dbtSecondary}
            />
          </div>

          {/* Performance tuning footer — info ít dùng (operator chỉ tinh chỉnh
              khi bottleneck). Để 1 dòng mỏng kèm link Chỉnh sửa wizard.
              Hint parallelism thấp: pipeline có ≥1 bảng nhưng parallelism ≤2
              → gợi ý cân nhắc tăng (chuẩn tier 500K-5M → 2, 5M-50M → 4, 50M+
              → 8 trong seatunnel_generator._PARALLELISM_TIERS). */}
          {(() => {
            const suggestBump =
              pipe.parallelism <= 2 && pipe.tables.length >= 1;
            return (
              <div
                className={cn(
                  'flex flex-wrap items-center justify-between gap-2 rounded-md border px-4 py-2 text-xs',
                  // A pipeline reading one table at a time is usually the
                  // biggest single lever on this page, so when that is the
                  // case the row stops looking like a caption and reads as the
                  // recommendation it is. Otherwise it stays a quiet summary
                  // line, consistent with the four tiles above it.
                  suggestBump
                    ? 'border-primary/30 bg-primary/5'
                    : 'bg-muted/20',
                )}
              >
                <span className="text-muted-foreground">
                  {t('pipelines.detail.config.perfTuning', {
                    batch: formatNumberShort(pipe.batch_size),
                    parallelism: pipe.parallelism,
                  })}
                </span>
                <div className="flex items-center gap-3">
                  {suggestBump && (
                    <span
                      className="inline-flex items-center gap-1 font-medium text-primary"
                      title={t(
                        'pipelines.detail.config.perfHintTitle',
                        'Kiểm tra trần session của tài khoản nguồn trước khi tăng: vượt trần thì run vỡ giữa chừng (ORA-02391) SAU khi bảng đích đã bị xóa sạch.',
                      )}
                    >
                      <Zap className="h-3 w-3" />
                      {t(
                        'pipelines.detail.config.perfHint',
                        'Có thể tăng để chạy nhanh hơn',
                      )}
                    </span>
                  )}
                  {/* Hidden, not greyed, while a run is in flight: the tiles
                      above stay readable and the header's Edit button is the
                      single place that says why editing is unavailable. */}
                  {onEdit && !editDisabled && (
                    <button
                      type="button"
                      onClick={onEdit}
                      className="text-primary hover:underline"
                    >
                      {t('pipelines.editAction')}
                    </button>
                  )}
                </div>
              </div>
            );
          })()}
        </div>
      )}
    </Card>
  );
}
