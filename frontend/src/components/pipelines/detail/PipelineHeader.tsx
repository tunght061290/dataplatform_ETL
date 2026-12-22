import { useEffect, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { toastApiError } from '@/lib/apiError';
import { MoreHorizontal, ArrowLeft, Bell, BellOff, Hourglass, Loader2, Pencil, Play, RotateCw, Square } from 'lucide-react';
import { DropdownMenu, DropdownMenuTrigger, DropdownMenuContent, DropdownMenuItem } from '@/components/ui/dropdown-menu';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { useSubscription, useUnwatch, useWatch } from '@/hooks/useNotifications';
import type { Pipeline, PipelineStatus, ReconciliationStatus } from '@/types/pipeline';

// Status badge giữ inline (chỉ dùng ở đây + IngestionList có copy riêng) —
// tách thành component riêng không tạo thêm giá trị.
function StatusBadge({ status }: { status: PipelineStatus }) {
  const { t } = useTranslation();
  if (status === 'active')
    return (
      <Badge className="bg-success text-white hover:bg-success/90">
        {t('batchWorkflow.scheduleEnabled')}
      </Badge>
    );
  if (status === 'inactive')
    return <Badge variant="outline">{t('pipelines.statusInactive')}</Badge>;
  return <Badge variant="secondary">{t('pipelines.statusDraft')}</Badge>;
}

interface Props {
  pipe: Pipeline;
  isRunInFlight: boolean;
  /** M1a: distinguish waiting-for-source state from generic in-flight so
   *  the primary button can show "Chờ nguồn" + hourglass instead of
   *  the misleading "Đang chạy…". */
  isWaitingSource?: boolean;
  canStop: boolean;
  isUpdating: boolean;
  isTriggering: boolean;
  isPreparing?: boolean;
  reconciliationStatus?: ReconciliationStatus;
  isCanceling: boolean;
  isCancelingRun?: boolean;
  /** Manual refetch in-progress — disable button + spin icon. Auto-refresh
   *  via React Query polling vẫn chạy bình thường; nút này chỉ ép invalidate
   *  ngay (operator dùng khi muốn xác nhận state mới nhất). */
  isRefreshing?: boolean;
  hasBlockingSchemaDrift?: boolean;
  /** Tables ticked in the list below: the Run button then runs those only,
   *  and says so. 0 = the whole pipeline. */
  selectedCount?: number;
  onBack: () => void;
  onEdit: () => void;
  onPrimaryAction: () => void;
  onStop: () => void;
  onRefresh?: () => void;
  /** Auto-refresh cadence in seconds and when the page last refreshed. */
  autoRefreshSec?: number;
  lastUpdatedAt?: number;
}

/**
 * Pipeline Detail header (D-053 Amendment).
 *
 * Primary action contextual:
 * - inactive → "Kích hoạt & chạy" (single click activates + triggers)
 * - active + idle → "Chạy ngay", or "Chạy N bảng đã chọn" with a selection
 * - active + run pending/running → disabled "Đang chạy…"
 * - draft → disabled (wizard chưa hoàn tất)
 */
export default function PipelineHeader({
  pipe,
  isRunInFlight,
  isWaitingSource = false,
  canStop,
  isUpdating,
  isTriggering,
  isPreparing = false,
  reconciliationStatus,
  isCanceling,
  isCancelingRun = false,
  isRefreshing = false,
  hasBlockingSchemaDrift = false,
  selectedCount = 0,
  onBack,
  onEdit,
  onPrimaryAction,
  onStop,
  onRefresh,
  autoRefreshSec,
  lastUpdatedAt,
}: Props) {
  const { t } = useTranslation();
  // Re-render every 5 s so "x giây trước" keeps moving between refreshes.
  const [nowTick, setNowTick] = useState(Date.now);
  useEffect(() => {
    const id = window.setInterval(() => setNowTick(Date.now()), 5_000);
    return () => window.clearInterval(id);
  }, []);
  const agoSec = lastUpdatedAt ? Math.max(0, Math.round((nowTick - lastUpdatedAt) / 1000)) : null;
  const agoLabel = agoSec == null ? '' : agoSec < 5 ? 'vừa xong' : agoSec < 60 ? `${agoSec} giây trước` : `${Math.round(agoSec / 60)} phút trước`;
  const { data: sub } = useSubscription();
  const watchMu = useWatch();
  const unwatchMu = useUnwatch();
  const isWatching = (sub?.watch_list ?? []).some(
    (w) => w.resource_type === 'pipeline' && String(w.resource_id) === String(pipe.id),
  );
  const isWatchPending = watchMu.isPending || unwatchMu.isPending;
  const toggleWatch = () => {
    const onError = (err: unknown) => {
      toastApiError(err, isWatching ? t('pipelines.detail.header.unwatchFailed') : t('pipelines.detail.header.watchFailed'));
    };
    if (isWatching) {
      unwatchMu.mutate(
        { resource_type: 'pipeline', resource_id: String(pipe.id) },
        { onError },
      );
    } else {
      watchMu.mutate(
        { resource_type: 'pipeline', resource_id: String(pipe.id), resource_name: pipe.name },
        { onError },
      );
    }
  };

  const primaryLabel = (() => {
    if (isPreparing) return 'Đang chuẩn bị…';
    // M1a: ưu tiên waiting_source vì nó là subset của isRunInFlight nhưng
    // ngữ nghĩa khác — operator cần biết đang chờ cờ, không phải đang ingest.
    if (isWaitingSource) return t('pipelines.detail.header.primary.waitingSource');
    if (pipe.status === 'inactive')
      return t('pipelines.detail.header.primary.activateAndRun');
    if (isCancelingRun) return t('pipelines.canceling', 'Đang hủy...');
    if (isRunInFlight) return t('pipelines.detail.header.primary.running');
    if (selectedCount > 0)
      return t('pipelines.detail.header.primary.runSelected', { count: selectedCount });
    return t('pipelines.detail.header.primary.run');
  })();

  const primaryDisabled =
    isTriggering ||
    isUpdating ||
    isRunInFlight ||
    pipe.status === 'draft';

  return (
    <div className="flex flex-wrap items-start gap-3">
      <Button variant="ghost" size="sm" aria-label={t('common.back')} onClick={onBack}>
        <ArrowLeft className="h-4 w-4" />
      </Button>
      <div className="flex-1 min-w-0">
        <div className="flex items-center gap-3 flex-wrap">
          <h1 className="break-all text-xl font-semibold sm:truncate sm:text-2xl">{pipe.name}</h1>
          <StatusBadge status={pipe.status} />
          {reconciliationStatus && (
            <Badge
              variant="outline"
              className={
                reconciliationStatus === 'MATCH'
                  ? 'border-success/40 bg-success/10 text-success'
                  : reconciliationStatus === 'OBSERVED'
                    ? 'border-info-border bg-info-bg text-info-fg'
                    : reconciliationStatus === 'UNMATCH'
                      ? 'border-warning/40 bg-warning/10 text-warning'
                      : 'border-destructive/40 bg-destructive/10 text-destructive'
              }
              title="Trạng thái xấu nhất trong lần đối soát gần nhất"
            >
              {/* OBSERVED = counted by the job only, not re-checked against the
                  source — never shown as a green "Khớp". */}
              Đối soát: {reconciliationStatus === 'MATCH'
                ? 'Khớp'
                : reconciliationStatus === 'OBSERVED'
                  ? 'Theo job'
                  : reconciliationStatus === 'UNMATCH' ? 'Lệch' : 'Lỗi'}
            </Badge>
          )}
          <span className="text-xs text-muted-foreground">v{pipe.version}</span>
        </div>
        {pipe.description && (
          <p className="text-sm text-muted-foreground mt-1">{pipe.description}</p>
        )}
      </div>
      <div className="flex w-full flex-wrap items-center gap-2 sm:w-auto">
        {/* Auto-refresh status instead of a "Làm mới" button: the page
            refreshes itself; a click still forces it now. */}
        {onRefresh && (
          <button
            type="button"
            onClick={onRefresh}
            disabled={isRefreshing}
            title={`Tự cập nhật mỗi ${autoRefreshSec ?? 30} giây (10 giây khi đang chạy). Bấm để cập nhật ngay.`}
            className="hidden min-h-9 items-center gap-1.5 rounded-md px-2 text-xs text-muted-foreground hover:bg-muted hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring disabled:opacity-60 sm:inline-flex"
          >
            <RotateCw className={`h-3.5 w-3.5 ${isRefreshing ? 'animate-spin' : ''}`} aria-hidden />
            <span>Tự cập nhật{agoLabel ? ` · ${agoLabel}` : ''}</span>
          </button>
        )}
        <Button
          variant={isWatching ? 'default' : 'outline'}
          size="sm"
          className="hidden sm:inline-flex"
          onClick={toggleWatch}
          disabled={isWatchPending}
        >
          {isWatchPending ? (
            <Loader2 className="mr-1 h-4 w-4 animate-spin" />
          ) : isWatching ? (
            <><BellOff className="mr-1 h-4 w-4" />{t('notifications.unwatch')}</>
          ) : (
            <><Bell className="mr-1 h-4 w-4" />{t('notifications.watch')}</>
          )}
        </Button>
        <Button
          variant="outline"
          size="sm"
          className="hidden sm:inline-flex"
          onClick={onEdit}
          disabled={isUpdating || isRunInFlight}
          title={
            isRunInFlight
              ? t('pipelines.detail.header.editDisabledRunning')
              : undefined
          }
        >
          <Pencil className="mr-1 h-4 w-4" />
          {t('pipelines.editAction')}
        </Button>
        <Button
          className="flex-1 sm:flex-none"
          onClick={onPrimaryAction}
          disabled={primaryDisabled}
          title={
            pipe.status === 'draft'
              ? t('pipelines.detail.header.primary.draftHint')
              : hasBlockingSchemaDrift
                ? 'Có bảng chờ duyệt thay đổi schema nguồn: lần chạy bỏ qua các bảng đó, các bảng khác vẫn nạp.'
              : isWaitingSource
                ? t('pipelines.readiness.waitingTooltip')
                : undefined
          }
        >
          {isPreparing ? (
            <Loader2 className="mr-1 h-4 w-4 animate-spin" />
          ) : isWaitingSource ? (
            <Hourglass className="mr-1 h-4 w-4 animate-pulse" />
          ) : (
            <Play className="mr-1 h-4 w-4" />
          )}
          {primaryLabel}
        </Button>
        <DropdownMenu><DropdownMenuTrigger asChild><Button variant="outline" size="icon" className="sm:hidden" aria-label={t('batchWorkflow.moreActions')}><MoreHorizontal className="h-4 w-4"/></Button></DropdownMenuTrigger>
          <DropdownMenuContent align="end">
            <DropdownMenuItem disabled={isRefreshing} onSelect={onRefresh}>Cập nhật ngay</DropdownMenuItem>
            <DropdownMenuItem disabled={isWatchPending} onSelect={toggleWatch}>{t(isWatching ? 'notifications.unwatch' : 'notifications.watch')}</DropdownMenuItem>
            <DropdownMenuItem disabled={isUpdating || isRunInFlight} onSelect={onEdit}>{t('pipelines.editAction')}</DropdownMenuItem>
          </DropdownMenuContent>
        </DropdownMenu>
        {canStop && (
          <Button
            variant="destructive"
            onClick={onStop}
            disabled={isCanceling}
          >
            <Square className="mr-1 h-4 w-4 fill-current" />
            {t('pipelines.stop')}
          </Button>
        )}
      </div>
    </div>
  );
}
