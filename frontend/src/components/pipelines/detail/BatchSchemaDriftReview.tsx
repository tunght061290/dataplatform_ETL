import { useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import type { TFunction } from 'i18next';
import {
  AlertTriangle,
  ArrowRight,
  CheckCircle2,
  Loader2,
  Minus,
  Plus,
  RefreshCw,
  ShieldCheck,
} from 'lucide-react';
import { toast } from 'sonner';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import {
  useAcceptBatchSchemaDrift,
  useRecheckBatchSchemaDrift,
} from '@/hooks/usePipelines';
import { toastApiError } from '@/lib/apiError';
import type {
  BatchSchemaDriftChange,
  BatchSchemaDriftReview,
} from '@/types/pipeline';
import { formatAppDateTime } from '@/lib/formatters';

interface Props {
  pipelineId: string;
  review: BatchSchemaDriftReview;
  onEdit?: () => void;
  onRebuildStarted?: (runId: string) => void;
}

function changeLabel(t: TFunction, type: BatchSchemaDriftChange['change_type']): string {
  return t(`pipelines.batchDrift.change.${type}`, { defaultValue: type });
}

function changeIcon(type: BatchSchemaDriftChange['change_type']) {
  if (type === 'add_column') return <Plus className="h-3.5 w-3.5" />;
  if (type === 'drop_column') return <Minus className="h-3.5 w-3.5" />;
  return <ArrowRight className="h-3.5 w-3.5" />;
}

function effectText(t: TFunction, change: BatchSchemaDriftChange): string {
  if (change.change_type === 'add_column') {
    return change.sync_mode === 'incremental'
      ? t('pipelines.batchDrift.effect.addIncremental', 'Cột mới được thêm ở đích; dữ liệu lịch sử giữ NULL cho tới khi bạn nạp bù.')
      : t('pipelines.batchDrift.effect.addFull', 'Cột mới được thêm và điền dữ liệu trong lần nạp toàn bộ tiếp theo.');
  }
  if (change.change_type === 'drop_column') {
    return change.sync_mode === 'full_load'
      ? t('pipelines.batchDrift.effect.dropFull', 'Hệ thống tạo bảng thay thế từ nguồn; bảng cũ chỉ được giữ tạm trong lúc chuyển đổi, rồi được xóa khi hoàn tất.')
      : t('pipelines.batchDrift.effect.dropIncremental', 'Cột và dữ liệu lịch sử ở đích vẫn được giữ nguyên; các lần sau không ghi vào cột này.');
  }
  if (change.change_type === 'type_change') {
    return change.sync_mode === 'full_load'
      ? t('pipelines.batchDrift.effect.typeFull', 'Hệ thống tạo bảng thay thế, đối soát rồi mới chuyển sang sử dụng; bảng cũ được giữ tạm trong lúc chuyển đổi và xóa sau khi hoàn tất.')
      : t('pipelines.batchDrift.effect.typeIncremental', 'Không tự áp dụng cho nạp bù vì có thể làm sai dữ liệu lịch sử.');
  }
  return change.sync_mode === 'full_load' && change.severity === 'breaking'
    ? t('pipelines.batchDrift.effect.nullableRebuild', 'Hệ thống tạo lại bảng an toàn và chỉ chuyển sang bản mới sau khi đối soát đạt.')
    : t('pipelines.batchDrift.effect.metadataOnly', 'Chỉ cập nhật mô tả schema; dữ liệu đích hiện tại không bị xóa.');
}

export default function BatchSchemaDriftReview({
  pipelineId,
  review,
  onEdit,
  onRebuildStarted,
}: Props) {
  const { t } = useTranslation();
  const [open, setOpen] = useState(false);
  const recheck = useRecheckBatchSchemaDrift();
  const accept = useAcceptBatchSchemaDrift();
  // Acceptance is newer than the preceding recheck. Prioritising recheck
  // here left the stale paused banner visible until a network refetch.
  const activeReview = accept.data ?? recheck.data ?? review;
  const isPending = recheck.isPending || accept.isPending;

  const groups = useMemo(() => {
    const byTable = new Map<string, BatchSchemaDriftChange[]>();
    for (const change of activeReview.changes) {
      const key = `${change.table_id}:${change.source_schema ?? ''}.${change.source_table}`;
      const current = byTable.get(key) ?? [];
      current.push(change);
      byTable.set(key, current);
    }
    return [...byTable.values()];
  }, [activeReview.changes]);

  const runRecheck = async () => {
    try {
      const result = await recheck.mutateAsync({ id: pipelineId });
      if (!result.has_pending) {
        toast.success(t('pipelines.batchDrift.matched', 'Schema nguồn đã khớp lại'), { description: result.message });
        setOpen(false);
      }
    } catch (error) {
      toastApiError(error, t('pipelines.batchDrift.recheckError', 'Không kiểm tra lại được schema nguồn'));
    }
  };

  const openReview = () => {
    setOpen(true);
    void runRecheck();
  };

  const acceptSchema = async () => {
    if (!activeReview.fingerprint) return;
    try {
      const result = await accept.mutateAsync({
        id: pipelineId,
        fingerprint: activeReview.fingerprint,
      });
      const runId = result.rebuild_run_id;
      const launchFailed = result.rebuild_run_status === 'failed';
      const options = {
        description: result.message,
        duration: runId ? 10_000 : undefined,
        action: runId && onRebuildStarted
          ? {
              label: launchFailed
                ? t('pipelines.batchDrift.viewAndRerun', 'Xem và chạy lại')
                : t('pipelines.batchDrift.followRun', 'Theo dõi lần chạy'),
              onClick: () => onRebuildStarted(runId),
            }
          : undefined,
      };
      if (launchFailed) {
        toast.error(t('pipelines.batchDrift.launchFailed', 'Đã duyệt schema nhưng chưa khởi động được'), options);
      } else {
        toast.success(
          runId
            ? t('pipelines.batchDrift.rebuilding', 'Đang tạo lại bảng an toàn')
            : t('pipelines.batchDrift.accepted', 'Đã chấp nhận schema mới'),
          options,
        );
      }
      setOpen(false);
    } catch (error) {
      toastApiError(error, t('pipelines.batchDrift.acceptError', 'Không thể chấp nhận schema mới'));
    }
  };

  // The newest answer wins: after "Chấp nhận" / "Kiểm tra lại" returned
  // has_pending=false, the stale prop kept the banner up until a refetch.
  if (!activeReview.has_pending) return null;

  return (
    <>
      <div className="flex flex-col gap-3 rounded-md border border-amber-300 bg-amber-50 p-3 dark:border-amber-900 dark:bg-amber-950/30 sm:flex-row sm:items-center">
        <AlertTriangle className="h-5 w-5 shrink-0 text-amber-700 dark:text-amber-400" />
        <div className="min-w-0 flex-1">
          <div className="text-sm font-medium text-amber-900 dark:text-amber-200">
            {t('pipelines.batchDrift.pausedTitle', 'Có bảng chờ duyệt thay đổi schema nguồn')}
          </div>
          <div className="mt-0.5 text-xs text-muted-foreground">
            {t('pipelines.batchDrift.pausedBody', 'Bảng bị ảnh hưởng được bỏ qua tới khi duyệt; các bảng khác vẫn chạy theo lịch. Dữ liệu đích chưa bị xóa.')}
          </div>
        </div>
        <Button size="sm" variant="outline" onClick={openReview}>
          <ShieldCheck className="mr-1.5 h-4 w-4" />
          {t('pipelines.batchDrift.open', 'Xử lý thay đổi schema')}
        </Button>
      </div>

      <Dialog
        open={open}
        onOpenChange={(nextOpen) => {
          if (!isPending) setOpen(nextOpen);
        }}
      >
        <DialogContent className="flex max-h-[min(88dvh,760px)] w-[calc(100%-2rem)] max-w-3xl flex-col overflow-hidden">
          <DialogHeader className="shrink-0">
            <DialogTitle>{t('pipelines.batchDrift.title', 'Xử lý thay đổi schema nguồn')}</DialogTitle>
            <DialogDescription>
              {t('pipelines.batchDrift.subtitle', 'Hệ thống chỉ kiểm tra lại các bảng bị ảnh hưởng. Không xóa bảng hoặc dữ liệu đích.')}
            </DialogDescription>
          </DialogHeader>

          <div className="min-h-0 flex-1 space-y-3 overflow-y-auto overscroll-contain pr-2">
            {recheck.isPending && !recheck.data ? (
              <div
                role="status"
                aria-live="polite"
                className="flex min-h-44 items-center justify-center gap-2 text-sm text-muted-foreground"
              >
                <Loader2 className="h-4 w-4 animate-spin" />
                {t('pipelines.batchDrift.recrawling', 'Đang crawl lại schema của bảng bị thay đổi...')}
              </div>
            ) : (
              <>
                {activeReview.checked_at && (
                  <div className="flex items-center gap-2 rounded-md border bg-muted/30 px-3 py-2 text-xs text-muted-foreground">
                    <CheckCircle2 className="h-4 w-4 text-success" />
                    {t('pipelines.batchDrift.checkedAt', {
                      defaultValue: 'Đã kiểm tra trực tiếp nguồn lúc {{at}}',
                      at: formatAppDateTime(activeReview.checked_at),
                    })}
                  </div>
                )}

                {recheck.isError && (
                  <div
                    role="alert"
                    className="flex items-start gap-2 rounded-md border border-destructive/40 bg-destructive/10 p-3 text-xs text-destructive"
                  >
                    <AlertTriangle className="mt-0.5 h-4 w-4 shrink-0" />
                    <div>
                      <div className="font-medium">{t('pipelines.batchDrift.notChecked', 'Chưa kiểm tra được schema mới nhất')}</div>
                      <p className="mt-1 text-muted-foreground">
                        {t(
                          'pipelines.batchDrift.notCheckedBody',
                          'Pipeline vẫn tạm dừng và dữ liệu đích không thay đổi. Kiểm tra kết nối nguồn rồi bấm “Kiểm tra lại”.',
                        )}
                      </p>
                    </div>
                  </div>
                )}

                {activeReview.blockers.length > 0 && (
                  <div
                    role="alert"
                    className="rounded-md border border-destructive/40 bg-destructive/10 p-3"
                  >
                    <div className="text-sm font-medium text-destructive">
                      {t('pipelines.batchDrift.cannotAccept', 'Chưa thể tự động chấp nhận')}
                    </div>
                    <ul className="mt-1.5 space-y-1 text-xs text-muted-foreground">
                      {activeReview.blockers.map((blocker) => (
                        <li key={blocker}>• {blocker}</li>
                      ))}
                    </ul>
                  </div>
                )}

                {activeReview.requires_rebuild && activeReview.blockers.length === 0 && (
                  <div className="rounded-md border border-blue-200 bg-blue-50 p-3 text-xs text-blue-950 dark:border-blue-900 dark:bg-blue-950/20 dark:text-blue-100">
                    <div className="font-medium">{t('pipelines.batchDrift.rebuildTitle', 'Tạo lại an toàn, không ghi đè bảng hiện tại')}</div>
                    <p className="mt-1 leading-relaxed text-blue-900/80 dark:text-blue-100/80">
                      {t(
                        'pipelines.batchDrift.rebuildBody',
                        'Sau khi xác nhận, hệ thống tự chạy riêng bảng bị ảnh hưởng, đối soát đủ cột và số dòng rồi mới chuyển sang bản mới. Bản cũ được giữ tạm để khôi phục nếu chuyển đổi thất bại, và được xóa sau khi chuyển đổi thành công. Không có bản dự phòng để quay lại sau thời điểm đó.',
                      )}
                    </p>
                  </div>
                )}

                {groups.map((changes) => {
                  const first = changes[0];
                  const possibleRename =
                    changes.some((item) => item.change_type === 'add_column') &&
                    changes.some((item) => item.change_type === 'drop_column');
                  return (
                    <section key={first.table_id} className="rounded-md border bg-card">
                      <div className="flex flex-wrap items-center justify-between gap-2 border-b px-3 py-2.5">
                        <div className="font-mono text-sm font-medium">
                          <span className="text-muted-foreground">
                            {first.source_schema ? `${first.source_schema}.` : ''}
                          </span>
                          {first.source_table}
                        </div>
                        <Badge variant="outline">
                          {first.sync_mode === 'full_load'
                            ? t('pipelines.batchDrift.modeFull', 'Nạp lại toàn bộ')
                            : t('pipelines.batchDrift.modeIncremental', 'Nạp bù')}
                        </Badge>
                      </div>
                      <div className="space-y-2 p-3">
                        {possibleRename && (
                          <div className="rounded-md bg-muted/50 px-2.5 py-2 text-xs text-muted-foreground">
                            {first.sync_mode === 'full_load'
                              ? t('pipelines.batchDrift.renameFull', 'Có cả cột thêm và cột xóa. Hệ thống không tự đoán đây là đổi tên: bảng thay thế bám đúng schema nguồn; bảng cũ được giữ tạm trong lúc chuyển đổi và xóa sau khi hoàn tất.')
                              : t('pipelines.batchDrift.renameIncremental', 'Có cả cột thêm và cột xóa. Hệ thống không tự đoán đây là đổi tên: cột cũ và dữ liệu lịch sử ở đích được giữ, cột mới được thêm riêng.')}
                          </div>
                        )}
                        {changes.map((change) => (
                          <div
                            key={`${change.change_type}:${change.column_name}:${change.from_type}:${change.to_type}`}
                            className="rounded-md border px-3 py-2.5"
                          >
                            <div className="flex flex-wrap items-center gap-2 text-xs">
                              <span className="inline-flex items-center gap-1 font-medium">
                                {changeIcon(change.change_type)}
                                {changeLabel(t, change.change_type)}
                              </span>
                              <code className="font-semibold">{change.column_name}</code>
                              {(change.from_type || change.to_type) && (
                                <span className="inline-flex items-center gap-1 text-muted-foreground">
                                  <code>{change.from_type ?? '—'}</code>
                                  <ArrowRight className="h-3 w-3" />
                                  <code>{change.to_type ?? '—'}</code>
                                </span>
                              )}
                            </div>
                            <p className="mt-1 text-xs leading-relaxed text-muted-foreground">
                              {effectText(t, change)}
                            </p>
                          </div>
                        ))}
                      </div>
                    </section>
                  );
                })}
              </>
            )}
          </div>

          <DialogFooter className="shrink-0 border-t pt-4 sm:justify-between">
            <Button
              variant="ghost"
              className="w-full sm:w-auto"
              onClick={() => setOpen(false)}
              disabled={isPending}
            >
              {t('pipelines.batchDrift.later', 'Để sau')}
            </Button>
            <div className="flex w-full flex-col-reverse gap-2 sm:w-auto sm:flex-row">
              <Button
                variant="outline"
                className="w-full sm:w-auto"
                onClick={() => void runRecheck()}
                disabled={isPending}
              >
                {recheck.isPending ? (
                  <Loader2 className="mr-1.5 h-4 w-4 animate-spin" />
                ) : (
                  <RefreshCw className="mr-1.5 h-4 w-4" />
                )}
                {t('pipelines.batchDrift.recheck', 'Kiểm tra lại')}
              </Button>
              {recheck.isError ? null : activeReview.blockers.length > 0 && onEdit ? (
                <Button
                  className="w-full sm:w-auto"
                  onClick={() => {
                    setOpen(false);
                    onEdit();
                  }}
                  disabled={isPending}
                >
                  {t('pipelines.batchDrift.editLoad', 'Chỉnh cách nạp dữ liệu')}
                </Button>
              ) : (
                <Button
                  className="w-full sm:w-auto"
                  onClick={() => void acceptSchema()}
                  disabled={isPending || !activeReview.can_accept || !activeReview.fingerprint}
                >
                  {accept.isPending ? (
                    <Loader2 className="mr-1.5 h-4 w-4 animate-spin" />
                  ) : (
                    <ShieldCheck className="mr-1.5 h-4 w-4" />
                  )}
                  {activeReview.requires_rebuild
                    ? t('pipelines.batchDrift.rebuild', 'Tạo lại bảng an toàn')
                    : t('pipelines.batchDrift.acceptContinue', 'Chấp nhận thay đổi & tiếp tục')}
                </Button>
              )}
            </div>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </>
  );
}
