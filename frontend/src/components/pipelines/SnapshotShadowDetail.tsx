import { useState } from 'react';
import { useNavigate } from 'react-router-dom';
import { rowActionProps } from '@/lib/rowLink';
import {
  AlertTriangle,
  Activity,
  ArrowLeft,
  CheckCircle2,
  Clock3,
  Database,
  FolderSync,
  Gauge,
  History,
  LoaderCircle,
  Pencil,
  RefreshCw,
  RotateCcw,
  Search,
  Send,
  Settings,
  Square,
  TableProperties,
  Zap,
} from 'lucide-react';
import { toast } from 'sonner';

import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Checkbox } from '@/components/ui/checkbox';
import { ConfirmDialog } from '@/components/ui/confirm-dialog';
import { Input } from '@/components/ui/input';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { TablePagination } from '@/components/ui/table-pagination';
import { useConnection, useTestConnectionById } from '@/hooks/useConnections';
import {
  useCancelPipelineRun,
  useRunSnapshot,
  useSnapshotObservations,
  useSnapshotSummary,
} from '@/hooks/usePipelines';
import { toastApiError } from '@/lib/apiError';
import { cn } from '@/lib/utils';
import type {
  Pipeline,
  SnapshotFileObservation,
  SnapshotObservation,
  SnapshotState,
} from '@/types/pipeline';
import SnapshotPipelineDialog from './SnapshotPipelineDialog';
import { formatAppDateTime } from '@/lib/formatters';

const STATE_LABEL: Record<SnapshotState, string> = {
  discovered: 'Đã phát hiện',
  waiting_files: 'Chờ đủ file',
  ready: 'Sẵn sàng',
  validated: 'File hợp lệ',
  legacy_success: 'Luồng cũ thành công',
  gold_running: 'Đang nạp dữ liệu',
  gold_success: 'Đối soát khớp',
  gold_failed: 'Có file lỗi',
  validation_failed: 'File không hợp lệ',
  missing: 'Thiếu snapshot',
};

const RUN_LABEL: Record<string, string> = {
  pending: 'Đang chờ',
  running: 'Đang chạy',
  waiting_source: 'Chờ nguồn',
  success: 'Thành công',
  partial_success: 'Thiếu thông báo',
  failed: 'Thất bại',
  canceling: 'Đang hủy',
  canceled: 'Đã hủy',
};

const TELEGRAM_LABEL: Record<string, string> = {
  pending: 'Đang chờ',
  sent: 'Đã gửi',
  skipped: 'Chưa cấu hình',
  failed: 'Gửi lỗi',
};

const STAGE_LABEL: Record<string, string> = {
  queued: 'Đang chờ worker',
  connecting_source: 'Kết nối nguồn SSH',
  discovering_snapshot: 'Kiểm tra folder và metadata',
  loading_gold: 'Chuẩn bị nạp dữ liệu',
  connecting_target: 'Kết nối database đích',
  loading_raw: 'Đọc CSV vào Raw',
  raw_loaded: 'Đã đọc vào Raw',
  loading_typed: 'Chuẩn hóa kiểu dữ liệu',
  typed_loaded: 'Đã chuẩn hóa dữ liệu',
  publishing: 'Công bố Current / History',
  published: 'Đã ghi Current / History',
  reconciling: 'Đối soát từng bảng',
  reconciled: 'Đối soát hoàn tất',
  writing_quality_log: 'Ghi nhật ký quality Oracle',
  skipped_after_error: 'Bỏ qua do lỗi trước đó',
  orphaned: 'Worker đã dừng',
  notifying_telegram: 'Gửi thông báo Telegram',
  completed: 'Đã hoàn tất',
  notification_failed: 'Dữ liệu xong, gửi Telegram lỗi',
};

const FILE_LABEL: Record<SnapshotFileObservation['state'], string> = {
  observed: 'Đã phát hiện',
  stable: 'Ổn định',
  validated: 'Chờ nạp',
  loading: 'Đang nạp',
  reconciled: 'Khớp',
  load_failed: 'Nạp lỗi',
  mismatch: 'Đối soát lệch',
  invalid: 'File không hợp lệ',
  missing: 'Thiếu file',
};

const RETRYABLE_FILE_STATES = new Set<SnapshotFileObservation['state']>([
  'load_failed', 'mismatch', 'invalid', 'missing',
]);

function number(value: number | null | undefined) {
  return value == null || Number.isNaN(value) ? '—' : value.toLocaleString('vi-VN');
}

function dateTime(value: string | null | undefined) {
  if (!value) return '—';
  return formatAppDateTime(value);
}

function elapsed(seconds: number | null | undefined) {
  if (seconds == null || seconds < 0) return '—';
  const hours = Math.floor(seconds / 3600);
  const minutes = Math.floor((seconds % 3600) / 60);
  const remainder = Math.floor(seconds % 60);
  if (hours) return `${hours}g ${minutes}p ${remainder}s`;
  if (minutes) return `${minutes}p ${remainder}s`;
  return `${remainder}s`;
}

function snapshotBadge(item: SnapshotObservation) {
  const failed = ['gold_failed', 'validation_failed', 'missing'].includes(item.state);
  const success = item.state === 'gold_success';
  return (
    <Badge
      variant={failed ? 'destructive' : 'outline'}
      className={success ? 'border-emerald-500/60 bg-emerald-50 text-emerald-700 dark:bg-emerald-950/30 dark:text-emerald-300' : undefined}
    >
      {item.state === 'gold_running' && <LoaderCircle className="mr-1 h-3 w-3 animate-spin" />}
      {STATE_LABEL[item.state]}
    </Badge>
  );
}

function fileBadge(state: SnapshotFileObservation['state']) {
  const failed = RETRYABLE_FILE_STATES.has(state);
  const success = state === 'reconciled';
  return (
    <Badge
      variant={failed ? 'destructive' : 'outline'}
      className={success ? 'border-emerald-500/60 bg-emerald-50 text-emerald-700' : undefined}
    >
      {state === 'loading' && <LoaderCircle className="mr-1 h-3 w-3 animate-spin" />}
      {FILE_LABEL[state]}
    </Badge>
  );
}

interface RetryRequest {
  snapshotKey: string;
  tables: string[];
  labels: string[];
}

interface Props {
  pipe: Pipeline;
  onBack: () => void;
}

export default function SnapshotShadowDetail({ pipe, onBack }: Props) {
  const [editOpen, setEditOpen] = useState(false);
  // The clicked snapshot is remembered whole so it stays open after the
  // history pager moves to a page that no longer contains it.
  const [pinnedSnapshot, setPinnedSnapshot] = useState<SnapshotObservation | null>(null);
  const [historyPage, setHistoryPage] = useState(1);
  const [historyPageSize, setHistoryPageSize] = useState(10);
  const [filePage, setFilePage] = useState(1);
  const [filePageSize, setFilePageSize] = useState(20);
  const [fileQuery, setFileQuery] = useState('');
  const [onlyProblemFiles, setOnlyProblemFiles] = useState(false);
  const [retryRequest, setRetryRequest] = useState<RetryRequest | null>(null);
  const [runLatestOpen, setRunLatestOpen] = useState(false);
  const [stopOpen, setStopOpen] = useState(false);
  const [fileSelection, setFileSelection] = useState<{ snapshotKey: string; tables: string[] }>({
    snapshotKey: '',
    tables: [],
  });
  const navigate = useNavigate();
  const cfg = pipe.snapshot_config!;
  // The worker queues a pipeline at each delivery window plus its delay.
  const scheduleLabel = (cfg.expected_windows ?? []).map((window) => {
    const total = Number(window.slice(0, 2)) * 60 + Number(window.slice(2, 4)) + (cfg.schedule_delay_minutes ?? 0);
    return `${String(Math.floor(total / 60) % 24).padStart(2, '0')}:${String(total % 60).padStart(2, '0')}`;
  }).join(' / ') || '—';
  const connectionQ = useConnection(pipe.source_connection_id);
  const summaryQ = useSnapshotSummary(pipe.id, true);
  const observationsQ = useSnapshotObservations(pipe.id, true, {
    limit: historyPageSize,
    offset: (historyPage - 1) * historyPageSize,
  });
  const testMu = useTestConnectionById();
  const runMu = useRunSnapshot();
  const cancelMu = useCancelPipelineRun();
  const latest = summaryQ.data?.latest;
  const latestRun = summaryQ.data?.latest_run;
  const observations = observationsQ.data?.items ?? [];
  const historyTotal = observationsQ.data?.total ?? 0;
  const selectedSnapshot = (pinnedSnapshot && (
    observations.find((item) => item.snapshot_key === pinnedSnapshot.snapshot_key)
    ?? (latest?.snapshot_key === pinnedSnapshot.snapshot_key ? latest : pinnedSnapshot)
  ))
    ?? latest
    ?? observations[0];
  // Only page 1 starts with the newest snapshot; the summary always knows it.
  const newestSnapshotKey = latest?.snapshot_key
    ?? (historyPage === 1 ? observations[0]?.snapshot_key : undefined);
  const connectionReady = summaryQ.data?.connection_ready
    ?? Boolean(connectionQ.data?.secret_configured && connectionQ.data?.last_test_status === 'success');
  const secretConfigured = connectionQ.data?.secret_configured ?? false;
  const telegramReady = summaryQ.data?.telegram_ready ?? false;
  const runActive = ['pending', 'running', 'waiting_source', 'canceling'].includes(latestRun?.status ?? '');
  const canRun = pipe.status === 'active' && connectionReady && telegramReady && !runActive;
  const reconciliationStatus = String(latestRun?.details.reconciliation_status ?? '—');
  const telegramStatus = String(latestRun?.details.telegram_status ?? '—');
  const qualityLog = latestRun?.details.quality_log
    && typeof latestRun.details.quality_log === 'object'
    ? latestRun.details.quality_log as Record<string, unknown>
    : null;
  const selectedBelongsToFailedRun = latestRun?.status === 'failed'
    && selectedSnapshot?.details.run_id === latestRun.id;
  const effectiveFileState = (file: SnapshotFileObservation) => (
    selectedBelongsToFailedRun && file.state === 'loading' ? 'load_failed' : file.state
  );
  const failedFiles = (selectedSnapshot?.files ?? []).filter((file) => (
    RETRYABLE_FILE_STATES.has(effectiveFileState(file))
  ));
  const canRetrySelected = canRun && selectedSnapshot?.snapshot_key === newestSnapshotKey;
  const selectedTables = fileSelection.snapshotKey === selectedSnapshot?.snapshot_key
    ? fileSelection.tables
    : [];
  const selectableFiles = selectedSnapshot?.files ?? [];
  const normalizedFileQuery = fileQuery.trim().toLowerCase();
  const filteredFiles = selectableFiles.filter((file) => {
    if (onlyProblemFiles && !RETRYABLE_FILE_STATES.has(effectiveFileState(file))) return false;
    if (!normalizedFileQuery) return true;
    return file.file_name.toLowerCase().includes(normalizedFileQuery)
      || file.source_table.toLowerCase().includes(normalizedFileQuery);
  });
  const filePageCount = Math.max(1, Math.ceil(filteredFiles.length / filePageSize));
  const currentFilePage = Math.min(filePage, filePageCount);
  const pagedFiles = filteredFiles.slice(
    (currentFilePage - 1) * filePageSize,
    currentFilePage * filePageSize,
  );
  // The header checkbox acts on every file the filter matches, across pages.
  const allFilesSelected = filteredFiles.length > 0
    && filteredFiles.every((file) => selectedTables.includes(file.source_table));
  const someFilesSelected = !allFilesSelected
    && filteredFiles.some((file) => selectedTables.includes(file.source_table));
  const rawProgress = latestRun?.details.progress;
  const progress = rawProgress && typeof rawProgress === 'object'
    ? rawProgress as Record<string, unknown>
    : {};
  const stage = String(progress.stage ?? latestRun?.details.stage ?? 'queued');
  const stageCompleted = Number(progress.completed ?? 0);
  const stageTotal = Number(progress.total ?? latestRun?.total_tables ?? 0);
  const stagePercent = stageTotal > 0
    ? Math.min(100, Math.max(0, Math.round((stageCompleted / stageTotal) * 100)))
    : 0;
  const currentTable = typeof progress.current_table === 'string'
    ? progress.current_table
    : null;

  const nextAction = (() => {
    if (pipe.status !== 'active') return 'Pipeline đang tạm dừng. Hãy bật lại tại danh sách pipeline.';
    if (!connectionReady) return 'Nguồn SSH chưa sẵn sàng. Hãy lưu mật khẩu và test lại connection.';
    if (!telegramReady) return 'Chưa có nhóm Telegram Snapshot SSH đã gửi thử thành công.';
    if (runActive) return `Run #${latestRun?.run_number} đang xử lý. Màn hình tự cập nhật mỗi 10 giây.`;
    return null;
  })();

  const refresh = async () => {
    await Promise.all([observationsQ.refetch(), summaryQ.refetch(), connectionQ.refetch()]);
  };

  const runLatest = async () => {
    try {
      const result = await runMu.mutateAsync({ pipelineId: pipe.id });
      toast.success('Đã xếp lịch đồng bộ snapshot mới nhất', { description: result.message });
      window.setTimeout(() => void refresh(), 3000);
    } catch (error: unknown) {
      toastApiError(error, 'Không thể bắt đầu đồng bộ');
    }
  };

  const stopRun = async () => {
    if (!latestRun) return;
    try {
      await cancelMu.mutateAsync({ pipelineId: pipe.id, runId: latestRun.id });
      toast.success(`Đã gửi tín hiệu dừng Run #${latestRun.run_number}`, {
        description: 'Worker sẽ dừng ở điểm an toàn kế tiếp. Bảng đã publish giữ nguyên.',
      });
      window.setTimeout(() => void refresh(), 2000);
    } catch (error: unknown) {
      toastApiError(error, 'Không thể dừng run');
    }
  };

  const confirmRetry = async () => {
    if (!retryRequest) return;
    try {
      const result = await runMu.mutateAsync({
        pipelineId: pipe.id,
        snapshotKey: retryRequest.snapshotKey,
        sourceTables: retryRequest.tables,
      });
      toast.success(`Đã xếp lịch đồng bộ lại ${retryRequest.tables.length} file`, {
        description: result.message,
      });
      setFileSelection({ snapshotKey: '', tables: [] });
      setRetryRequest(null);
      window.setTimeout(() => void refresh(), 3000);
    } catch (error: unknown) {
      toastApiError(error, 'Không thể đồng bộ file');
    }
  };

  const toggleFile = (table: string, checked: boolean) => {
    if (!selectedSnapshot || !canRetrySelected) return;
    setFileSelection((current) => {
      const tables = current.snapshotKey === selectedSnapshot.snapshot_key
        ? current.tables
        : [];
      return {
        snapshotKey: selectedSnapshot.snapshot_key,
        tables: checked
          ? Array.from(new Set([...tables, table]))
          : tables.filter((item) => item !== table),
      };
    });
  };

  const toggleAllFiles = (checked: boolean) => {
    if (!selectedSnapshot || !canRetrySelected) return;
    const matched = filteredFiles.map((file) => file.source_table);
    const matchedSet = new Set(matched);
    setFileSelection({
      snapshotKey: selectedSnapshot.snapshot_key,
      tables: checked
        ? Array.from(new Set([...selectedTables, ...matched]))
        : selectedTables.filter((table) => !matchedSet.has(table)),
    });
  };

  const selectSnapshot = (item: SnapshotObservation) => {
    setPinnedSnapshot(item);
    setFilePage(1);
  };

  const syncSelectedFiles = () => {
    if (!selectedSnapshot || selectedTables.length === 0) return;
    const selectedSet = new Set(selectedTables);
    const files = selectableFiles.filter((file) => selectedSet.has(file.source_table));
    setRetryRequest({
      snapshotKey: selectedSnapshot.snapshot_key,
      tables: files.map((file) => file.source_table),
      labels: files.map((file) => file.file_name),
    });
  };

  const testSsh = async () => {
    try {
      const result = await testMu.mutateAsync(pipe.source_connection_id);
      if (result.success) {
        toast.success('Nguồn SSH hoạt động', { description: result.message });
        await refresh();
      } else toast.error('Chưa đọc được nguồn SSH', { description: result.message });
    } catch (error: unknown) {
      toastApiError(error, 'Không test được kết nối');
    }
  };

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-start justify-between gap-3">
        <div className="flex items-start gap-3">
          <Button variant="ghost" size="icon" onClick={onBack} aria-label="Quay lại"><ArrowLeft className="h-4 w-4" /></Button>
          <div>
            <div className="flex flex-wrap items-center gap-2">
              <h1 className="text-xl font-semibold">{pipe.name}</h1>
              <Badge variant="outline" className="border-teal-400/60 text-teal-700">Snapshot SSH</Badge>
              <Badge variant="outline">{pipe.status === 'active' ? 'Đang hoạt động' : 'Tạm dừng'}</Badge>
            </div>
            <p className="mt-1 text-sm text-muted-foreground">
              {connectionQ.data?.host ?? '—'}:{connectionQ.data?.port ?? 22}
              {' '}→ Raw {cfg.raw_database ?? cfg.target_database}
              {' '}→ Current / History {cfg.target_database}
              {' '}· {scheduleLabel}
            </p>
          </div>
        </div>
        <div className="flex flex-wrap gap-2">
          <Button variant="ghost" size="icon" onClick={() => void refresh()} disabled={observationsQ.isFetching || summaryQ.isFetching} title="Làm mới" aria-label="Làm mới"><RefreshCw className={cn('h-4 w-4', (observationsQ.isFetching || summaryQ.isFetching) && 'animate-spin')} /></Button>
          <Button variant="outline" onClick={() => setEditOpen(true)}><Pencil className="mr-2 h-4 w-4" />Cấu hình</Button>
          <Button variant="outline" onClick={() => secretConfigured ? void testSsh() : navigate(`/connections?edit=${pipe.source_connection_id}`)} disabled={testMu.isPending}>
            {secretConfigured ? <Zap className="mr-2 h-4 w-4" /> : <Settings className="mr-2 h-4 w-4" />}{secretConfigured ? 'Test SSH' : 'Cấu hình SSH'}
          </Button>
          {runActive && (
            <Button
              variant="destructive"
              onClick={() => setStopOpen(true)}
              disabled={cancelMu.isPending || latestRun?.status === 'canceling'}
              title={latestRun?.status === 'canceling' ? 'Đang dừng…' : 'Dừng run đang chạy'}
            >
              {cancelMu.isPending || latestRun?.status === 'canceling'
                ? <LoaderCircle className="mr-2 h-4 w-4 animate-spin" />
                : <Square className="mr-2 h-4 w-4" />}
              {latestRun?.status === 'canceling' ? 'Đang dừng…' : 'Dừng chạy'}
            </Button>
          )}
          <Button onClick={() => setRunLatestOpen(true)} disabled={!canRun || runMu.isPending} title={nextAction ?? undefined}>
            {runMu.isPending ? <LoaderCircle className="mr-2 h-4 w-4 animate-spin" /> : <FolderSync className="mr-2 h-4 w-4" />}Đồng bộ mới nhất
          </Button>
        </div>
      </div>

      <div className="flex flex-wrap gap-x-5 gap-y-2 rounded-md border bg-card px-4 py-3 text-sm">
        <span className={connectionReady ? 'text-emerald-700' : 'text-destructive'}><CheckCircle2 className="mr-1 inline h-4 w-4" />SSH {connectionReady ? 'sẵn sàng' : 'chưa sẵn sàng'}</span>
        {cfg.notify_telegram === false ? (
          <span className="text-muted-foreground"><Send className="mr-1 inline h-4 w-4" />Telegram tắt</span>
        ) : (
          <span className={telegramReady ? 'text-emerald-700' : 'text-destructive'}><Send className="mr-1 inline h-4 w-4" />Telegram {telegramReady ? 'sẵn sàng' : 'chưa sẵn sàng'}</span>
        )}
        <span className={cfg.quality_connection_id ? 'text-emerald-700' : 'text-muted-foreground'}><Database className="mr-1 inline h-4 w-4" />Quality Oracle {cfg.quality_connection_id ? 'đã cấu hình' : 'không dùng'}</span>
        <span><Clock3 className="mr-1 inline h-4 w-4" />Lịch {scheduleLabel}</span>
        <span className="text-muted-foreground">Platform thực thi trực tiếp trên worker .97</span>
      </div>

      {nextAction && (
        <div className="flex items-center justify-between gap-3 rounded-md border border-amber-300 bg-amber-50 p-3 text-sm dark:bg-amber-950/20">
          <div className="flex items-start gap-2"><AlertTriangle className="mt-0.5 h-4 w-4 text-amber-700" /><span>{nextAction}</span></div>
          {!connectionReady && <Button size="sm" onClick={() => navigate(`/connections?edit=${pipe.source_connection_id}`)}>Cấu hình SSH</Button>}
          {connectionReady && !telegramReady && <Button size="sm" onClick={() => navigate('/settings?tab=system&sub=telegram')}>Cấu hình Telegram</Button>}
        </div>
      )}

      {latestRun?.status === 'failed' && (
        <div className="flex flex-wrap items-center justify-between gap-3 rounded-md border border-destructive/50 bg-destructive/5 p-3 text-sm">
          <div><div className="font-medium">Run #{latestRun.run_number} thất bại</div><div className="mt-1 break-all text-xs text-muted-foreground">{latestRun.error_message ?? 'Kiểm tra file snapshot trên nguồn SSH.'}</div></div>
          {failedFiles.length > 0 && canRetrySelected && <Button variant="outline" size="sm" onClick={() => setRetryRequest({ snapshotKey: selectedSnapshot!.snapshot_key, tables: failedFiles.map((f) => f.source_table), labels: failedFiles.map((f) => f.file_name) })}><RotateCcw className="mr-1 h-4 w-4" />Chạy lại {failedFiles.length} file lỗi</Button>}
        </div>
      )}

      {latestRun && (
        <div className="rounded-md border bg-card p-4">
          <div className="flex flex-wrap items-start justify-between gap-2">
            <div>
              <div className="flex items-center gap-2 text-sm font-medium">
                {runActive && <LoaderCircle className="h-4 w-4 animate-spin text-primary" />}
                {STAGE_LABEL[stage] ?? stage}
              </div>
              <div className="mt-1 text-xs text-muted-foreground">
                {currentTable
                  ? `Đang xử lý ${currentTable}.csv`
                  : runActive
                    ? 'Đang chuẩn bị danh sách file'
                    : latestRun.status === 'success' || latestRun.status === 'partial_success'
                      ? 'Đã xử lý xong toàn bộ file'
                      : 'Không còn file đang xử lý'}
                {' · '}Heartbeat {dateTime(latestRun.heartbeat_at)}
              </div>
            </div>
            <div className="text-right text-xs text-muted-foreground">
              <div>{stageTotal > 0 ? `${number(stageCompleted)} / ${number(stageTotal)} bảng trong bước này` : 'Đang chuẩn bị'}</div>
              <div>Đã chạy {elapsed(latestRun.elapsed_seconds)}</div>
            </div>
          </div>
          <div className="mt-3 h-2 overflow-hidden rounded-full bg-muted" aria-label="Tiến độ bước hiện tại">
            <div className="h-full rounded-full bg-primary transition-all" style={{ width: `${stagePercent}%` }} />
          </div>
        </div>
      )}

      <div className="grid grid-cols-2 gap-3 lg:grid-cols-3 xl:grid-cols-6">
        <Card><CardHeader className="pb-2"><CardTitle className="text-xs text-muted-foreground">Run gần nhất</CardTitle></CardHeader><CardContent className="text-lg font-semibold">{latestRun ? `#${latestRun.run_number} · ${RUN_LABEL[latestRun.status] ?? latestRun.status}` : '—'}</CardContent></Card>
        <Card><CardHeader className="pb-2"><CardTitle className="flex items-center gap-1 text-xs text-muted-foreground"><Activity className="h-3.5 w-3.5" />Tiến độ bảng</CardTitle></CardHeader><CardContent><div className="text-lg font-semibold tabular-nums">{latestRun ? `${number(latestRun.tables_succeeded)} / ${number(latestRun.total_tables)}` : '—'}</div><div className="mt-1 text-xs text-muted-foreground">{latestRun?.tables_failed ? `${number(latestRun.tables_failed)} bảng lỗi` : 'Đã đối soát / tổng số'}</div></CardContent></Card>
        <Card><CardHeader className="pb-2"><CardTitle className="text-xs text-muted-foreground">Bản ghi nguồn / đích</CardTitle></CardHeader><CardContent><div className="text-lg font-semibold tabular-nums">{number(latestRun?.rows_read)} / {number(latestRun?.rows_written)}</div><div className="mt-1 text-xs text-muted-foreground">DQ: {number(latestRun?.rows_errored)}</div></CardContent></Card>
        <Card><CardHeader className="pb-2"><CardTitle className="flex items-center gap-1 text-xs text-muted-foreground"><Gauge className="h-3.5 w-3.5" />Tốc độ trung bình</CardTitle></CardHeader><CardContent><div className="text-lg font-semibold tabular-nums">{latestRun ? `${number(latestRun.records_per_second)} bản ghi/s` : '—'}</div><div className="mt-1 text-xs text-muted-foreground">Trong {elapsed(latestRun?.elapsed_seconds)}</div></CardContent></Card>
        <Card><CardHeader className="pb-2"><CardTitle className="text-xs text-muted-foreground">Đối soát</CardTitle></CardHeader><CardContent><div className={cn('text-lg font-semibold', reconciliationStatus === 'MATCH' && 'text-emerald-600')}>{reconciliationStatus}</div><div className="mt-1 text-xs text-muted-foreground">{qualityLog ? `Oracle ${String(qualityLog.status)} · ${number(Number(qualityLog.rows ?? 0))} bảng` : cfg.quality_connection_id ? 'Oracle: chưa ghi nhận' : 'Không ghi Oracle'}</div></CardContent></Card>
        <Card><CardHeader className="pb-2"><CardTitle className="flex items-center gap-1 text-xs text-muted-foreground"><Send className="h-3.5 w-3.5" />Telegram</CardTitle></CardHeader><CardContent className={cn('text-lg font-semibold', telegramStatus === 'sent' && 'text-emerald-600')}>{TELEGRAM_LABEL[telegramStatus] ?? telegramStatus}</CardContent></Card>
      </div>

      <Card className="overflow-hidden">
        <CardHeader className="flex-row items-center justify-between space-y-0">
          <div>
            <CardTitle className="flex items-center gap-2 text-base"><TableProperties className="h-4 w-4" />Chi tiết file và đối soát</CardTitle>
            <p className="mt-1 text-xs text-muted-foreground">{selectedSnapshot ? `Snapshot ${selectedSnapshot.snapshot_key} · ${selectedSnapshot.files.length} file` : 'Chưa có snapshot'}</p>
            {selectedSnapshot && (
              <p className="mt-1 text-xs text-muted-foreground">
                {selectedSnapshot.snapshot_key === newestSnapshotKey
                  ? 'Có thể chọn một hoặc nhiều CSV để đồng bộ riêng; các bảng khác giữ nguyên.'
                  : 'Snapshot cũ chỉ để xem; chọn snapshot mới nhất nếu cần đồng bộ riêng.'}
              </p>
            )}
          </div>
          <div className="flex flex-wrap justify-end gap-2">
            <Button variant="outline" size="sm" onClick={() => navigate(`/pipelines?tab=reconciliation&pipeline_id=${pipe.id}`)}><History className="mr-1 h-4 w-4" />Lịch sử đối soát</Button>
            {failedFiles.length > 0 && canRetrySelected && <Button variant="outline" size="sm" onClick={() => setRetryRequest({ snapshotKey: selectedSnapshot!.snapshot_key, tables: failedFiles.map((f) => f.source_table), labels: failedFiles.map((f) => f.file_name) })}><RotateCcw className="mr-1 h-4 w-4" />Chạy lại file lỗi ({failedFiles.length})</Button>}
            {selectedTables.length > 0 && canRetrySelected && <Button size="sm" onClick={syncSelectedFiles}><FolderSync className="mr-1 h-4 w-4" />Đồng bộ đã chọn ({selectedTables.length})</Button>}
          </div>
        </CardHeader>
        {selectableFiles.length > 0 && (
          <div className="flex flex-wrap items-center gap-2 border-t px-4 py-2">
            <div className="relative w-full max-w-xs">
              <Search className="absolute left-2 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-muted-foreground" />
              <Input value={fileQuery} onChange={(event) => { setFileQuery(event.target.value); setFilePage(1); }} placeholder="Tìm CSV / bảng…" className="h-8 pl-7 text-xs" aria-label="Tìm file trong snapshot" />
            </div>
            <Button variant={onlyProblemFiles ? 'secondary' : 'outline'} size="sm" className="h-8" onClick={() => { setOnlyProblemFiles((value) => !value); setFilePage(1); }} aria-pressed={onlyProblemFiles}>
              <AlertTriangle className="mr-1 h-3.5 w-3.5" />Chỉ file cần xử lý
            </Button>
            {selectedTables.length > 0 && <span className="text-xs text-muted-foreground">Đã chọn {selectedTables.length} file</span>}
          </div>
        )}
        <CardContent className="overflow-x-auto p-0">
          <Table>
            <TableHeader><TableRow><TableHead className="w-12"><Checkbox checked={allFilesSelected ? true : someFilesSelected ? 'indeterminate' : false} disabled={!canRetrySelected || filteredFiles.length === 0} onCheckedChange={(checked) => toggleAllFiles(checked === true)} aria-label="Chọn tất cả file đang lọc của snapshot mới nhất" /></TableHead><TableHead>CSV / bảng đích</TableHead><TableHead>Trạng thái</TableHead><TableHead className="text-right">Nguồn</TableHead><TableHead className="text-right">Raw</TableHead><TableHead className="text-right">Current</TableHead><TableHead className="text-right">History</TableHead><TableHead className="text-right">DQ</TableHead><TableHead className="w-24" /></TableRow></TableHeader>
            <TableBody>
              {!selectedSnapshot && <TableRow><TableCell colSpan={9} className="py-10 text-center text-muted-foreground">Chưa có snapshot. Bấm “Đồng bộ mới nhất” để bắt đầu.</TableCell></TableRow>}
              {selectedSnapshot && selectableFiles.length > 0 && filteredFiles.length === 0 && <TableRow><TableCell colSpan={9} className="py-8 text-center text-muted-foreground">Không có file khớp bộ lọc.</TableCell></TableRow>}
              {selectedSnapshot && pagedFiles.map((file) => {
                const details = file.details ?? {};
                const displayState = effectiveFileState(file);
                const retryable = RETRYABLE_FILE_STATES.has(displayState) && canRetrySelected;
                const targetTable = `${cfg.source_code}_PUBLIC_${file.source_table.toUpperCase()}`;
                const sourceRows = file.row_count ?? (typeof details.source_rows === 'number' ? details.source_rows : undefined);
                return (
                  <TableRow key={file.id}>
                    <TableCell><Checkbox checked={selectedTables.includes(file.source_table)} disabled={!canRetrySelected} onCheckedChange={(checked) => toggleFile(file.source_table, checked === true)} aria-label={`Chọn ${file.file_name} để đồng bộ riêng`} /></TableCell>
                    <TableCell className="min-w-[280px]"><div className="font-mono text-xs">{file.file_name}</div><div className="mt-0.5 font-mono text-[11px] text-muted-foreground">↳ {targetTable}</div>{file.error_message && <div className="mt-1 max-w-xl break-words text-xs text-destructive">{file.error_message}</div>}</TableCell>
                    <TableCell>{fileBadge(displayState)}{typeof details.phase === 'string' && <div className="mt-1 text-[11px] text-muted-foreground">{STAGE_LABEL[details.phase] ?? details.phase}</div>}</TableCell>
                    <TableCell className="text-right font-mono text-xs">{number(sourceRows)}</TableCell>
                    <TableCell className="text-right font-mono text-xs">{number(details.raw_rows as number | undefined)}</TableCell>
                    <TableCell className="text-right font-mono text-xs">{number(details.current_rows as number | undefined)}</TableCell>
                    <TableCell className="text-right font-mono text-xs">{number(details.history_rows as number | undefined)}</TableCell>
                    <TableCell className="text-right font-mono text-xs">{number(details.dq_error_count as number | undefined)}</TableCell>
                    <TableCell className="text-right">{retryable && <Button variant="ghost" size="sm" onClick={() => setRetryRequest({ snapshotKey: selectedSnapshot.snapshot_key, tables: [file.source_table], labels: [file.file_name] })}><RotateCcw className="mr-1 h-3.5 w-3.5" />Chạy lại</Button>}</TableCell>
                  </TableRow>
                );
              })}
            </TableBody>
          </Table>
          {filteredFiles.length > 0 && (
            <TablePagination
              page={currentFilePage}
              pageSize={filePageSize}
              total={filteredFiles.length}
              onPageChange={setFilePage}
              onPageSizeChange={(size) => { setFilePageSize(size); setFilePage(1); }}
              pageSizeOptions={[10, 20, 50, 100]}
              itemLabel="file"
            />
          )}
        </CardContent>
      </Card>

      <Card className="overflow-hidden">
        <CardHeader><CardTitle className="flex items-center gap-2 text-base"><History className="h-4 w-4" />Lịch sử snapshot</CardTitle></CardHeader>
        <CardContent className="overflow-x-auto p-0">
          <Table>
            <TableHeader><TableRow><TableHead>Snapshot</TableHead><TableHead>Trạng thái</TableHead><TableHead>Bảng / cột</TableHead><TableHead>Nguồn / đích</TableHead><TableHead>Lệch / DQ</TableHead><TableHead>Hoàn tất</TableHead></TableRow></TableHeader>
            <TableBody>
              {observationsQ.isLoading && <TableRow><TableCell colSpan={6} className="py-8 text-center text-muted-foreground">Đang tải…</TableCell></TableRow>}
              {!observationsQ.isLoading && historyTotal === 0 && <TableRow><TableCell colSpan={6} className="py-10 text-center text-muted-foreground">Chưa có lịch sử.</TableCell></TableRow>}
              {observations.map((item) => (
                <TableRow key={item.id} className={cn('cursor-pointer focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring', selectedSnapshot?.id === item.id && 'bg-muted/50', observationsQ.isPlaceholderData && 'opacity-60')} {...rowActionProps(() => selectSnapshot(item))}>
                  <TableCell><code>{item.snapshot_key}</code><div className="text-xs text-muted-foreground">Window {item.window}</div></TableCell>
                  <TableCell>{snapshotBadge(item)}</TableCell>
                  <TableCell>{number(item.table_count)} / {number(item.column_count)}</TableCell>
                  <TableCell>{number(item.source_row_count)} / {number(item.target_row_count)}</TableCell>
                  <TableCell>{number(item.diff_count)} / {number(item.dq_error_count)}</TableCell>
                  <TableCell className="whitespace-nowrap text-xs text-muted-foreground">{dateTime(item.completed_at ?? item.observed_at)}</TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
          {historyTotal > 0 && (
            <TablePagination
              page={historyPage}
              pageSize={historyPageSize}
              total={historyTotal}
              onPageChange={setHistoryPage}
              onPageSizeChange={(size) => { setHistoryPageSize(size); setHistoryPage(1); }}
              itemLabel="snapshot"
              loading={observationsQ.isPlaceholderData}
            />
          )}
        </CardContent>
      </Card>

      <details className="rounded-md border bg-card">
        <summary className="cursor-pointer px-4 py-3 text-sm font-medium">Cấu hình kỹ thuật</summary>
        <div className="grid gap-4 border-t p-4 text-sm md:grid-cols-3">
          <div><div className="text-xs text-muted-foreground">Nguồn SSH</div><div className="font-mono">{connectionQ.data?.host ?? '—'}:{connectionQ.data?.port ?? 22}</div></div>
          <div><div className="text-xs text-muted-foreground">Remote folder</div><div className="break-all font-mono text-xs">{String(connectionQ.data?.extra.remote_base_path ?? 'F:\\FTP\\HRM')}</div></div>
          <div><div className="text-xs text-muted-foreground">Database Raw</div><div className="flex items-center gap-1 font-semibold"><Database className="h-3.5 w-3.5" />{cfg.raw_database ?? cfg.target_database}</div></div>
          <div><div className="text-xs text-muted-foreground">Database Current / History</div><div className="flex items-center gap-1 font-semibold"><Database className="h-3.5 w-3.5" />{cfg.target_database}</div></div>
          <div><div className="text-xs text-muted-foreground">Thực thi</div><div>Worker .97 · {scheduleLabel}</div></div>
          <div><div className="text-xs text-muted-foreground">Mã nguồn</div><div className="font-mono font-semibold">{cfg.source_code}</div></div>
          <div><div className="text-xs text-muted-foreground">Tên bảng Raw</div><div className="font-mono text-xs">{cfg.raw_table_name_mode === 'legacy' ? `${cfg.source_code}_PUBLIC_*` : `${cfg.source_code}_RAW_PUBLIC_*`}</div></div>
          <div><div className="text-xs text-muted-foreground">Nhật ký quality</div><div>{cfg.quality_connection_id ? 'Oracle TBL_QUALITY_CHECK_LOG · chống ghi trùng' : 'Không cấu hình'}</div></div>
          <div><div className="text-xs text-muted-foreground">Schema</div><div>Tự nhận bảng mới, chỉ tự thêm cột nối cuối an toàn</div></div>
        </div>
      </details>

      <ConfirmDialog
        open={retryRequest !== null}
        onOpenChange={(open) => !open && setRetryRequest(null)}
        tone="warning"
        title={`Đồng bộ lại ${retryRequest?.tables.length ?? 0} file?`}
        description={retryRequest ? `Snapshot ${retryRequest.snapshotKey}. Chỉ các bảng tương ứng ${retryRequest.labels.join(', ')} được ghi lại; bảng khác giữ nguyên.` : ''}
        confirmLabel="Đồng bộ file"
        cancelLabel="Hủy"
        onConfirm={() => void confirmRetry()}
      />

      <ConfirmDialog
        open={runLatestOpen}
        onOpenChange={setRunLatestOpen}
        tone="warning"
        title="Đồng bộ snapshot mới nhất?"
        description={(
          <div className="space-y-2">
            <p>
              Hệ thống sẽ quét thư mục nguồn <span className="font-mono text-xs">{String(connectionQ.data?.extra.remote_base_path ?? 'F:\\FTP\\HRM')}</span> và nạp toàn bộ CSV của snapshot mới nhất vào <span className="font-mono">{cfg.target_database}</span>.
            </p>
            <p>
              Nếu snapshot đó đã đối soát khớp trước đó, hệ thống sẽ bỏ qua ghi dữ liệu. Nếu là snapshot mới, các bảng Current sẽ được ghi lại và có bản mới trong History.
            </p>
            <p className="text-xs text-muted-foreground">
              Lịch tự động vẫn chạy {scheduleLabel} — chỉ chạy thủ công khi thực sự cần.
            </p>
          </div>
        )}
        confirmLabel="Chạy đồng bộ"
        cancelLabel="Hủy"
        onConfirm={() => void runLatest()}
      />

      <ConfirmDialog
        open={stopOpen}
        onOpenChange={setStopOpen}
        tone="danger"
        title={`Dừng Run #${latestRun?.run_number ?? ''}?`}
        description={(
          <div className="space-y-2">
            <p>
              Worker sẽ dừng ở điểm an toàn kế tiếp (sau khi hoàn tất bảng đang xử lý). Các bảng đã ghi Current/History trong run này <strong>vẫn giữ nguyên</strong>.
            </p>
            <p>
              Trạng thái run sẽ chuyển sang <span className="font-mono">canceling</span> rồi <span className="font-mono">canceled</span>. Bạn có thể chạy lại snapshot này sau khi run kết thúc.
            </p>
          </div>
        )}
        confirmLabel="Dừng run"
        cancelLabel="Tiếp tục chạy"
        onConfirm={() => void stopRun()}
      />

      <SnapshotPipelineDialog open={editOpen} onOpenChange={setEditOpen} pipeline={pipe} onSaved={() => void refresh()} />
    </div>
  );
}
