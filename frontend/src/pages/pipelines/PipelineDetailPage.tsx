import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { useNavigate, useParams, useSearchParams } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import { toast } from 'sonner';
import { useQueryClient } from '@tanstack/react-query';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Button } from '@/components/ui/button';
import { Dialog, DialogContent, DialogHeader, DialogTitle } from '@/components/ui/dialog';
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from '@/components/ui/alert-dialog';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { Skeleton } from '@/components/ui/skeleton';
import { Table, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { TableSkeleton } from '@/components/ui/table-skeleton';
import { Hourglass, AlertTriangle, Loader2 } from 'lucide-react';
import { useBatchSchemaDrift, useCancelPipelineRun, usePipeline, usePipelineMetrics, usePipelineReconciliationLogs, usePipelineRuns, usePipelineSourceCount, usePipelineWatermarkCurrent, useTriggerPipeline, useTriggerPipelineTables, useUpdatePipeline } from '@/hooks/usePipelines';
import { useReadinessChecks } from '@/hooks/useReadinessChecks';
import RunDetail from '@/components/pipelines/detail/RunDetail';
import OperationsTab from '@/components/pipelines/detail/tabs/OperationsTab';
import RunMetrics from '@/components/pipelines/RunMetrics';
import ElapsedTimer from '@/components/pipelines/ElapsedTimer';
import PipelineWizardV2 from '@/components/pipelines/wizard/v2/PipelineWizardV2';
import PipelineHeader from '@/components/pipelines/detail/PipelineHeader';
import ConfigCollapsible from '@/components/pipelines/detail/ConfigCollapsible';
import MetricCards from '@/components/pipelines/detail/MetricCards';
import RunsTab from '@/components/pipelines/detail/tabs/RunsTab';
import ReconciliationTab from '@/components/pipelines/detail/tabs/ReconciliationTab';
import FailedRunBanner from '@/components/pipelines/detail/FailedRunBanner';
import LowSuccessRateBanner from '@/components/pipelines/detail/LowSuccessRateBanner';
import TablesSyncList from '@/components/pipelines/detail/TablesSyncList';
import RunTablesConfirmDialog from '@/components/pipelines/detail/RunTablesConfirmDialog';
import { currentRun, runnableTable, type RunnableTable, type StartingRun } from '@/components/pipelines/detail/runTables';
import { useTableSelection } from '@/components/pipelines/detail/useTableSelection';
import SourceSetStatus from '@/components/pipelines/detail/SourceSetStatus';
import { NotFoundFallback } from '@/components/common/NotFoundFallback';
import ReadinessChecksSection from '@/components/pipelines/ReadinessChecksSection';
import SnapshotShadowDetail from '@/components/pipelines/SnapshotShadowDetail';
import { toastApiError } from '@/lib/apiError';
import { listReturnUrl } from '@/lib/pipelineListReturn';
import { hasRole } from '@/lib/roles';
import { useAuthStore } from '@/stores/authStore';
import BatchSchemaDriftReview from '@/components/pipelines/detail/BatchSchemaDriftReview';
import { ConfirmDialog } from '@/components/ui/confirm-dialog';


export default function PipelineDetailPage() {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const { id } = useParams<{ id: string }>();
  // [UX audit 2026-05-28] `?runId=X` deep-link lets the retry-failed-tables
  // flow (Proposal 002) land the user directly on the new run's logs panel
  // instead of re-selecting the latest. Also makes the URL shareable —
  // operator on Telegram support can paste a link to "the failed run".
  const [searchParams, setSearchParams] = useSearchParams();
  const runIdParam = searchParams.get('runId');
  const activeTab = searchParams.get('tab') || 'overview';
  const setActiveTab = (tab: string) => {
    const next = new URLSearchParams(searchParams); next.set('tab', tab); setSearchParams(next, {replace:true});
  };
  const showFailedRuns = () => {
    const next = new URLSearchParams(searchParams); next.set('tab','runs'); next.set('runStatus','failed'); next.delete('runPage'); setSearchParams(next,{replace:true});
  };
  const [selectedRun, setSelectedRun] = useState<string | null>(runIdParam);
  // Logs hiển thị dạng popup (Dialog) thay vì inline section để dễ focus đọc
  // log; mở khi user click vào 1 row trong RunsTable.
  const [logsOpen, setLogsOpen] = useState(Boolean(runIdParam));
  useEffect(() => { setLogsOpen(Boolean(runIdParam)); }, [runIdParam]);
  // Edit wizard — mirror of IngestionList flow. [D-053 2026-05-14] Bỏ
  // pause-confirm upfront: backend cho update bất kỳ status, và user phàn nàn
  // rằng đóng wizard giữa chừng vẫn để pipeline ở inactive (ngoài mong đợi).
  const [editOpen, setEditOpen] = useState(false);
  const [editInitialStep, setEditInitialStep] = useState(0);
  const [runConfirmOpen, setRunConfirmOpen] = useState(false);

  const qc = useQueryClient();
  const [isRefreshing, setIsRefreshing] = useState(false);
  // [Optimistic UI] The run just requested, until the run list has it: the
  // button and the tables it covers react at once instead of after the 5-18s
  // the API can take. It ends by itself when a newer run is listed, whatever
  // that run's status — a run already finished by the next poll (tab in the
  // background) used to leave every table spinning until a page reload.
  const [startingRun, setStartingRun] = useState<StartingRun | null>(null);
  const { data: runs } = usePipelineRuns(id, { page: 1, page_size: 20 }, { refetchIntervalMs: 5000 });
  // Compute in-flight flag FIRST (cheap) so pipe/metrics hooks below can opt
  // into 10s refresh while run is active. Tắt khi terminal để giảm load PG.
  const latestRun = useMemo(() => currentRun(runs?.items), [runs?.items]);
  const newestRunId = runs?.items?.[0]?.id ?? null;
  const starting = startingRun?.afterRunId === newestRunId ? startingRun : null;
  const isOptimisticRunning = starting !== null;
  const isWaitingSource = latestRun?.status === 'waiting_source';
  const isRunInFlightReal = useMemo(
    () =>
      latestRun != null &&
      ['pending', 'running', 'queued', 'waiting_source', 'canceling'].includes(latestRun.status),
    [latestRun],
  );
  // Optimistic: kết hợp cờ thật và cờ optimistic.
  const isRunInFlight = isRunInFlightReal || isOptimisticRunning;
  // [Reliability 2026-05-29] "Possibly stuck" detection so the UI never spins
  // forever on an orphaned run (e.g. a run stuck `pending` because Dagster's
  // queue was wedged — the bug that prompted this). Recomputed on every 5s
  // runs-poll re-render. Non-destructive: just surfaces a banner + keeps
  // Refresh/Stop available; the backend sweeper is the actual cleanup.
  //   - not-started (pending/queued, started_at null): measure from trigger
  //     time (created_at); 2 min is abnormal (queue picks up in seconds).
  //   - started + có heartbeat [088 / 2026-06-11]: op ingest update
  //     heartbeat_at ~30s khi sống → stale >3 phút = op chết thật. Batch
  //     dài hợp lệ (2h+, sự cố b4c38dcd) KHÔNG còn false-positive.
  //   - started + heartbeat null (run pre-088): fallback heuristic cũ 10'.
  const STUCK_PENDING_MS = 120_000;
  const STUCK_RUNNING_MS = 600_000;
  const STUCK_HEARTBEAT_MS = 180_000;
  // The stuck check compares against "now": without a ticking clock it was
  // only re-evaluated when the run object changed, so a run that stopped
  // reporting never turned "stuck".
  const [stuckNow, setStuckNow] = useState(() => Date.now());
  useEffect(() => {
    if (!isRunInFlightReal) return;
    const id = window.setInterval(() => setStuckNow(Date.now()), 30_000);
    return () => window.clearInterval(id);
  }, [isRunInFlightReal]);
  const isRunStuck = useMemo(() => {
    // [Optimistic fix] Dùng isRunInFlightReal (không dùng isRunInFlight) để
    // tránh false-positive: khi optimistic=true, latestRun vẫn là run cũ đã
    // xong từ lâu → stuck check thấy started_at cũ → banner đỏ giả mạo.
    if (!latestRun || !isRunInFlightReal) return false;
    if (!latestRun.started_at) {
      const created = Date.parse(latestRun.created_at);
      return Number.isFinite(created) && stuckNow - created > STUCK_PENDING_MS;
    }
    if (latestRun.heartbeat_at) {
      const hb = Date.parse(latestRun.heartbeat_at);
      return Number.isFinite(hb) && stuckNow - hb > STUCK_HEARTBEAT_MS;
    }
    const started = Date.parse(latestRun.started_at);
    return Number.isFinite(started) && stuckNow - started > STUCK_RUNNING_MS;
  }, [latestRun, isRunInFlightReal, stuckNow]);
  // Header status badge + KPI cards must show live updates while in-flight.
  // 10s cadence (vs 5s for runs list) avoids double-load when both poll at
  // same boundary; React Query dedupes per queryKey but the network requests
  // are independent.
  const liveRefreshMs = isRunInFlight ? 10_000 : undefined;
  const { data: pipe, isLoading, error } = usePipeline(id, { refetchIntervalMs: liveRefreshMs });
  const { data: reconciliationLogs } = usePipelineReconciliationLogs(
    id,
    30,
    !!pipe?.reconciliation_enabled,
  );
  const latestReconciliationStatus = useMemo(() => {
    const items = reconciliationLogs?.items ?? [];
    if (items.length === 0) return undefined;
    const newest = Date.parse(items[0].log_time);
    const latestExecution = items.filter(
      (item) => Math.abs(newest - Date.parse(item.log_time)) <= 5 * 60_000,
    );
    if (latestExecution.some((item) => item.status === 'ERROR')) return 'ERROR' as const;
    if (latestExecution.some((item) => item.status === 'UNMATCH')) return 'UNMATCH' as const;
    // MATCH only when something was actually compared; job-count-only rows
    // (OBSERVED) made the header claim "Khớp".
    if (latestExecution.some((item) => item.status === 'MATCH')) return 'MATCH' as const;
    return 'OBSERVED' as const;
  }, [reconciliationLogs]);
  const { data: schemaDrift } = useBatchSchemaDrift(id);
  // Metrics 7d — same query key as MetricCards (React Query dedupes nên không
  // fetch 2 lần). Dùng để hiển thị LowSuccessRateBanner.
  const { data: metrics } = usePipelineMetrics(id, '7d', { refetchIntervalMs: liveRefreshMs });
  const trigger = useTriggerPipeline();
  const triggerTables = useTriggerPipelineTables();
  const updateMu = useUpdatePipeline();
  const cancelMu = useCancelPipelineRun();
  // Incremental tables with a watermark: a normal run on a target that lost
  // its data (dropped/emptied, checkpoint still set) would skip the history,
  // so the run button checks `watermark-current` first. Reloading itself lives
  // in the "Nạp lại dữ liệu" tab (2026-10-01).
  const backfillTables = useMemo(
    () =>
      (pipe?.tables ?? []).filter(
        (tb) =>
          (tb.sync_mode ?? pipe?.sync_mode) === 'incremental' &&
          tb.watermark_column,
      ),
    [pipe],
  );
  const wmCurrentQ = usePipelineWatermarkCurrent(
    id,
    backfillTables.length > 0,
  );
  const watermarkRecoveryTables = useMemo(
    () => (wmCurrentQ.data ?? []).filter((w) => w.recovery_required),
    [wmCurrentQ.data],
  );
  // The tables ticked in the list. Kept here, not in the list, because the
  // page's Run button must honour it: it used to run the whole pipeline while
  // tables were ticked.
  // Offered only where picking can lead to a run: more than one table (a
  // single one has its Play), an active pipeline, and a role the trigger
  // endpoint accepts (same rule as RetryFailedButton).
  const user = useAuthStore((s) => s.user);
  const allTableIds = useMemo(() => (pipe?.tables ?? []).map((tb) => tb.id), [pipe?.tables]);
  const selection = useTableSelection(allTableIds);
  const canSelectTables =
    allTableIds.length > 1 && pipe?.status === 'active' && hasRole(user, 'admin', 'de');
  const selectedTables = canSelectTables
    ? (pipe?.tables ?? []).filter((tb) => selection.selected.has(tb.id))
    : [];
  // Confirm before queuing picked tables: one from its row's Play, or the
  // selection from the batch bar or the Run button. `fromSelection` clears
  // the ticks once the run is queued.
  const [tableRun, setTableRun] = useState<{
    tables: RunnableTable[];
    fromSelection: boolean;
  } | null>(null);
  // Item 7: Stop button hiện khi run đang pending/running/waiting_source.
  // M1a: waiting_source cũng cho phép cancel (operator có thể bỏ chờ).
  const canStop =
    latestRun?.status === 'queued' ||
    latestRun?.status === 'pending' ||
    latestRun?.status === 'running' ||
    latestRun?.status === 'waiting_source';

  // M1a: detect xem pipeline có readiness check enabled hay không — để toast
  // trigger phân biệt 2 trường hợp ("Đã enqueue, đang chờ cờ" vs "Đã trigger").
  const readinessQ = useReadinessChecks(
    id,
    pipe?.pipeline_type === 'batch' && !pipe?.snapshot_config,
  );
  const hasEnabledReadiness = (readinessQ.data ?? []).some((c) => c.enabled);

  // Item 5: fetch source count chỉ cho full_load (incremental đã có watermark).
  // enabled khi pipe sẵn sàng — 60s staleTime đủ cho cả run dài.
  const sourceCountQ = usePipelineSourceCount(
    id,
    !!pipe && pipe.sync_mode === 'full_load' && !pipe.snapshot_config,
  );

  // Item 1: highlight run mới nhất khi load (không auto-mở popup — chỉ là
  // visual cue; user click row để xem logs).
  // [UX audit 2026-05-28] When URL has `?runId=X` (deep-link from retry
  // mutation, share link, etc.), prefer that over the most-recent default.
  // We re-sync on every URL change because React Router preserves component
  // state across same-route navigations — without this effect, clicking
  // "Retry" then landing on `?runId=NEW` would still show the OLD selection.
  useEffect(() => {
    if (runIdParam && runIdParam !== selectedRun) {
      setSelectedRun(runIdParam);
      return;
    }
    if (!selectedRun && runs?.items?.length) {
      setSelectedRun(runs.items[0].id);
    }
  }, [runs, selectedRun, runIdParam]);

  // Keep URL in sync with row selection so refreshing the page restores the
  // chosen run. `replace=true` avoids polluting browser back stack with
  // every row click.
  const updateSelectedRun = (id: string) => {
    setSelectedRun(id);
    if (id !== runIdParam) {
      const next = new URLSearchParams(searchParams);
      next.set('runId', id);
      setSearchParams(next, { replace: true });
    }
  };

  // Auto-refresh metrics khi run vừa chuyển từ in-flight → terminal.
  // Runs query đã poll 5s → ta phát hiện edge transition rồi invalidate
  // pipeline + metrics queries (queryKey ['pipelines', id, 'metrics', ...])
  // để 4 cards Tổng quan cập nhật ngay thay vì đợi staleTime 30s.
  // A run also ended when the page moves on to the one queued behind it.
  const prevRunRef = useRef<{ id: string; status: string } | null>(null);
  useEffect(() => {
    const cur = latestRun ? { id: latestRun.id, status: latestRun.status } : null;
    const prev = prevRunRef.current;
    const wasInFlight =
      prev != null &&
      ['pending', 'running', 'queued', 'waiting_source'].includes(prev.status);
    const isTerminal =
      cur != null &&
      ['success', 'failed', 'canceled', 'partial_success'].includes(cur.status);
    const movedOn = cur != null && prev != null && cur.id !== prev.id;
    if (wasInFlight && (isTerminal || movedOn) && id) {
      // Prefix invalidate covers ['pipelines', id, ...] = single pipe,
      // metrics, runs, reconciliation, source-count.
      qc.invalidateQueries({ queryKey: ['pipelines', id] });
    }
    prevRunRef.current = cur;
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [latestRun?.id, latestRun?.status, id, qc]);

  // Manual refresh — operator click khi muốn ép cập nhật ngay (ví dụ vừa
  // sửa config bên ngoài). Refresh tất cả query của pipeline scope.
  const [lastUpdatedAt, setLastUpdatedAt] = useState<number>(() => Date.now());
  const refreshAll = useCallback(async (manual: boolean) => {
    if (!id) return;
    if (manual) setIsRefreshing(true);
    try {
      await Promise.all([
        qc.invalidateQueries({ queryKey: ['pipelines', id] }),
        qc.invalidateQueries({ queryKey: ['readiness-checks', id] }),
      ]);
      setLastUpdatedAt(Date.now());
    } finally {
      if (manual) setIsRefreshing(false);
    }
  }, [id, qc]);
  const onRefresh = () => {
    // Back to the newest runs: a refresh kept the run history on the page
    // in the URL, so it never showed the runs that had just finished. Only
    // the button does this; the automatic refresh leaves the page alone.
    if (searchParams.has('runPage')) {
      const next = new URLSearchParams(searchParams);
      next.delete('runPage');
      setSearchParams(next, { replace: true });
    }
    void refreshAll(true);
  };
  // The whole page refreshes itself — every 10 s while a run is in flight,
  // every 30 s otherwise — and only while the tab is visible. Operators used
  // to sit on a stale page until they thought of the "Làm mới" button.
  const autoRefreshSec = isRunInFlight ? 10 : 30;
  useEffect(() => {
    const tick = () => {
      if (document.visibilityState === 'visible') void refreshAll(false);
    };
    const handle = window.setInterval(tick, autoRefreshSec * 1000);
    const onVisible = () => { if (document.visibilityState === 'visible') tick(); };
    document.addEventListener('visibilitychange', onVisible);
    return () => {
      window.clearInterval(handle);
      document.removeEventListener('visibilitychange', onVisible);
    };
  }, [autoRefreshSec, refreshAll]);

  // [ISS-06] Skeleton-based loading mirrors actual layout: header strip +
  // 4 KPI cards + runs table. Previously a bare "Đang tải..." line caused
  // visible layout jump when content loaded.
  const renderLoadingSkeleton = () => (
    <div className="space-y-4" aria-busy="true" aria-label={t('common.loading')}>
      {/* Header strip skeleton */}
      <div className="flex items-center justify-between gap-3">
        <div className="space-y-2">
          <Skeleton className="h-6 w-64" />
          <Skeleton className="h-4 w-40" />
        </div>
        <div className="flex gap-2">
          <Skeleton className="h-9 w-24" />
          <Skeleton className="h-9 w-28" />
        </div>
      </div>
      {/* 4 KPI cards skeleton */}
      <div className="grid grid-cols-2 md:grid-cols-4 gap-3">
        {Array.from({ length: 4 }).map((_, i) => (
          <Card key={i}>
            <CardHeader className="pb-2">
              <Skeleton className="h-4 w-24" />
            </CardHeader>
            <CardContent>
              <Skeleton className="h-8 w-20" />
            </CardContent>
          </Card>
        ))}
      </div>
      {/* Runs table skeleton */}
      <Card>
        <CardHeader>
          <Skeleton className="h-5 w-32" />
        </CardHeader>
        <CardContent>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead><Skeleton className="h-4 w-16" /></TableHead>
                <TableHead><Skeleton className="h-4 w-20" /></TableHead>
                <TableHead><Skeleton className="h-4 w-24" /></TableHead>
                <TableHead><Skeleton className="h-4 w-20" /></TableHead>
                <TableHead><Skeleton className="h-4 w-16" /></TableHead>
              </TableRow>
            </TableHeader>
            <TableSkeleton rows={5} cols={5} />
          </Table>
        </CardContent>
      </Card>
    </div>
  );

  // [SS fork 2026-08-07] Hook PHẢI khai trước mọi early return theo Rules
  // of Hooks — trước đây useMemo này nằm sau 3 `if (!pipe) return …` →
  // React throw "Rendered more hooks than during the previous render" khi
  // pipe chuyển undefined → defined → PipelineDetail crash với ErrorBoundary
  // "Phần Route gặp lỗi khi render".
  const unfilteredFullLoadTables = useMemo(
    () =>
      pipe?.tables?.filter(
        (table) =>
          (table.sync_mode ?? pipe?.sync_mode) === 'full_load' &&
          !table.where_filter?.trim(),
      ) ?? [],
    [pipe],
  );
  // Whether anything in this pipeline can be backfilled at all — the same
  // test the tab itself applies to build its table list.
  const canBackfill = backfillTables.length > 0;

  // Stopping a run mid-way can leave a full-load table half loaded (Iceberg
  // DROP_DATA clears it at start) — confirm it (it fired on a single click).
  const [stopConfirmOpen, setStopConfirmOpen] = useState(false);
  if (isLoading) return renderLoadingSkeleton();
  // [Module 12 P0-5 2026-05-19] Uniform 404 fallback — trước đây chỉ render
  // 1 dòng text khi pipe = undefined, không phân biệt 404 vs loading vs perm
  // denied. Bây giờ check status === 404 → render NotFoundFallback với CTA
  // quay lại danh sách.
  const status = (error as { response?: { status?: number } } | null)?.response?.status;
  if (status === 404 || (!pipe && error)) {
    return <NotFoundFallback backTo="/pipelines" />;
  }
  if (!pipe) return renderLoadingSkeleton();
  if (pipe.snapshot_config) {
    return (
      <SnapshotShadowDetail
        pipe={pipe}
        onBack={() => navigate(listReturnUrl())}
      />
    );
  }

  // Primary action handler — optimistic: chuyển nút sang "Chạy ngầm"
  // ngay lập tức, không chờ API 5-18s. API gọi ngầm; runs-poll 5s sẽ
  // bắt kịp khi run thật sự tạo ra. Lỗi → rollback optimistic + toast.

  const executePrimary = async () => {
    setRunConfirmOpen(false);
    // Optimistic: flip ngầy trước khi await bất kỳ thứ gì.
    setStartingRun({ afterRunId: newestRunId, tableIds: null });
    try {
      if (pipe.status === 'inactive') {
        await updateMu.mutateAsync({ id: pipe.id, payload: { status: 'active' } });
      }
      const r = await trigger.mutateAsync({ id: pipe.id });
      // Invalidate ngay sau trigger để runs-poll bắt kịp nhanh hơn.
      void qc.invalidateQueries({ queryKey: ['pipelines', id] });
      if (hasEnabledReadiness) {
        toast.success(t('pipelines.triggeredWithReadiness', { runId: r.run_id.slice(0, 8) }));
      } else {
        toast.success(t('pipelines.triggered', { runId: r.run_id.slice(0, 8) }));
      }
    } catch (e: unknown) {
      setStartingRun(null);  // rollback khi lỗi
      toastApiError(e, t('pipelines.triggerFailed', 'Chạy pipeline thất bại'));
    }
  };

  const needsRecovery = (table: RunnableTable) =>
    watermarkRecoveryTables.some(
      (w) => w.sink_table.toUpperCase() === table.sinkTable.toUpperCase(),
    );

  const runTables = async (targets: RunnableTable[], fromSelection: boolean) => {
    if (targets.length === 0) return;
    const tableIds = targets.map((tb) => tb.tableId);
    setStartingRun({ afterRunId: newestRunId, tableIds: new Set(tableIds) });
    // The API caps `reason` at 500 characters; a long selection (or one long
    // schema.table → sink name) must not turn a valid run into a 422.
    const reasonFull =
      targets.length === 1
        ? `manual selected table run: ${targets[0].name}`
        : `manual selected table run (${targets.length} tables): ` +
          targets.map((tb) => tb.sourceTable).join(', ');
    const reason = reasonFull.length > 500 ? `${reasonFull.slice(0, 499)}…` : reasonFull;
    try {
      const result = await triggerTables.mutateAsync({ id: pipe.id, tableIds, reason });
      const runId = result.run_id.slice(0, 8);
      toast.success(
        targets.length === 1
          ? t('pipelines.detail.tables.runOneToast', { table: targets[0].sourceTable, runId })
          : t('pipelines.detail.tables.runManyToast', { count: targets.length, runId }),
      );
      if (fromSelection) selection.clear();
    } catch (err: unknown) {
      // Keep the selection: the operator fixes the cause and presses Run again.
      setStartingRun(null);
      toastApiError(
        err,
        targets.length === 1
          ? t('pipelines.detail.tables.runOneFailed', 'Chạy lại bảng thất bại')
          : t('pipelines.detail.tables.runManyFailed'),
      );
    }
  };

  const onPrimary = () => {
    // With tables ticked, this button runs those tables only.
    const scoped = selectedTables.length > 0;
    const checksWatermark = scoped
      ? backfillTables.some((tb) => selection.selected.has(tb.id))
      : backfillTables.length > 0;
    if (checksWatermark && wmCurrentQ.isLoading) {
      toast.info(
        t(
          'pipelines.watermark.checkingCheckpoint',
          'Đang kiểm tra checkpoint và trạng thái bảng đích, vui lòng thử lại sau vài giây.',
        ),
      );
      return;
    }
    if (checksWatermark && wmCurrentQ.isError) {
      toast.error(
        t(
          'pipelines.watermark.checkFailed',
          'Không kiểm tra được checkpoint hiện tại nên chưa thể chạy an toàn.',
        ),
      );
      return;
    }
    if (scoped) {
      // The dialog leaves out, and names, the tables that need a recovery.
      setTableRun({ tables: selectedTables.map(runnableTable), fromSelection: true });
      return;
    }
    if (watermarkRecoveryTables.length > 0) {
      setActiveTab('operations');
      toast.error(
        t(
          'pipelines.watermark.recoveryRequiredToast',
          'Bảng đích đang rỗng nhưng checkpoint vẫn còn. Hãy khôi phục ở tab Nạp lại dữ liệu, không chạy incremental thường.',
        ),
      );
      return;
    }
    // Every manual run is confirmed. The old gate also required more than one
    // table, which let a single-table full-load TRUNCATE its target on one
    // click — the destructiveness is per table, not a function of how many
    // there are. The dialog itself distinguishes severity.
    setRunConfirmOpen(true);
  };

  const onStop = async () => {
    if (!latestRun || !id) return;
    try {
      await cancelMu.mutateAsync({ pipelineId: id, runId: latestRun.id });
      toast.success(t('pipelines.canceling'));
    } catch (e: unknown) {
      toastApiError(e, t('pipelines.cancelFailed', 'Hủy pipeline run thất bại'));
    }
  };

  const onEditClick = () => {
    setEditInitialStep(0);
    setEditOpen(true);
  };


  return (
    <div className="space-y-4">
      <PipelineHeader
        pipe={pipe}
        isRunInFlight={isRunInFlight}
        isWaitingSource={isWaitingSource}
        canStop={canStop}
        isUpdating={updateMu.isPending}
        isTriggering={trigger.isPending || triggerTables.isPending}
        selectedCount={selectedTables.length}
        isPreparing={
          trigger.isPending ||
          triggerTables.isPending ||
          (isOptimisticRunning && !isRunInFlightReal) ||
          latestRun?.status === 'pending'
        }
        reconciliationStatus={latestReconciliationStatus}
        isCanceling={cancelMu.isPending}
        isCancelingRun={latestRun?.status === 'canceling'}
        isRefreshing={isRefreshing}
        hasBlockingSchemaDrift={schemaDrift?.has_pending ?? false}
        onBack={() => navigate(listReturnUrl())}
        onEdit={onEditClick}
        onPrimaryAction={onPrimary}
        onStop={() => setStopConfirmOpen(true)}
        onRefresh={onRefresh}
        autoRefreshSec={autoRefreshSec}
        lastUpdatedAt={lastUpdatedAt}
      />
      <ConfirmDialog
        open={stopConfirmOpen}
        onOpenChange={setStopConfirmOpen}
        tone="warning"
        title={t('pipelines.confirmStopTitle', 'Dừng lượt chạy đang chạy?')}
        description={t('pipelines.confirmStopBody', 'Lượt chạy sẽ bị hủy giữa chừng. Bảng nạp Đầy đủ đã bị xóa dữ liệu cũ khi bắt đầu, nên có thể chỉ còn một phần dữ liệu cho tới lần chạy thành công kế tiếp.')}
        confirmLabel={t('pipelines.stop', 'Dừng')}
        onConfirm={async () => {
          await onStop();
        }}
      />

      {schemaDrift?.has_pending && (
        <BatchSchemaDriftReview
          pipelineId={pipe.id}
          review={schemaDrift}
          onEdit={() => {
            setEditInitialStep(2);
            setEditOpen(true);
          }}
          onRebuildStarted={(runId) => {
            setSelectedRun(runId);
            const next = new URLSearchParams(searchParams);
            next.set('runId', runId);
            next.set('tab', 'runs');
            setSearchParams(next, {replace: true});
          }}
        />
      )}

      <AlertDialog open={runConfirmOpen} onOpenChange={setRunConfirmOpen}>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>
              {t(
                unfilteredFullLoadTables.length > 0
                  ? 'pipelines.detail.fullLoadConfirm.title'
                  : 'pipelines.detail.runConfirm.title',
              )}
            </AlertDialogTitle>
            <AlertDialogDescription asChild>
              <div className="space-y-2">
                <p>
                  {unfilteredFullLoadTables.length > 0
                    ? t('pipelines.detail.fullLoadConfirm.body', {
                        count: unfilteredFullLoadTables.length,
                      })
                    : t('pipelines.detail.runConfirm.body', {
                        count: pipe.tables?.length ?? 0,
                      })}
                </p>
                {unfilteredFullLoadTables.length > 0 && (
                  <ul className="max-h-32 space-y-0.5 overflow-y-auto rounded border bg-muted/40 p-2 font-mono text-xs">
                    {unfilteredFullLoadTables.slice(0, 8).map((table) => (
                      <li key={table.id}>
                        • {table.source_schema ? `${table.source_schema}.` : ''}
                        {table.source_table}
                      </li>
                    ))}
                    {unfilteredFullLoadTables.length > 8 && (
                      <li className="text-muted-foreground">
                        {t('pipelines.detail.fullLoadConfirm.more', {
                          count: unfilteredFullLoadTables.length - 8,
                        })}
                      </li>
                    )}
                  </ul>
                )}
              </div>
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>{t('common.cancel')}</AlertDialogCancel>
            {/* "Add a WHERE first" is only advice worth giving when an
                unfiltered full load is what is about to happen. */}
            {unfilteredFullLoadTables.length > 0 && (
              <Button
                type="button"
                variant="outline"
                onClick={() => {
                  setRunConfirmOpen(false);
                  setEditOpen(true);
                }}
              >
                {t('pipelines.detail.fullLoadConfirm.edit')}
              </Button>
            )}
            <AlertDialogAction onClick={() => void executePrimary()}>
              {t(
                unfilteredFullLoadTables.length > 0
                  ? 'pipelines.detail.fullLoadConfirm.run'
                  : 'pipelines.detail.runConfirm.run',
              )}
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>

      <RunTablesConfirmDialog
        tables={tableRun?.tables ?? null}
        needsRecovery={needsRecovery}
        onCancel={() => setTableRun(null)}
        onConfirm={(runnable) => {
          const fromSelection = tableRun?.fromSelection ?? false;
          setTableRun(null);
          void runTables(runnable, fromSelection);
        }}
      />

      {/* A bookmarked ?tab=operations on a pipeline with nothing to backfill
          would otherwise select a tab that is no longer rendered, leaving the
          whole panel blank. Fall back to the overview instead. */}
      <Tabs
        value={activeTab === 'operations' && !canBackfill ? 'overview' : activeTab}
        onValueChange={setActiveTab}
      >
        <TabsList className="h-auto max-w-full flex-wrap">
          <TabsTrigger value="overview">{t('pipelines.detail.tabs.overview')}</TabsTrigger>
          <TabsTrigger value="runs">{t('pipelines.detail.tabs.runs')}</TabsTrigger>
          {/* Backfill only means something for a one-way incremental cursor.
              A full-load pipeline rewrites everything each run, so there is no
              gap to go back for — showing the tab there offered a screen whose
              only content was "you cannot use this". */}
          {canBackfill && <TabsTrigger value="operations">{t('batchOps.title')}</TabsTrigger>}
          {/* [I2 Reconciliation v1.1] Camp B per-pipeline verify config. */}
          <TabsTrigger value="reconciliation">
            {t('pipelines.detail.tabs.reconciliation')}
          </TabsTrigger>
        </TabsList>

        <TabsContent value="overview" className="space-y-4">
          {/* [Reliability 2026-05-29] StuckRunBanner — run has been in-flight
              far longer than expected (likely orphaned: process died /
              queue wedged). Surfaces the truth instead of a forever-spinner;
              Refresh re-checks, Stop (header) cancels. */}
          {isRunStuck && latestRun && (
            <div className="rounded-md border border-destructive/30 bg-destructive/10 p-3 flex items-start gap-3">
              <AlertTriangle className="h-5 w-5 text-destructive mt-0.5 shrink-0" />
              <div className="flex-1 min-w-0">
                <div className="text-sm font-medium text-destructive">
                  {t('pipelines.stuckBanner.title')}
                </div>
                <div className="text-xs text-muted-foreground mt-0.5">
                  {t('pipelines.stuckBanner.detail', {
                    runId: latestRun.id.slice(0, 8),
                  })}
                </div>
              </div>
              <button
                type="button"
                className="text-xs underline text-destructive hover:opacity-80 shrink-0 disabled:opacity-50"
                onClick={onRefresh}
                disabled={isRefreshing}
              >
                {t('pipelines.stuckBanner.refresh')}
              </button>
            </div>
          )}

          {/* M1a WaitingSourceBanner — top of Overview khi run đang chờ cờ
              nguồn. Operator click "Chạy ngay" sẽ thấy ngay banner này thay
              vì phải đoán hoặc nhảy sang tab Lịch sử. */}
          {isWaitingSource && latestRun && (
            <div className="rounded-md border border-warning/30 bg-warning/10 p-3 flex items-start gap-3">
              <Hourglass className="h-5 w-5 text-warning mt-0.5 shrink-0 animate-pulse" />
              <div className="flex-1 min-w-0">
                <div className="text-sm font-medium text-warning">
                  {t('pipelines.readiness.waitingBanner.title')}
                </div>
                <div className="text-xs text-muted-foreground mt-0.5">
                  {t('pipelines.readiness.waitingBanner.detail', {
                    runId: latestRun.id.slice(0, 8),
                  })}
                </div>
              </div>
              <button
                type="button"
                className="text-xs underline text-warning hover:opacity-80 shrink-0"
                onClick={() => setActiveTab('runs')}
              >
                {t('pipelines.readiness.waitingBanner.viewRun')}
              </button>
            </div>
          )}

          {/* FailedRunBanner — top of Overview khi latest run failed. Operator
              thấy lỗi ngay không cần scroll. */}
          {latestRun?.status === 'failed' && (
            <FailedRunBanner
              run={latestRun}
              onViewLog={() => {
                updateSelectedRun(latestRun.id);
                setLogsOpen(true);
              }}
            />
          )}

          {watermarkRecoveryTables.length > 0 && (
            <div className="rounded-md border border-destructive/40 bg-destructive/10 p-3 flex items-start gap-3">
              <AlertTriangle className="h-5 w-5 text-destructive mt-0.5 shrink-0" />
              <div className="flex-1 min-w-0 space-y-1">
                <div className="text-sm font-medium text-destructive">
                  {t(
                    'pipelines.watermark.recoveryRequiredTitle',
                    'Bảng đích rỗng nhưng checkpoint vẫn còn',
                  )}
                </div>
                <div className="text-xs text-muted-foreground">
                  {t(
                    'pipelines.watermark.recoveryRequiredDetail',
                    'Chạy thường sẽ tiếp tục sau checkpoint và bỏ qua dữ liệu lịch sử. Dải khôi phục đã được chuẩn bị sẵn ở tab Nạp lại dữ liệu.',
                  )}
                </div>
                <ul className="space-y-0.5 font-mono text-xs">
                  {watermarkRecoveryTables.map((w) => (
                    <li key={w.sink_table}>
                      {w.sink_table}: bootstrap {w.watermark_initial ?? '—'} · checkpoint{' '}
                      {w.committed_checkpoint ?? '—'} · target {w.status}
                    </li>
                  ))}
                </ul>
              </div>
              <button
                type="button"
                className="text-xs underline text-destructive hover:opacity-80 shrink-0"
                onClick={() => setActiveTab('operations')}
              >
                {t('pipelines.watermark.openRecovery', 'Mở Nạp lại dữ liệu')}
              </button>
            </div>
          )}

          {metrics && (
            <LowSuccessRateBanner
              successRate={metrics.success_rate.percent}
              failedCount={metrics.success_rate.failed}
              totalCount={metrics.success_rate.total}
              onViewFailed={showFailedRuns}
            />
          )}

          {/* 4 cards: success rate / last success / avg duration / next run */}
          <MetricCards pipelineId={pipe.id} />

          {/* LiveRunPanel — 2 nhánh:
              1. isOptimisticRunning (chưa có run thật): hiện skeleton "Đang khởi động"
                 để reset thông số cũ ngay lập tức thay vì cho thấy metrics run trước.
              2. isRunInFlightReal: hiện metrics thật từ latestRun. */}
          {isOptimisticRunning && !isRunInFlightReal && (
            <Card>
              <CardHeader className="pb-2">
                <div className="flex items-center justify-between gap-2">
                  <CardTitle className="text-base flex items-center gap-2">
                    <Loader2 className="h-4 w-4 animate-spin text-muted-foreground" />
                    {t('pipelines.cardLiveMetricsStarting', 'Đang kiểm tra và chuẩn bị run mới...')}
                  </CardTitle>
                </div>
              </CardHeader>
              <CardContent>
                <div className="grid grid-cols-2 md:grid-cols-4 gap-3">
                  {Array.from({ length: 4 }).map((_, i) => (
                    <div key={i} className="space-y-1">
                      <Skeleton className="h-3 w-20" />
                      <Skeleton className="h-6 w-12" />
                    </div>
                  ))}
                </div>
              </CardContent>
            </Card>
          )}
          {latestRun && isRunInFlightReal && (
            <Card>
              <CardHeader className="pb-2">
                <div className="flex items-center justify-between gap-2">
                  <CardTitle className="text-base">
                    {t('pipelines.cardLiveMetrics', { run: latestRun.run_number })}
                  </CardTitle>
                  <ElapsedTimer
                    startedAt={latestRun.started_at}
                    isRunning={isRunInFlightReal}
                    finalSeconds={latestRun.duration_seconds}
                  />
                </div>
              </CardHeader>
              <CardContent>
                <RunMetrics
                  run={latestRun}
                  sourceCount={
                    pipe.sync_mode === 'full_load' && !sourceCountQ.data?.error
                      ? sourceCountQ.data?.count ?? null
                      : null
                  }
                />
              </CardContent>
            </Card>
          )}

          {/* Multi-table per-table status (single-table tự ẩn) */}
          <TablesSyncList
            pipe={pipe}
            latestRun={latestRun}
            isRunInFlight={isRunInFlight}
            starting={starting}
            selection={canSelectTables ? selection : null}
            onRunTables={(tables, fromSelection) => setTableRun({ tables, fromSelection })}
          />

          <SourceSetStatus pipe={pipe} />

          {/* M1a Source Readiness — collapsible "Điều kiện bắt đầu". */}
          <ReadinessChecksSection
            pipelineId={pipe.id}
            pipelineType={pipe.pipeline_type}
            tables={pipe.tables}
          />

          <ConfigCollapsible
            pipe={pipe}
            onEdit={onEditClick}
            editDisabled={isRunInFlight}
          />
        </TabsContent>

        <TabsContent value="runs">
          <RunsTab
            pipelineId={pipe.id}
            selectedRunId={selectedRun}
            onSelectRun={(rid) => {
              updateSelectedRun(rid);
              setLogsOpen(true);
            }}
          />
        </TabsContent>

        <TabsContent value="reconciliation">
          <ReconciliationTab pipe={pipe} />
        </TabsContent>
        <TabsContent value="operations"><OperationsTab pipeline={pipe} /></TabsContent>
      </Tabs>

      <Dialog open={logsOpen} onOpenChange={open => {
        setLogsOpen(open);
        if (!open) { const next = new URLSearchParams(searchParams); next.delete('runId'); setSearchParams(next, {replace: true}); }
      }}>
        <DialogContent className="max-h-[90dvh] max-w-4xl overflow-y-auto">
          <DialogHeader>
            <DialogTitle>{t('batchOps.runDetail')}</DialogTitle>
          </DialogHeader>
          {selectedRun && id && <RunDetail pipelineId={id} runId={selectedRun} />}
        </DialogContent>
      </Dialog>

      <PipelineWizardV2
        open={editOpen}
        onOpenChange={setEditOpen}
        mode="edit"
        pipelineId={pipe.id}
        initialStep={editInitialStep}
      />
    </div>
  );
}
