import { useEffect, useMemo, useState, useRef } from 'react';
import { useTranslation } from 'react-i18next';
import { toast } from 'sonner';
import {
  AlertCircle,
  AlertTriangle,
  CheckCircle2,
  Clock,
  Hourglass,
  Loader2,
  Play,
  Search,
  StopCircle,
} from 'lucide-react';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Badge } from '@/components/ui/badge';
import { Input } from '@/components/ui/input';
import { Button } from '@/components/ui/button';
import { Checkbox } from '@/components/ui/checkbox';
import {
  useRunSubRuns,
  useTablesLastStatus,
  useTriggerPipelineTables,
} from '@/hooks/usePipelines';
import { toastApiError } from '@/lib/apiError';
import { formatCompact, formatNumber, formatRelative, formatAppDateTime } from '@/lib/formatters';
import { hasRole } from '@/lib/roles';
import { cn } from '@/lib/utils';
import { useAuthStore } from '@/stores/authStore';
import RetryFailedButton from '@/components/pipelines/RetryFailedButton';
import type { Pipeline, PipelineRun, PipelineTableRun, RunStatus } from '@/types/pipeline';
import { addedAfterRun, runTableIds, subRunsByTableId } from './runTables';
import RunTablesConfirmDialog, { MAX_TABLES_PER_RUN } from './RunTablesConfirmDialog';
import TableSelectionBar from './TableSelectionBar';
import { useTableSelection } from './useTableSelection';

type FilterKey = 'all' | 'success' | 'failed' | 'canceled' | 'running' | 'pending';

// TablesSyncList — chỉ hiển thị khi pipeline là multi-table (>1 bảng).
// Single-table không cần view này (ConfigCollapsible đã show table info).
// Data nguồn:
// - latestRun có sub_runs → render từ summary (top failures + dict counts)
//   + danh sách bảng từ pipe.tables để show "pending" cho bảng chưa start.

/** Colour the freshness stamp by how old it is, so an operator can scan a
 *  long list and spot the one table that hasn't landed since Monday without
 *  reading every row. Thresholds match the SLA operators actually use here:
 *  green under a day, amber between 1 and 3, red over 3 days. */
function freshnessTone(
  iso: string | null | undefined,
  missedLatest = false,
): string {
  if (!iso) return 'text-muted-foreground/70';
  const age = Date.now() - new Date(iso).getTime();
  if (!Number.isFinite(age) || age < 0) return 'text-muted-foreground/70';
  const days = age / 86_400_000;
  // A table the latest run never reached is behind whatever its age says.
  if (days < 1 && !missedLatest) return 'text-success';
  if (days < 3) return 'text-amber-600 dark:text-amber-400';
  return 'text-destructive';
}

function statusToIcon(status: RowStatus) {
  if (status === 'publishing')
    return <Loader2 className="h-3.5 w-3.5 text-success animate-spin" />;
  if (status === 'not_loaded')
    return <AlertTriangle className="h-3.5 w-3.5 text-warning" />;
  if (status === 'success')
    return <CheckCircle2 className="h-3.5 w-3.5 text-success" />;
  if (status === 'failed' || status === 'partial_success')
    return <AlertCircle className="h-3.5 w-3.5 text-destructive" />;
  if (status === 'running')
    return <Loader2 className="h-3.5 w-3.5 text-primary animate-spin" />;
  if (status === 'canceled')
    return <StopCircle className="h-3.5 w-3.5 text-muted-foreground" />;
  return <Clock className="h-3.5 w-3.5 text-muted-foreground" />;
}

/** `not_loaded`: the latest run ended (failed or stopped) before it reached
 *  this table — e.g. a source check refused the whole run. The table's last
 *  terminal status is from an older run; showing that ✓ would say the table
 *  is current when the scheduled load never happened. */
/** `publishing`: SingleStore only — a full-load table whose new copy still
 *  waits in `<table>_vN` for its swap. Never derived on the Iceberg lake,
 *  where a table is published by its wave; kept so the two trees share the
 *  rendering code. */
type RowStatus = RunStatus | 'pending' | 'not_loaded' | 'publishing';

interface Row {
  key: string;
  tableId: string;
  ordinal: number;
  /** When the table joined the pipeline — a run created before it skipped it. */
  createdAt?: string;
  name: string;
  sourceTable: string;
  sinkTable: string;
  syncMode: string;
  /** >1 while the new load waits in `<table>_vN` for its swap. */
  sinkVersion?: number;
  status: RowStatus;
  rows?: number;
  error?: string | null;
  /** ISO timestamp of the most recent SUCCESSFUL landing for this table.
   *  Distinct from the terminal status shown by the row's icon — a table
   *  can be `failed` today and still have last_success_at from yesterday. */
  lastSuccessAt?: string | null;
}

interface RowSnapshot {
  status: RunStatus;
  rows?: number;
  error?: string | null;
  lastSuccessAt?: string | null;
}

interface Props {
  pipe: Pipeline;
  latestRun: PipelineRun | undefined;
  isRunInFlight?: boolean;
  /** Sink tables whose target lost its data while the checkpoint survived —
   *  a normal incremental run would skip the history (same guard as the
   *  page's main Run button). */
  recoveryRequiredSinks?: string[];
}

export default function TablesSyncList({
  pipe,
  latestRun,
  isRunInFlight = false,
  recoveryRequiredSinks = [],
}: Props) {
  const { t } = useTranslation();
  const triggerTable = useTriggerPipelineTables();
  const user = useAuthStore((s) => s.user);
  const [pendingIds, setPendingIds] = useState<ReadonlySet<string>>(() => new Set());
  // Confirm trước khi chạy — trước đây click Play là chạy luôn, dễ trigger
  // nhầm khi user chỉ muốn xem, hoặc reset checkpoint của bảng đang
  // incremental. Dialog cảnh báo hành vi thật (incremental tiếp tục / full_load
  // TRUNCATE) rồi mới enqueue. 1 bảng (Play ở dòng) hoặc nhiều bảng (thanh
  // chọn) dùng chung dialog; `fromSelection` để xoá lựa chọn khi chạy xong.
  const [confirm, setConfirm] = useState<{ rows: Row[]; fromSelection: boolean } | null>(
    null,
  );
  // [2026-12-02] Chọn nhiều bảng để chạy cùng một run — trước đây phải bấm
  // Play từng bảng, mỗi lần một run riêng (và run sau bị chặn khi run trước
  // còn chạy).
  const allTableIds = useMemo(() => pipe.tables.map((tb) => tb.id), [pipe.tables]);
  const selection = useTableSelection(allTableIds);
  // [Phase 3.8 D-053 2026-05-14] Pipelines vài chục/trăm bảng → cần search +
  // filter theo status để inspect nhanh (vd: tìm 5 fail trong 100 bảng).
  const [query, setQuery] = useState('');
  const [filter, setFilter] = useState<FilterKey>('all');
  const isLatestRunInFlight =
    latestRun != null &&
    ['pending', 'running', 'queued', 'waiting_source', 'canceling'].includes(
      latestRun.status,
    );
  const touchedSet = useMemo(
    () =>
      latestRun?.retry_of_table_ordinals
        ? new Set(latestRun.retry_of_table_ordinals)
        : null,
    [latestRun?.retry_of_table_ordinals],
  );
  // The tables the latest run covered, by id. Its retry ordinals describe the
  // table list of that moment and go stale as soon as the list is edited.
  const latestRunTableIds = useMemo(
    () => runTableIds(latestRun),
    [latestRun],
  );
  const tableIdByOrdinal = useMemo(
    () => new Map(pipe.tables.map((tb) => [tb.ordinal, tb.id])),
    [pipe.tables],
  );
  // Fetch sub-runs thật của latestRun để biết status từng bảng. Trước đây chỉ
  // dùng summary nên khi run đang chạy UI phải suy diễn tất cả bảng = running.
  const subRunsQ = useRunSubRuns(
    pipe.id,
    latestRun?.id,
    { page: 1, page_size: Math.min(Math.max(pipe.tables.length, 1), 500) },
    {
      enabled: !!latestRun && (latestRun.total_tables ?? 0) > 0,
      refetchIntervalMs: isLatestRunInFlight ? 3_000 : undefined,
    },
  );
  const subRuns = subRunsQ.data;
  // Derive an instantaneous per-table sink rate from consecutive exact
  // rows_written snapshots.  The BE and this query both poll every 3s, so the
  // display normally advances every 3-6s without adding a DB column or
  // guessing by equally splitting the aggregate pipeline rate.
  const liveSamples = useRef<Map<string, { rows: number; at: number }>>(new Map());
  const [liveRates, setLiveRates] = useState<Record<string, number>>({});
  useEffect(() => {
    liveSamples.current.clear();
    setLiveRates({});
  }, [latestRun?.id]);
  useEffect(() => {
    const items = subRunsQ.data?.items;
    if (!items) return;
    const at = subRunsQ.dataUpdatedAt || Date.now();
    const nextRates: Record<string, number> = {};
    for (const item of items) {
      if (!item.pipeline_table_id) continue;
      const rowsWritten = Number(item.rows_written || 0);
      const previous = liveSamples.current.get(item.pipeline_table_id);
      if (
        item.status === 'running' &&
        previous &&
        at > previous.at &&
        rowsWritten >= previous.rows
      ) {
        nextRates[item.pipeline_table_id] =
          ((rowsWritten - previous.rows) * 1_000) / (at - previous.at);
      }
      liveSamples.current.set(item.pipeline_table_id, { rows: rowsWritten, at });
    }
    setLiveRates(nextRates);
  }, [subRunsQ.data?.items, subRunsQ.dataUpdatedAt]);
  // [2026-06-23] Per-ordinal last-terminal cross-run — thay cho baselineRun
  // (vốn sai khi run trước đó cũng là subset re-run, khiến 3 bảng còn lại
  // mất số dòng & về 'pending'). Endpoint nhẹ, refresh khi run terminal.
  const { data: lastStatus } = useTablesLastStatus(pipe.id, {
    enabled: true,
    refetchIntervalMs: isLatestRunInFlight ? undefined : 15_000,
  });
  const lastStatusById = useMemo(() => {
    const m = new Map<string, RowSnapshot>();
    (lastStatus?.items ?? []).forEach((s) => {
      // An older API sends no id; its ordinal is the table's current one.
      const tableId = s.pipeline_table_id ?? tableIdByOrdinal.get(s.ordinal);
      if (!tableId) return;
      m.set(tableId, {
        status: s.status,
        rows: s.rows_written,
        error: s.refresh_error,
        lastSuccessAt: s.last_success_at,
      });
    });
    return m;
  }, [lastStatus, tableIdByOrdinal]);

  const stableRowCache = useRef<Map<string, RowSnapshot>>(new Map());
  // Track which run the cache belongs to — clear when latestRun changes so
  // stale terminal statuses from a prior run don't bleed into the new run's
  // view. Without this, the cache keeps "success" from run #5 and may serve
  // it for tables in run #6 during the brief window when baselineSubRuns and
  // subRuns are both undefined (query key just changed).
  const cachedRunId = useRef<string | undefined>(undefined);
  if (latestRun?.id !== cachedRunId.current) {
    stableRowCache.current.clear();
    cachedRunId.current = latestRun?.id;
  }

  if (subRuns?.items) {
    for (const tr of subRuns.items) {
      if (
        tr.pipeline_table_id &&
        ['success', 'failed', 'partial_success', 'canceled'].includes(tr.status)
      ) {
        stableRowCache.current.set(tr.pipeline_table_id, {
          status: tr.status,
          rows: tr.rows_written,
          error: tr.error_message,
        });
      }
    }
  }
  // [2026-06-23] lastStatusById (backend, latest result per table) là baseline
  // chuẩn cho các bảng KHÔNG nằm trong run hiện tại — seed vào cache để giữ
  // số dòng + ✓ ngay từ paint đầu, không phụ thuộc thứ tự fetch.
  lastStatusById.forEach((snap, tableId) => {
    if (!stableRowCache.current.has(tableId)) {
      stableRowCache.current.set(tableId, snap);
    }
  });

  const rows = useMemo<Row[]>(() => {
    if (pipe.tables.length === 0) return [];
    // Build base list từ pipe.tables (source_table → sink_table).
    const base: Row[] = pipe.tables.map((tb) => ({
      key: tb.id,
      tableId: tb.id,
      ordinal: tb.ordinal,
      createdAt: tb.created_at,
      name:
        (tb.source_schema ? tb.source_schema + '.' : '') +
        tb.source_table +
        ' → ' +
        tb.sink_table,
      sourceTable: tb.source_table,
      sinkTable: tb.sink_table,
      syncMode: tb.sync_mode,
      sinkVersion: tb.sink_version,
      status: 'pending' as const,
    }));

    // ---------- helpers ----------
    // touchedSet == null → full run (ALL tables in run).
    // touchedSet != null → subset/retry (only ordinals in set).
    // [2026-06-25] Optimistic-window guard: khi user bấm "Chạy ngay" (main
    // button = full run), FE flip isOptimisticRunning=true ngay nhưng
    // latestRun còn là run terminal trước (5s window đợi runs-poll). Nếu run
    // trước là subset re-run (vd RetryFailedButton → retry_of_table_ordinals
    // = [1]), touchedSet leak sang giai đoạn optimistic → chỉ ordinal 1 hiện
    // 'running', các bảng khác fall vào baseline (✓ status cũ). Triệu chứng
    // user thấy: "1 bảng quay trước, rồi 5s sau cả 4 bảng quay". Trong stale
    // transition, main button chỉ trigger full run nên ta CỐ tình ignore
    // touchedSet — tất cả bảng đều trong run mới.
    const ignoreTouchedSet =
      isRunInFlight && latestRun != null &&
      ['success', 'failed', 'partial_success', 'canceled'].includes(
        latestRun.status,
      );
    const isInThisRun = (r: Row) => {
      if (ignoreTouchedSet) return true;
      // The run's own table list; a table added or re-added since is not in it.
      if (latestRunTableIds) return latestRunTableIds.has(r.tableId);
      if (addedAfterRun(r.createdAt, latestRun)) return false;
      return touchedSet == null || touchedSet.has(r.ordinal);
    };
    const notInRun = (r: Row) => !isInThisRun(r);

    const runMap = subRunsByTableId(subRuns?.items);

    // Bảng không thuộc run hiện tại → ưu tiên baseline backend (last terminal
    // per ordinal, cross-run), fallback cache client nếu backend chưa load.
    const fromStableOrBaseline = (r: Row): Row => {
      const last = lastStatusById.get(r.tableId);
      if (last) {
        return {
          ...r,
          status: last.status,
          rows: last.rows,
          error: last.error,
          lastSuccessAt: last.lastSuccessAt,
        };
      }
      const cached = stableRowCache.current.get(r.tableId);
      if (cached) {
        return { ...r, ...cached };
      }
      return r;
    };

    const _TERMINAL_STATUSES = ['success', 'failed', 'partial_success', 'canceled'];

    const fromCurrentSubRun = (r: Row, sub: PipelineTableRun): Row => {
      // While the overall run is still in-flight AND this table is part of the
      // run, non-terminal sub_run statuses render as 'running' to avoid showing
      // a misleading clock/pending icon when the pipeline is clearly active.
      // For full runs touchedSet==null → isInThisRun always true.
      const isSubTerminal = _TERMINAL_STATUSES.includes(sub.status);
      // A table whose wave has not started yet is still 'pending' on the
      // server; say "waiting its turn" rather than spin it with the table
      // actually being read (25/09: five rows spun while one was read).
      const waitingTurn = isLatestRunInFlight && sub.status === 'pending';
      const showRunning =
        isLatestRunInFlight &&
        isInThisRun(r) &&
        !isSubTerminal &&
        !waitingTurn;
      // The current sub-run has no freshness field — carry the baseline
      // last_success_at forward so a running/failed table still shows how
      // long ago it last landed.
      const baseline = lastStatusById.get(r.tableId);
      // On the Iceberg lake a table run turns `success` as its wave publishes
      // the staging branch onto `main` (seconds apart), so a ✓ is already the
      // data readers see — SingleStore's `_vN` swap window has no equivalent.
      return {
        ...r,
        status: waitingTurn
          ? 'pending'
          : showRunning
            ? 'running'
            : sub.status,
        rows: sub.rows_written,
        error: sub.error_message,
        lastSuccessAt: baseline?.lastSuccessAt,
      };
    };

    // ---------- Stale sub_runs guard ----------
    // When user triggers a new run, `runs` query (5s poll) may not yet reflect
    // the new run. During that window `latestRun` is still the OLD terminal
    // run, and `subRuns` contains OLD data (success/failed with rows from the
    // previous run). Detect this by checking isRunInFlight (optimistic flag
    // set by PipelineDetailPage immediately on click) against the actual
    // latestRun status. If optimistic says "running" but latestRun is terminal,
    // the data is stale — treat as no-sub-runs and show 'running' for all.
    const latestRunTerminal = latestRun != null &&
      _TERMINAL_STATUSES.includes(latestRun.status);
    // A run that ended failed or stopped leaves each table it covers in one of
    // two states: it has a table run (its own status), or the run never got to
    // it — a source check or dispatch refused the run before any table run was
    // created (`total_tables` empty, so no sub-runs are even fetched), or the
    // run died before this table's turn. The latter must not borrow an older
    // run's ✓.
    const latestRunStopped = latestRun != null &&
      (latestRun.status === 'failed' || latestRun.status === 'canceled');
    const notLoaded = (r: Row): Row => ({
      ...fromStableOrBaseline(r),
      status: 'not_loaded' as const,
      error: null,
    });
    // isRunInFlight includes the optimistic flag; isLatestRunInFlight is
    // purely from latestRun.status. When isRunInFlight=true but
    // latestRunTerminal=true → stale transition window.
    const isStaleTransition = isRunInFlight && latestRunTerminal;

    if (!subRuns || isStaleTransition) {
      return base.map((r) => {
        if (notInRun(r)) return fromStableOrBaseline(r);
        // During stale transition, force all in-run tables to 'running'.
        if (isStaleTransition) return { ...r, status: 'running' as RunStatus };
        // Fallback: run is in-flight (pending/queued/waiting_source) →
        // show running for tables in this run.
        if (isLatestRunInFlight && isInThisRun(r))
          return { ...r, status: 'running' as RunStatus };
        // Refused before any table ran: there are no sub-runs to wait for.
        if (latestRunStopped && (latestRun?.total_tables ?? 0) === 0)
          return notLoaded(r);
        // Terminal run mà sub-runs chưa tải được: không được lấy status/error
        // tổng rồi gán cho mọi bảng. Dùng last-known per-table hoặc để pending.
        return fromStableOrBaseline(r);
      });
    }

    return base.map((r) => {
      // Untouched-by-this-subset → giữ trạng thái gần nhất từ run trước.
      if (notInRun(r)) return fromStableOrBaseline(r);
      const sub = runMap.get(r.tableId);
      if (sub) return fromCurrentSubRun(r, sub);
      // Fallback: run is in-flight → show running for tables in this run.
      if (isLatestRunInFlight && isInThisRun(r))
        return { ...r, status: 'running' as RunStatus };
      // The run is over, its table runs are loaded, and this table has none:
      // the run stopped before reaching it.
      if (latestRunStopped) return notLoaded(r);
      return fromStableOrBaseline(r);
    });
  }, [
    pipe.tables,
    subRuns,
    lastStatusById,
    latestRunTableIds,
    latestRun,
    latestRun?.status,
    latestRun?.total_tables,
    isLatestRunInFlight,
    isRunInFlight,
    touchedSet,
  ]);

  // Hooks phải gọi unconditionally — đặt filtered/visible memo TRƯỚC early return.
  const visible = useMemo(() => {
    const q = query.trim().toLowerCase();
    return rows.filter((r) => {
      if (filter !== 'all') {
        // 'failed' filter cover table-level partial_success.
        if (filter === 'failed') {
          if (
            r.status !== 'failed' &&
            r.status !== 'partial_success' &&
            r.status !== 'not_loaded'
          )
            return false;
        } else if (filter === 'running') {
          if (r.status !== 'running' && r.status !== 'publishing') return false;
        } else if (r.status !== filter) {
          return false;
        }
      }
      if (q && !r.name.toLowerCase().includes(q)) return false;
      return true;
    });
  }, [rows, query, filter]);
  const visibleIds = useMemo(() => visible.map((r) => r.tableId), [visible]);

  if (pipe.tables.length === 0) return null;

  // Derive counts from the (retry-aware) rows so the badges match the list —
  // e.g. a 2-table retry shows ✓3 (untouched) + 2 running, not ✓0.
  const ok = rows.filter((r) => r.status === 'success').length;
  const failed = rows.filter(
    (r) => r.status === 'failed' || r.status === 'partial_success',
  ).length;
  const canceled = rows.filter((r) => r.status === 'canceled').length;
  const notLoaded = rows.filter((r) => r.status === 'not_loaded').length;
  const running = rows.filter(
    (r) => r.status === 'running' || r.status === 'publishing',
  ).length;
  const refreshItems = lastStatus?.items ?? [];
  // Backward-compatible during rolling deploy: an older API has no
  // refresh_state field, which means "unknown/legacy", not unavailable.
  // `refreshing`/`refresh_failed` are a `_vN` candidate's states: the serving
  // table keeps the previous load throughout, so they are not "do not use".
  const unavailable = refreshItems.filter(
    (item) =>
      item.refresh_state &&
      !['ready', 'refreshing', 'refresh_failed'].includes(item.refresh_state),
  );
  const refreshing = refreshItems.filter((item) => item.refresh_state === 'refreshing');
  const refreshFailed = refreshItems.filter(
    (item) => item.refresh_state === 'refresh_failed',
  );

  const FILTERS: { key: FilterKey; label: string }[] = [
    { key: 'all', label: t('pipelines.detail.tables.filterAll') },
    { key: 'success', label: t('pipelines.detail.tables.stateOk') },
    { key: 'failed', label: t('pipelines.detail.tables.stateFailed') },
    { key: 'canceled', label: t('pipelines.detail.tables.stateCanceled') },
    { key: 'running', label: t('pipelines.detail.tables.stateRunning') },
    { key: 'pending', label: t('pipelines.detail.tables.statePending') },
  ];
  const runOneDisabled =
    isRunInFlight || triggerTable.isPending || pipe.status !== 'active';

  // Selecting only serves "run these": hidden where nothing can run — a
  // single-table pipeline (its Play is enough), an inactive one, or a role
  // the trigger endpoint refuses (same rule as RetryFailedButton).
  // The trigger endpoints take admin/de only; other roles see the state of a
  // row but no button that can only answer 403.
  const canRun = hasRole(user, 'admin', 'de');
  const canSelect = pipe.tables.length > 1 && pipe.status === 'active' && canRun;
  const selectedRows = rows.filter((r) => selection.selected.has(r.tableId));
  const selectionBlockedReason = isRunInFlight
    ? t('pipelines.detail.tables.runSelectedBusy')
    : selectedRows.length > MAX_TABLES_PER_RUN
      ? t('pipelines.detail.tables.runSelectedTooMany', { max: MAX_TABLES_PER_RUN })
      : null;

  const needsRecovery = (row: Row) =>
    recoveryRequiredSinks.some((s) => s.toUpperCase() === row.sinkTable.toUpperCase());
  const runTables = async (targets: Row[], fromSelection: boolean) => {
    if (targets.length === 0) return;
    setPendingIds(new Set(targets.map((r) => r.tableId)));
    // The API caps `reason` at 500 characters; a long selection (or one long
    // schema.table → sink name) must not turn a valid run into a 422.
    const reasonFull =
      targets.length === 1
        ? `manual selected table run: ${targets[0].name}`
        : `manual selected table run (${targets.length} tables): ` +
          targets.map((r) => r.sourceTable).join(', ');
    const reason = reasonFull.length > 500 ? `${reasonFull.slice(0, 499)}…` : reasonFull;
    try {
      const result = await triggerTable.mutateAsync({
        id: pipe.id,
        tableIds: targets.map((r) => r.tableId),
        reason,
      });
      const runId = result.run_id.slice(0, 8);
      toast.success(
        targets.length === 1
          ? t('pipelines.detail.tables.runOneToast', {
              table: targets[0].sourceTable,
              runId,
            })
          : t('pipelines.detail.tables.runManyToast', { count: targets.length, runId }),
      );
      if (fromSelection) selection.clear();
    } catch (err: unknown) {
      // Keep the selection: the operator fixes the cause and presses Run again.
      toastApiError(
        err,
        targets.length === 1
          ? t('pipelines.detail.tables.runOneFailed', 'Chạy lại bảng thất bại')
          : t('pipelines.detail.tables.runManyFailed'),
      );
    } finally {
      setPendingIds(new Set());
    }
  };
  const captionIndent = canSelect ? 'ml-11' : 'ml-5';

  return (
    <Card>
      <CardHeader className="pb-2">
        <div className="flex items-center justify-between gap-2 flex-wrap">
          <CardTitle className="text-base">
            {t('pipelines.detail.tables.title')}
            <span className="text-xs text-muted-foreground ml-2 font-normal">
              {t('pipelines.detail.tables.showing', {
                shown: visible.length,
                total: pipe.tables.length,
              })}
            </span>
          </CardTitle>
          <div className="flex items-center gap-2 text-xs">
            <Badge variant="outline" className="gap-1">
              <CheckCircle2 className="h-3 w-3 text-success" />
              {ok}
            </Badge>
            {running > 0 && (
              <Badge variant="outline" className="gap-1">
                <Loader2 className="h-3 w-3 text-primary animate-spin" />
                {running}
              </Badge>
            )}
            {failed > 0 && (
              <Badge variant="outline" className="gap-1">
                <AlertCircle className="h-3 w-3 text-destructive" />
                {failed}
              </Badge>
            )}
            {canceled > 0 && (
              <Badge variant="outline" className="gap-1">
                <StopCircle className="h-3 w-3 text-muted-foreground" />
                {canceled}
              </Badge>
            )}
            {notLoaded > 0 && (
              <Badge
                variant="outline"
                className="gap-1"
                title={t('pipelines.detail.tables.notLoadedBadgeTitle', {
                  count: notLoaded,
                })}
              >
                <AlertTriangle className="h-3 w-3 text-warning" />
                {notLoaded}
              </Badge>
            )}
            {/* [2026-05-29] Retry the failed tables right here on Overview —
                so "bảng nào lỗi thì chạy lại luôn" without going to run
                history. Self-gates on RBAC + retryable status + failedCount>0. */}
            {latestRun && (latestRun.tables_failed ?? 0) > 0 && (
              <RetryFailedButton
                pipelineId={pipe.id}
                runId={latestRun.id}
                runNumber={latestRun.run_number}
                runStatus={latestRun.status}
                failedCount={latestRun.tables_failed ?? 0}
                compact="button"
              />
            )}
          </div>
        </div>
      </CardHeader>
      <CardContent className="space-y-2">
        {unavailable.length > 0 && (
          <div className="flex items-start gap-2 rounded-md border border-warning/40 bg-warning/10 p-2 text-xs">
            <AlertCircle className="h-4 w-4 shrink-0 text-warning" />
            <span>
              {t('pipelines.detail.tables.refreshUnavailable', {
                count: unavailable.length,
              })}
            </span>
          </div>
        )}
        {refreshFailed.length > 0 && (
          <div className="flex items-start gap-2 rounded-md border border-warning/40 bg-warning/10 p-2 text-xs">
            <AlertCircle className="h-4 w-4 shrink-0 text-warning" />
            <span>
              {t('pipelines.detail.tables.refreshCandidateFailed', {
                count: refreshFailed.length,
              })}
            </span>
          </div>
        )}
        {refreshing.length > 0 && (
          <div className="flex items-start gap-2 rounded-md border bg-muted/40 p-2 text-xs text-muted-foreground">
            <Loader2 className="h-4 w-4 shrink-0 animate-spin" />
            <span>
              {t('pipelines.detail.tables.refreshInProgress', {
                count: refreshing.length,
              })}
            </span>
          </div>
        )}
        {subRunsQ.isLoading && latestRun && (
          <div className="flex items-center gap-1.5 text-xs text-muted-foreground">
            <Loader2 className="h-3 w-3 animate-spin" />
            {t('pipelines.detail.tables.metricsLoading')}
          </div>
        )}
        {subRunsQ.isError && latestRun && (
          <div className="flex items-center gap-1.5 text-xs text-warning">
            <AlertCircle className="h-3 w-3" />
            {t('pipelines.detail.tables.metricsUnavailable')}
          </div>
        )}
        {/* Search + filter chips — chỉ hiện khi >10 bảng để tránh clutter UI
            ở pipeline ít bảng. Ngưỡng 10 là heuristic, có thể chỉnh sau. */}
        {pipe.tables.length > 10 && (
          <div className="flex items-center gap-2 flex-wrap">
            <div className="relative flex-1 min-w-[180px]">
              <Search className="absolute left-2 top-1/2 -translate-y-1/2 h-3.5 w-3.5 text-muted-foreground" />
              <Input
                value={query}
                onChange={(e) => setQuery(e.target.value)}
                placeholder={t('pipelines.detail.tables.searchPlaceholder')}
                className="h-8 pl-7 text-xs"
              />
            </div>
            <div className="flex items-center gap-1 flex-wrap">
              {FILTERS.map((f) => (
                <Button
                  key={f.key}
                  type="button"
                  size="sm"
                  variant={filter === f.key ? 'default' : 'outline'}
                  onClick={() => setFilter(f.key)}
                  className="h-7 px-2 text-xs"
                >
                  {f.label}
                </Button>
              ))}
            </div>
          </div>
        )}
        {canSelect && (
          <TableSelectionBar
            visibleIds={visibleIds}
            selected={selection.selected}
            total={pipe.tables.length}
            onSelectVisible={(on) => selection.setMany(visibleIds, on)}
            onClear={selection.clear}
            onRun={() => setConfirm({ rows: selectedRows, fromSelection: true })}
            blockedReason={selectionBlockedReason}
            isStarting={triggerTable.isPending}
          />
        )}
        {visible.length === 0 ? (
          <div className="text-xs text-muted-foreground py-4 text-center">
            {t('pipelines.detail.tables.empty')}
          </div>
        ) : (
          <ul className="divide-y divide-border max-h-72 overflow-y-auto">
            {visible.map((r) => {
              const isSelected = canSelect && selection.selected.has(r.tableId);
              // [2026-06-25] Hiển thị per-table error inline khi bảng fail.
              // Trước đây user chỉ thấy icon đỏ, phải mở popup Logs mới biết
              // tại sao — bí. Error_message giờ đã được humanize ở BE (xem
              // _summarize_seatunnel_error) nên hiển thị thẳng là actionable.
              const showError =
                (r.status === 'failed' ||
                  r.status === 'partial_success' ||
                  r.status === 'canceled') &&
                !!r.error;
              return (
                <li
                  key={r.key}
                  className={cn(
                    'py-1.5 text-sm',
                    canSelect && 'px-1.5 transition-colors',
                    isSelected && 'bg-primary/5',
                    (r.status === 'failed' || r.status === 'partial_success') &&
                      'text-destructive',
                  )}
                >
                  <div className="flex items-center gap-2">
                    {canSelect && (
                      <Checkbox
                        checked={isSelected}
                        // The hit area reaches past the 16px box (Fitts) without
                        // moving the row's layout.
                        className="relative after:absolute after:-inset-2 after:content-['']"
                        aria-label={t('pipelines.detail.tables.selectTable', {
                          table: r.name,
                        })}
                        // Shift+click would otherwise also drag a text
                        // selection across the rows in between.
                        onMouseDown={(e) => {
                          if (e.shiftKey) e.preventDefault();
                        }}
                        onClick={(e) => {
                          e.preventDefault();
                          selection.toggle(r.tableId, visibleIds, e.shiftKey);
                        }}
                      />
                    )}
                    <span
                      className="shrink-0"
                      title={
                        r.status === 'not_loaded'
                          ? t('pipelines.detail.tables.notLoadedTitle', {
                              run: latestRun?.run_number ?? '',
                            })
                          : undefined
                      }
                    >
                      {statusToIcon(r.status)}
                    </span>
                    <span className="font-mono text-xs truncate flex-1" title={r.name}>
                      {r.name}
                    </span>
                    {typeof r.rows === 'number' && r.status !== 'pending' && (
                      <span
                        className="text-xs text-muted-foreground tabular-nums"
                        title={t('pipelines.detail.tables.rowsWrittenTitle')}
                      >
                        {formatNumber(r.rows)}
                        {r.status === 'running' &&
                          liveRates[r.tableId] !== undefined && (
                            <span
                              className="text-primary"
                              title={t(
                                'pipelines.detail.tables.liveRateHint',
                                'Tốc độ HIỆN TẠI (đo trong ~3 giây gần nhất). Khác với "Tốc độ TB" ở trên (trung bình cả run).',
                              )}
                            >
                              {' · '}
                              {formatCompact(liveRates[r.tableId])}/s
                            </span>
                          )}
                      </span>
                    )}
                    {/* Per-table freshness — distinct from the run-level
                        status icon so an operator sees the row is 'failed'
                        today AND that its last successful landing was 28h
                        ago. Absent stamp reads as 'chưa từng nạp'. */}
                    <span
                      className={cn(
                        'text-xs tabular-nums shrink-0',
                        freshnessTone(r.lastSuccessAt, r.status === 'not_loaded'),
                      )}
                      title={
                        r.lastSuccessAt
                          ? t(
                              'pipelines.detail.tables.lastSuccessAtTitle',
                              'Nạp thành công lần cuối: {{when}}',
                              { when: formatAppDateTime(r.lastSuccessAt) },
                            )
                          : t(
                              'pipelines.detail.tables.lastSuccessNever',
                              'Chưa từng nạp thành công',
                            )
                      }
                    >
                      {r.lastSuccessAt ? formatRelative(r.lastSuccessAt) : '—'}
                    </span>
                    {/* Action slot, 2026-09-04. A greyed Play on every row
                        while the pipeline runs looked like twelve broken
                        buttons — the reason only surfaced on hover. Show the
                        row's own state instead, and bring the button back the
                        moment it can actually be pressed. Same rule Dagster
                        uses: an asset covered by an in-progress run reads
                        "Materializing…" where its action would be.

                        Deliberately NOT a pause icon: nothing here can pause.
                        A run can only be cancelled, and only for the whole
                        pipeline (the Dừng button in the header), so a pause
                        glyph would promise an action that does not exist. */}
                    {pendingIds.has(r.tableId) ? (
                      <span
                        className="flex h-7 w-7 shrink-0 items-center justify-center"
                        title={t('pipelines.detail.tables.runOneStartingTitle')}
                      >
                        <Loader2 className="h-3.5 w-3.5 animate-spin text-primary" />
                      </span>
                    ) : r.status === 'running' || r.status === 'publishing' ? (
                      <span
                        className="flex h-7 w-7 shrink-0 items-center justify-center"
                        title={t('pipelines.detail.tables.runOneRunningTitle')}
                      >
                        <Loader2 className="h-3.5 w-3.5 animate-spin text-primary" />
                      </span>
                    ) : !canRun ? (
                      <span className="h-7 w-7 shrink-0" aria-hidden />
                    ) : runOneDisabled ? (
                      <span
                        className="flex h-7 w-7 shrink-0 items-center justify-center"
                        title={
                          pipe.status !== 'active'
                            ? t('pipelines.detail.tables.runOneInactiveTitle')
                            : t('pipelines.detail.tables.runOneBusyTitle')
                        }
                      >
                        <Hourglass className="h-3.5 w-3.5 text-muted-foreground/60" />
                      </span>
                    ) : (
                      <Button
                        type="button"
                        size="icon"
                        variant="ghost"
                        className="h-7 w-7 shrink-0"
                        title={
                          r.syncMode === 'incremental'
                            ? t('pipelines.detail.tables.runOneIncrementalTitle')
                            : t('pipelines.detail.tables.runOneFullLoadTitle')
                        } aria-label={
                          r.syncMode === 'incremental'
                            ? t('pipelines.detail.tables.runOneIncrementalTitle')
                            : t('pipelines.detail.tables.runOneFullLoadTitle')
                        }
                        onClick={() => setConfirm({ rows: [r], fromSelection: false })}
                      >
                        <Play className="h-3.5 w-3.5" />
                      </Button>
                    )}
                  </div>
                  {showError && (
                    <p
                      className={cn(
                        'text-[11px] text-destructive/85 mt-0.5 whitespace-pre-line line-clamp-3',
                        captionIndent,
                      )}
                      title={r.error ?? undefined}
                    >
                      {r.error}
                    </p>
                  )}
                  {r.status === 'pending' && isLatestRunInFlight && (
                    <p className={cn('text-[11px] text-muted-foreground mt-0.5', captionIndent)}>
                      {t('pipelines.detail.tables.waitingTurnCaption')}
                    </p>
                  )}
                  {r.status === 'publishing' && (
                    <p className={cn('text-[11px] text-muted-foreground mt-0.5', captionIndent)}>
                      {t('pipelines.detail.tables.publishingCaption')}
                    </p>
                  )}
                  {r.status === 'not_loaded' && (
                    <p className={cn('text-[11px] text-muted-foreground mt-0.5', captionIndent)}>
                      {t('pipelines.detail.tables.notLoadedTitle', {
                        run: latestRun?.run_number ?? '',
                      })}
                    </p>
                  )}
                </li>
              );
            })}
          </ul>
        )}
      </CardContent>
      <RunTablesConfirmDialog
        tables={confirm?.rows ?? null}
        needsRecovery={needsRecovery}
        onCancel={() => setConfirm(null)}
        onConfirm={(runnable) => {
          const fromSelection = confirm?.fromSelection ?? false;
          setConfirm(null);
          void runTables(runnable, fromSelection);
        }}
      />
    </Card>
  );
}
