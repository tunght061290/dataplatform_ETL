import { Fragment, useEffect, useMemo, useRef, useState } from 'react';
import { Link, useLocation, useNavigate, useSearchParams } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import { toast } from 'sonner';
import {
  Activity,
  AlertTriangle,
  ChevronsDownUp,
  ChevronsUpDown,
  CircleDashed,
  FileText,
  Loader2,
  MoreHorizontal,
  Pencil,
  Play,
  Plus,
  Power,
  PowerOff,
  RefreshCw,
  SearchX,
  Trash2,
  Workflow,
} from 'lucide-react';
import { cn } from '@/lib/utils';

/**
 * Walk an event-chained pipeline up to the cron that actually starts it.
 *
 * A chained pipeline has no schedule of its own, so the list could only label
 * it "Sự kiện" — which reads as "not scheduled" even though it runs every day.
 * Returns the pipeline holding the cron, or null when the chain is broken or
 * loops back on itself.
 */
function findChainHead<T extends {
  id: string;
  schedule_type: string;
  cron_expression: string | null;
  depends_on_pipeline_id: string | null;
}>(start: T, byId: Map<string, T>): T | null {
  const seen = new Set<string>();
  let current: T | undefined = start;
  while (current && current.schedule_type === 'event') {
    if (seen.has(current.id) || !current.depends_on_pipeline_id) return null;
    seen.add(current.id);
    current = byId.get(current.depends_on_pipeline_id);
  }
  return current && current.schedule_type === 'cron' && current.cron_expression
    ? current
    : null;
}
import { checkCron } from '@/lib/cron';
import { cadenceCode } from '@/lib/pipelineNaming';
import { rememberListPosition, takeLastOpened } from '@/lib/pipelineListReturn';
import { Button } from '@/components/ui/button';
import {
  buildGroups,
  GroupByMenu,
  GroupHeaderRow,
  RESIDUAL_RAIL,
  useGrouping,
  type GroupByOption,
  type GroupTone,
} from '@/components/ui/grouped-table';
import { SearchWithSuggestions } from '@/components/ui/search-with-suggestions';
import { useDebounce } from '@/hooks/useDebounce';
import { Badge } from '@/components/ui/badge';
import { Card, CardContent } from '@/components/ui/card';
import { EmptyState } from '@/components/ui/empty-state';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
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
import { ConfirmDialog } from '@/components/ui/confirm-dialog';
import {
  Tooltip,
  TooltipContent,
  TooltipProvider,
  TooltipTrigger,
} from '@/components/ui/tooltip';
// [D-053 2026-05-14] Edit không còn pause upfront — backend cho update bất kỳ
// status nào, và user phàn nàn rằng đóng wizard giữa chừng vẫn để pipeline ở
// trạng thái inactive (ngoài mong đợi). Wizard giờ mở thẳng; nếu cần ngừng để
// edit run-in-flight thì user tự bấm pause.
import {
  useDeletePipeline,
  usePipelines,
  useRunSnapshot,
  useTriggerPipeline,
  useUpdatePipeline,
} from '@/hooks/usePipelines';
import { useConnections } from '@/hooks/useConnections';
import { rowLinkProps } from '@/lib/rowLink';
import type { Pipeline, PipelineStatus, SyncMode } from '@/types/pipeline';
import SnapshotPipelineDialog from './SnapshotPipelineDialog';
import PipelineWizardV2 from './wizard/v2/PipelineWizardV2';
import RunPill, { isInFlight } from './RunPill';
import { draftCount } from '@/lib/wizardDraft';
import { toastApiError } from '@/lib/apiError';

const ANY = '__any__';

/**
 * How a pipeline actually starts — Airflow calls this the timetable type,
 * Databricks the trigger type. thư mục snapshot runs off its own worker schedule
 * rather than `schedule_type`, so it reads as a kind of its own.
 */
type TriggerKind = 'cron' | 'event' | 'manual' | 'snapshot';

const TRIGGER_FALLBACK: Record<TriggerKind, string> = {
  cron: 'Đặt lịch',
  event: 'Theo chuỗi',
  manual: 'Thủ công',
  snapshot: 'Thư mục snapshot',
};

const TRIGGER_RAIL: Record<TriggerKind, string> = {
  cron: 'bg-primary',
  event: 'bg-violet-500 dark:bg-violet-400',
  manual: 'bg-slate-400 dark:bg-slate-500',
  snapshot: 'bg-teal-500 dark:bg-teal-400',
};

const CADENCE_RAIL: Record<string, string> = {
  'Hàng giờ': 'bg-teal-500 dark:bg-teal-400',
  'Hàng ngày': 'bg-primary',
  'Hàng tuần': 'bg-sky-500 dark:bg-sky-400',
  'Hàng tháng': 'bg-violet-500 dark:bg-violet-400',
};

const CADENCE_LABEL = {
  HOURLY: 'Hàng giờ',
  DAILY: 'Hàng ngày',
  WEEKLY: 'Hàng tuần',
  MONTHLY: 'Hàng tháng',
} as const;

const TRIGGER_ORDER: TriggerKind[] = ['cron', 'manual', 'event', 'snapshot'];

function triggerOf(p: Pipeline): TriggerKind {
  return p.snapshot_config ? 'snapshot' : p.schedule_type;
}

/**
 * Cadence bucket from the cron fields, so operators can see how the load
 * stacks up across the day. Anything that isn't a plain cron reports the way
 * it starts instead — "Theo chuỗi" is a real cadence answer, "—" isn't.
 */
function cadenceOf(p: Pipeline, triggerLabel: (k: TriggerKind) => string): string {
  const kind = triggerOf(p);
  const code = kind === 'cron' ? cadenceCode(p.schedule_type, p.cron_expression) : null;
  return code ? CADENCE_LABEL[code] : triggerLabel(kind);
}

/**
 * Latest-run bucket for the "Trạng thái chạy" grouping, in the order an
 * operator wants to read them. Same split as the backend `run_state` filter:
 * a canceled run was stopped on purpose, so it is not a failure.
 */
const RUN_GROUPS = ['Đang chạy', 'Lỗi', 'Đã hủy', 'Thành công', 'Chưa chạy'] as const;
type RunGroup = (typeof RUN_GROUPS)[number];

const RUN_GROUP_RAIL: Record<RunGroup, string> = {
  'Đang chạy': 'bg-primary',
  'Lỗi': 'bg-rose-500 dark:bg-rose-400',
  'Đã hủy': 'bg-amber-500 dark:bg-amber-400',
  'Thành công': 'bg-teal-500 dark:bg-teal-400',
  'Chưa chạy': 'bg-slate-400 dark:bg-slate-500',
};

function runGroupOf(p: Pipeline): RunGroup {
  const s = p.latest_run_status;
  if (!s) return 'Chưa chạy';
  if (isInFlight(s) || s === 'queued') return 'Đang chạy';
  if (s === 'failed' || s === 'partial_success') return 'Lỗi';
  if (s === 'canceled') return 'Đã hủy';
  return 'Thành công';
}

/**
 * Tables of `p` the search matched, when it matched a table rather than the
 * pipeline name — mirrors the backend search (source, SCHEMA.TABLE, target,
 * a source set's table). The target is what the catalog shows, so it leads.
 */
function matchedTables(p: Pipeline, query: string): string[] {
  const needle = query.trim().toLowerCase();
  if (!needle || p.name.toLowerCase().includes(needle)) return [];
  const out: string[] = [];
  for (const tb of p.tables ?? []) {
    const source =
      tb.source_set?.table ??
      (tb.source_schema ? `${tb.source_schema}.${tb.source_table}` : tb.source_table);
    if (tb.sink_table?.toLowerCase().includes(needle)) out.push(tb.sink_table);
    else if (source?.toLowerCase().includes(needle)) out.push(`${source} → ${tb.sink_table}`);
  }
  return out;
}

// `partial_success` counts as needing attention: it means a wave died and the
// run carried on without it, which is exactly what a roll-up should surface.
function toneOf(p: Pipeline): GroupTone {
  const s = p.latest_run_status;
  if (!s) return 'idle';
  if (s === 'success') return 'ok';
  if (s === 'failed' || s === 'canceled' || s === 'partial_success') return 'bad';
  if (isInFlight(s) || s === 'queued') return 'run';
  return 'idle';
}

function StatusBadge({ status }: { status: PipelineStatus }) {
  const { t } = useTranslation();
  if (status === 'active')
    return (
      <Badge className="bg-success text-white hover:bg-success/90">
        {t('pipelines.statusActive')}
      </Badge>
    );
  if (status === 'inactive')
    return (
      <Badge className="bg-muted text-muted-foreground border border-border">
        {t('pipelines.statusInactive')}
      </Badge>
    );
  return <Badge variant="secondary">{t('pipelines.statusDraft')}</Badge>;
}

// [B1 2026-05-18] KPI tile — mirrors the CDC list strip. Click toggles
// status filter; the tile becomes the single source of status state.
function KpiTile({
  label,
  value,
  active,
  onClick,
  icon: Icon,
  tone,
}: {
  label: string;
  value: number;
  active: boolean;
  onClick: () => void;
  icon: typeof Workflow;
  tone: 'neutral' | 'success' | 'danger' | 'muted' | 'primary';
}) {
  const toneCls = {
    neutral: 'text-foreground',
    success: 'text-success',
    danger: 'text-destructive',
    muted: 'text-muted-foreground',
    primary: 'text-primary',
  }[tone];
  return (
    <button
      type="button"
      onClick={onClick}
      className={cn(
        'flex items-center gap-3 rounded-lg border bg-card px-3 py-2 text-left transition-all hover:shadow-sm',
        active ? 'ring-2 ring-primary border-primary' : 'border-border',
      )}
    >
      <Icon className={cn('h-4 w-4 shrink-0', toneCls)} />
      <div className="min-w-0">
        <div className="text-[10px] uppercase text-muted-foreground tracking-wide">
          {label}
        </div>
        <div className={cn('text-xl font-semibold tabular leading-tight', toneCls)}>
          {value}
        </div>
      </div>
    </button>
  );
}


export default function IngestionList() {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const location = useLocation();
  // Filters, search and page live in the URL, so leaving for a pipeline and
  // coming back (or sharing the link) lands on the same list — NN/g: users
  // expect to return to the page they were on in a paginated list.
  const [searchParams, setSearchParams] = useSearchParams();
  const search = searchParams.get('q') ?? '';
  const statusFilter = searchParams.get('status') ?? ANY;
  const syncModeFilter = searchParams.get('mode') ?? ANY;
  // `?connection_id=` is what the Connections page links with ("Used by N
  // pipelines"); accept it as an alias of `?conn=` so that link filters.
  const sourceConnFilter = searchParams.get('conn') ?? searchParams.get('connection_id') ?? ANY;
  const runFilter = searchParams.get('run') ?? ANY;
  const page = Math.max(1, Number(searchParams.get('page')) || 1);
  // "Cách chạy" facet — the axis Airflow exposes as timetable type and
  // Databricks as trigger type. Multi-select, OR within the set.
  const triggerParam = searchParams.get('trigger') ?? '';
  const triggerFilter = useMemo(
    () =>
      new Set(
        triggerParam
          .split(',')
          .filter((k): k is TriggerKind => (TRIGGER_ORDER as string[]).includes(k)),
      ),
    [triggerParam],
  );
  /** Merge into the query string; empty / ANY removes the key. Any filter
   * change goes back to page 1 unless the patch sets a page itself. */
  const patchParams = (patch: Record<string, string | null>) => {
    setSearchParams(
      (previous) => {
        const next = new URLSearchParams(previous);
        if (!('page' in patch)) next.delete('page');
        // The alias must not outlive an explicit choice in the filter.
        if ('conn' in patch) next.delete('connection_id');
        for (const [key, value] of Object.entries(patch)) {
          if (value === null || value === '' || value === ANY) next.delete(key);
          else next.set(key, value);
        }
        return next;
      },
      { replace: true },
    );
  };
  const setPage = (n: number) => patchParams({ page: n > 1 ? String(n) : null });
  // Source connection dropdown — chỉ source role, fetch 1 trang lớn (100) đủ
  // cho deployment doanh nghiệp vừa. Nếu >100 connections thì phải đổi sang
  // typeahead search; defer cho Phase 4.
  const connsQ = useConnections({ role: 'source', page_size: 100 });
  const [wizardV2Open, setWizardV2Open] = useState(false);
  const [snapshotCreateOpen, setSnapshotCreateOpen] = useState(false);
  const hasSnapshotSource = (connsQ.data?.items ?? []).some((c) => c.db_type === 'snapshot_folder');
  const [confirmDelete, setConfirmDelete] = useState<Pipeline | null>(null);
  // 2026-05-21 — styled run confirm (replaces window.confirm).
  const [confirmRun, setConfirmRun] = useState<Pipeline | null>(null);
  const [preparingPipelineId, setPreparingPipelineId] = useState<string | null>(null);
  // Edit wizard target. Setting it opens the wizard in edit mode; setting it
  // null both closes the wizard and clears the pipelineId prop next render.
  const [editTarget, setEditTarget] = useState<Pipeline | null>(null);

  // [K-7 2026-05-16] Resume draft via `/pipelines?resumeDraft={id}`. The
  // WizardDraftsPage navigates here with that query string; we pop it open
  // pre-hydrated, then strip the param so a back-navigation doesn't reopen
  // the wizard a second time.
  // [F2 2026-05-18] Also handle `?new=1` so Command Palette / external links
  // (`/pipelines/new` doesn't exist as a route) can open the wizard cleanly.
  const resumeDraftId = searchParams.get('resumeDraft');
  const newFlag = searchParams.get('new');
  const [activeDraftId, setActiveDraftId] = useState<string | null>(null);
  useEffect(() => {
    if (resumeDraftId) {
      setActiveDraftId(resumeDraftId);
      setWizardV2Open(true);
      const next = new URLSearchParams(searchParams);
      next.delete('resumeDraft');
      next.set('tab', 'batch');
      setSearchParams(next, { replace: true });
    } else if (newFlag === '1') {
      setActiveDraftId(null);
      setWizardV2Open(true);
      const next = new URLSearchParams(searchParams);
      next.delete('new');
      next.set('tab', 'batch');
      setSearchParams(next, { replace: true });
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [resumeDraftId, newFlag]);

  // Reactive draft count for the "Nháp" button badge. Re-read on mount and
  // when the wizard dialog closes (a successful deploy clears one draft;
  // an abandoned session may have added one).
  const [draftsTotal, setDraftsTotal] = useState(() => draftCount());
  useEffect(() => {
    if (!wizardV2Open) setDraftsTotal(draftCount());
  }, [wizardV2Open]);

  const triggerLabel = (k: TriggerKind) =>
    t(`pipelines.trigger.${k}`, TRIGGER_FALLBACK[k]);

  const connNameById = useMemo(
    () => new Map((connsQ.data?.items ?? []).map((c) => [c.id, c.name])),
    [connsQ.data],
  );

  const groupOptions = useMemo<GroupByOption<Pipeline>[]>(
    () => [
      {
        id: 'none',
        label: t('grouping.none', 'Không nhóm'),
        hint: t('grouping.noneHint', 'Bảng phẳng'),
      },
      {
        id: 'source',
        label: t('grouping.batch.source', 'Nguồn kết nối'),
        hint: t('grouping.batch.sourceHint', 'Gom theo hệ thống nguồn'),
        keyOf: (p) =>
          connNameById.get(p.source_connection_id) ??
          t('grouping.unknownSource', 'Nguồn khác'),
      },
      {
        id: 'trigger',
        label: t('grouping.batch.trigger', 'Cách chạy'),
        hint: t('grouping.batch.triggerHint', 'Đặt lịch · Thủ công · Theo chuỗi'),
        keyOf: (p) => triggerLabel(triggerOf(p)),
        colorOf: (p) => TRIGGER_RAIL[triggerOf(p)],
      },
      {
        id: 'cadence',
        label: t('grouping.batch.cadence', 'Tần suất'),
        hint: t('grouping.batch.cadenceHint', 'Hàng giờ · ngày · tuần · tháng'),
        keyOf: (p) => cadenceOf(p, triggerLabel),
        colorOf: (p) => CADENCE_RAIL[cadenceOf(p, triggerLabel)] ?? RESIDUAL_RAIL,
      },
      {
        // Fivetran groups its connection list by status the same way. Rows
        // move only when the operator picks this axis — never on their own,
        // since the list repolls every 5s and ▶ sits in the first column.
        id: 'run',
        label: t('grouping.batch.run', 'Trạng thái chạy'),
        hint: t('grouping.batch.runHint', 'Đang chạy · Lỗi · Thành công · Chưa chạy'),
        keyOf: (p) => runGroupOf(p),
        colorOf: (p) => RUN_GROUP_RAIL[runGroupOf(p)],
        rank: (key) => RUN_GROUPS.indexOf(key as RunGroup),
      },
    ],
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [t, connNameById],
  );

  // Grouped by source by default (dbt: source system is the grouping that
  // works for most teams; Fivetran groups by source too). The storage key was
  // bumped on 22/10/2026 so the new default reaches people who had the flat
  // list saved; anyone can still pick "Không nhóm".
  const grouping = useGrouping('pipelines_batch_groupby_v2', groupOptions, 'source');
  const isGrouped = !!grouping.option?.keyOf;
  // The trigger facet filters client-side; on a 20-row page it reported "no
  // results" while page 2 had matches. Load one big page when it is on.
  const fetchAll = isGrouped || triggerFilter.size > 0;
  // Debounced: every keystroke used to fire a list request.
  const debouncedSearch = useDebounce(search, 300);

  // Grouping across a paginated slice would lie — a group's count and its
  // health roll-up would describe page 1 only. Pull the whole set instead and
  // drop pagination while a grouping is on.
  const { data, isLoading, isFetching, refetch } = usePipelines(
    {
      page: fetchAll ? 1 : page,
      page_size: fetchAll ? 200 : 20,
      status: statusFilter !== ANY ? (statusFilter as PipelineStatus) : undefined,
      search: debouncedSearch || undefined,
      sync_mode:
        syncModeFilter !== ANY ? (syncModeFilter as SyncMode) : undefined,
      source_connection_id:
        sourceConnFilter !== ANY ? sourceConnFilter : undefined,
      run_state: runFilter !== ANY ? (runFilter as 'running' | 'failed') : undefined,
    },
    { refetchIntervalMs: 5000 }, // [D-031] poll 5s để pick up latest_run_status
  );

  // Chain lookup for the schedule column. Scoped to the current page, so a
  // chain whose head sits on another page falls back to the plain label
  // rather than showing a wrong time.
  const pipelineById = useMemo(
    () => new Map((data?.items ?? []).map((p) => [p.id, p])),
    [data?.items],
  );

  // [B1] KPI counts — 4 parallel page_size=1 fetches (just totals). React
  // Query caches each independently. Click a tile = toggle status filter.
  const totalQ = usePipelines({ page_size: 1 });
  const activeQ = usePipelines({ page_size: 1, status: 'active' });
  const inactiveQ = usePipelines({ page_size: 1, status: 'inactive' });
  const draftQ = usePipelines({ page_size: 1, status: 'draft' });
  // Run-state tiles change by the minute, so they poll with the list.
  const runningQ = usePipelines({ page_size: 1, run_state: 'running' }, { refetchIntervalMs: 5000 });
  const failedQ = usePipelines({ page_size: 1, run_state: 'failed' }, { refetchIntervalMs: 5000 });

  // One tile is selected at a time: a status tile and a run-state tile are
  // different axes, and two lit tiles would read as "either".
  const setStatus = (s: string) => patchParams({ status: s, run: null });
  const setRunState = (s: string) => patchParams({ run: s, status: null });

  // Opening a pipeline remembers where the list was, so the detail page's
  // back button (and the list itself) can bring the operator back to it.
  const openPipeline = (p: Pipeline) => {
    rememberListPosition(p.id, `${location.pathname}${location.search}`);
    navigate(`/pipelines/${p.id}`);
  };

  const triggerMu = useTriggerPipeline();
  const runSnapshotMu = useRunSnapshot();
  const updateMu = useUpdatePipeline();
  const deleteMu = useDeletePipeline();

  const onTrigger = async (p: Pipeline) => {
    // thư mục snapshot goes through the same confirmation as a batch run (it
    // started on a single click before).
    if (p.snapshot_config) {
      setConfirmRun(p);
      return;
    }
    if (p.status !== 'active') {
      toast.error(t('pipelines.errMustBeActive'));
      return;
    }
    if (isInFlight(p.latest_run_status)) {
      toast.error(t('pipelines.runInFlight'));
      return;
    }
    setConfirmRun(p);
  };

  const doTrigger = async (p: Pipeline) => {
    if (p.snapshot_config) {
      try {
        const result = await runSnapshotMu.mutateAsync({ pipelineId: p.id });
        toast.success('Đã xếp lịch đồng bộ thư mục snapshot', { description: result.message });
      } catch (error: unknown) {
        toastApiError(error, 'Không thể bắt đầu đồng bộ thư mục snapshot');
      }
      return;
    }
    setPreparingPipelineId(p.id);
    try {
      const res = await triggerMu.mutateAsync({ id: p.id });
      toast.success(t('pipelines.triggered', { runId: res.run_id.slice(0, 8) }));
      // Sau khi trigger thành công, điều hướng vào Detail để operator xem
      // tiến độ run ngay (LiveRunPanel + MetricCards) thay vì phải tự click.
      openPipeline(p);
    } catch (e: unknown) {
      toastApiError(e, t('pipelines.triggerFailed', 'Chạy pipeline thất bại'));
    } finally {
      setPreparingPipelineId(null);
    }
  };

  const onToggleStatus = async (p: Pipeline) => {
    const next: PipelineStatus = p.status === 'active' ? 'inactive' : 'active';
    try {
      await updateMu.mutateAsync({ id: p.id, payload: { status: next } });
      toast.success(t('pipelines.statusUpdated'));
    } catch (e: unknown) {
      toastApiError(e, t('pipelines.toggleStatusFailed', 'Đổi trạng thái pipeline thất bại'));
    }
  };

  // [2026-05-28] Edit guard — backend rejects codegen-sensitive changes when
  // pipeline.status === 'active' (see _SAFE_WHEN_ACTIVE in pipeline_service.py).
  // Pattern B (Approach B research): force-pause-before-edit > silent auto-pause
  // (banking audit trail). Gate purely on .status field, NOT on in-flight runs
  // (newly-created pipelines never-run-but-active should ALSO trip this).
  const [pausePromptFor, setPausePromptFor] = useState<Pipeline | null>(null);
  const [resumePromptFor, setResumePromptFor] = useState<Pipeline | null>(null);
  const [pausingForEdit, setPausingForEdit] = useState(false);

  const onEditClick = (p: Pipeline) => {
    if (p.snapshot_config) {
      openPipeline(p);
      return;
    }
    if (p.status === 'active') {
      setPausePromptFor(p);
      return;
    }
    setEditTarget(p);
  };

  const confirmPauseAndEdit = async () => {
    const p = pausePromptFor;
    if (!p) return;
    setPausingForEdit(true);
    try {
      await updateMu.mutateAsync({ id: p.id, payload: { status: 'inactive' } });
      // Remember the pipeline so post-save we can offer Resume.
      setEditTarget({ ...p, status: 'inactive' });
      setPausePromptFor(null);
    } catch (e: unknown) {
      toastApiError(e, t('pipelines.pauseFailed', 'Tạm dừng pipeline thất bại'));
    } finally {
      setPausingForEdit(false);
    }
  };

  const onEditSaveSuccess = () => {
    // The pipeline we just edited was paused-for-edit if pausePromptFor was
    // the entry point. editTarget still holds the row reference; reuse it.
    if (editTarget) setResumePromptFor(editTarget);
  };

  const confirmResume = async () => {
    const p = resumePromptFor;
    if (!p) return;
    try {
      await updateMu.mutateAsync({ id: p.id, payload: { status: 'active' } });
      toast.success(t('pipelines.resumed', 'Pipeline đã chạy lại'));
    } catch (e: unknown) {
      toastApiError(e, t('pipelines.resumeFailed', 'Resume pipeline thất bại'));
    } finally {
      setResumePromptFor(null);
    }
  };

  const onDelete = async () => {
    if (!confirmDelete) return;
    try {
      await deleteMu.mutateAsync(confirmDelete.id);
      toast.success(t('pipelines.deleted'));
      setConfirmDelete(null);
    } catch (e: unknown) {
      toastApiError(e, t('pipelines.deleteFailed', 'Xóa pipeline thất bại'));
    }
  };

  // `schedule_type` isn't a backend list filter, so this facet narrows the
  // fetched page client-side. Harmless at this scale and it keeps the chips
  // instant.
  const visibleItems = useMemo(() => {
    const items = data?.items ?? [];
    if (triggerFilter.size === 0) return items;
    return items.filter((p) => triggerFilter.has(triggerOf(p)));
  }, [data?.items, triggerFilter]);

  const groups = useMemo(
    () => buildGroups(visibleItems, grouping.option),
    [visibleItems, grouping.option],
  );

  // Back from a pipeline: put its row in view and flash it, or — when its
  // group is folded away — the group's header. Once per visit, after the
  // first data (from cache when the operator comes straight back).
  const [flashId, setFlashId] = useState<string | null>(null);
  const restoredRef = useRef(false);
  useEffect(() => {
    if (restoredRef.current || isLoading || !data) return;
    restoredRef.current = true;
    const id = takeLastOpened();
    if (!id || !visibleItems.some((p) => p.id === id)) return;
    const groupKey = groups.find((g) => g.items.some((p) => p.id === id))?.key;
    requestAnimationFrame(() => {
      const row = document.querySelector(`[data-pipeline-id="${id}"]`);
      const target =
        row ??
        (groupKey ? document.querySelector(`[data-group-key="${CSS.escape(groupKey)}"]`) : null);
      target?.scrollIntoView({ block: 'center' });
      if (row) {
        setFlashId(id);
        window.setTimeout(() => setFlashId(null), 2500);
      }
    });
  }, [isLoading, data, visibleItems, groups]);

  const toggleTrigger = (k: TriggerKind) => {
    const next = new Set(triggerFilter);
    if (next.has(k)) next.delete(k);
    else next.add(k);
    patchParams({ trigger: TRIGGER_ORDER.filter((x) => next.has(x)).join(',') });
  };

  const anyFilter =
    search !== '' ||
    statusFilter !== ANY ||
    syncModeFilter !== ANY ||
    sourceConnFilter !== ANY ||
    runFilter !== ANY ||
    triggerFilter.size > 0;

  const clearFilters = () =>
    patchParams({ q: null, status: null, mode: null, conn: null, run: null, trigger: null });

  const allCollapsed = groups.length > 0 && groups.every((g) => grouping.collapsed.has(g.key));

  const renderRow = (p: Pipeline) => {
    const tableLabel = p.snapshot_config
      ? `${p.snapshot_config.source_code} · 2 snapshot/ngày`
      : p.tables.length > 1
        ? t('pipelines.tablesCount', { count: p.tables.length })
        : (p.source_table ?? '');
    // 2026-05-26: humanize cron via cronstrue (vi locale). Raw
    // expression kept in tooltip so ops can still copy/verify.
    const isCron = p.schedule_type === 'cron' && !!p.cron_expression;
    const cronHuman = isCron ? checkCron(p.cron_expression) : null;
    // A chained pipeline runs on its own, but the column used to
    // say only "Sự kiện" — indistinguishable from having no
    // schedule at all. Follow the chain to the cron at its head so
    // the row states when it actually runs, and name the upstream.
    const chainHead = !isCron ? findChainHead(p, pipelineById) : null;
    const chainHuman = chainHead?.cron_expression
      ? checkCron(chainHead.cron_expression)
      : null;
    const upstream = p.depends_on_pipeline_id
      ? pipelineById.get(p.depends_on_pipeline_id)
      : undefined;
    const scheduleLabel = isCron
      ? (cronHuman?.description ?? p.cron_expression!)
      : p.snapshot_config
        ? (p.snapshot_config.expected_windows?.length
            ? p.snapshot_config.expected_windows.join(' / ')
            : t('pipelines.snapshotSchedule', 'Lịch chụp định kỳ'))
        : chainHuman?.description
          ? t('pipelines.scheduleChained', '{{when}} · theo chuỗi', {
              when: chainHuman.description,
            })
          : t(`pipelines.scheduleType.${p.schedule_type}`);
    const scheduleTooltip = isCron
      ? (p.cron_expression ?? undefined)
      : upstream
        ? t('pipelines.scheduleAfter', 'Chạy sau: {{name}}', {
            name: upstream.name,
          })
        : undefined;
    const tableHits = matchedTables(p, search);
    return (
      <TableRow
        key={p.id}
        data-pipeline-id={p.id}
        className={cn(
          'group cursor-pointer transition-colors duration-700 hover:bg-muted/30 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring',
          flashId === p.id && 'bg-primary/10',
        )}
        {...rowLinkProps(`/pipelines/${p.id}`, () => openPipeline(p))}
      >
        <TableCell
          className="whitespace-nowrap"
          onClick={(e) => e.stopPropagation()}
        >
          {/* 2026-05-18: always-visible actions (was hover-reveal).
              2026-05-21: hoisted to first column per UX request. */}
          <div className="inline-flex items-center gap-0.5">
            <Button
              size="icon"
              variant="ghost"
              className="h-8 w-8"
              onClick={() => void onTrigger(p)}
              // Lock THIS row only — one pending run used to grey out the
              // Run button of every pipeline in the list.
              disabled={
                preparingPipelineId === p.id ||
                (triggerMu.isPending && triggerMu.variables?.id === p.id) ||
                (runSnapshotMu.isPending && runSnapshotMu.variables?.pipelineId === p.id) ||
                p.status !== 'active' ||
                (!p.snapshot_config && isInFlight(p.latest_run_status))
              }
              title={
                preparingPipelineId === p.id
                  ? 'Đang kiểm tra và chuẩn bị run…'
                  : p.snapshot_config
                    ? 'Đồng bộ folder mới nhất từ nguồn SSH'
                    : t('pipelines.run')
              } aria-label={
                preparingPipelineId === p.id
                  ? 'Đang kiểm tra và chuẩn bị run…'
                  : p.snapshot_config
                    ? 'Đồng bộ folder mới nhất từ nguồn SSH'
                    : t('pipelines.run')
              }
            >
              {preparingPipelineId === p.id ? (
                <Loader2 className="h-4 w-4 animate-spin" />
              ) : (
                <Play className="h-4 w-4" />
              )}
            </Button>
            <DropdownMenu>
              <DropdownMenuTrigger asChild>
                <Button variant="ghost" size="icon" className="h-8 w-8" aria-label={t('common.moreActions', 'Thao tác khác')}>
                  <MoreHorizontal className="h-4 w-4" />
                </Button>
              </DropdownMenuTrigger>
              <DropdownMenuContent align="end">
                <DropdownMenuItem onClick={() => onEditClick(p)}>
                  <Pencil className="mr-2 h-4 w-4" />
                  {p.snapshot_config
                    ? 'Xem đồng bộ thư mục snapshot'
                    : t('common.edit')}
                </DropdownMenuItem>
                <DropdownMenuItem
                  onClick={() => onToggleStatus(p)}
                  disabled={p.status === 'draft'}
                >
                  {p.status === 'active' ? (
                    <>
                      <PowerOff className="mr-2 h-4 w-4" />
                      {t('pipelines.pause')}
                    </>
                  ) : (
                    <>
                      <Power className="mr-2 h-4 w-4" />
                      {t('pipelines.activate')}
                    </>
                  )}
                </DropdownMenuItem>
                <DropdownMenuSeparator />
                <DropdownMenuItem
                  onClick={() => setConfirmDelete(p)}
                  className="text-destructive focus:text-destructive"
                >
                  <Trash2 className="mr-2 h-4 w-4" />
                  {t('common.delete')}
                </DropdownMenuItem>
              </DropdownMenuContent>
            </DropdownMenu>
          </div>
        </TableCell>
        <TableCell>
          <div className="font-medium">{p.name}</div>
          <div className="text-xs text-muted-foreground">
            {tableLabel}
            {' · '}
            {t(`pipelines.syncMode.${p.sync_mode}`)}
            {p.description && ` · ${p.description}`}
          </div>
          {/* The search hit a table, not the name — say which one, or the
              row looks like a false match. */}
          {tableHits.length > 0 && (
            <div className="mt-0.5 text-xs text-primary" title={tableHits.join('\n')}>
              {t('pipelines.matchedTables', 'Khớp bảng: {{tables}}', {
                tables:
                  tableHits.slice(0, 2).join(', ') +
                  (tableHits.length > 2 ? ` +${tableHits.length - 2}` : ''),
              })}
            </div>
          )}
        </TableCell>
        <TableCell>
          <div className="flex flex-wrap items-center gap-1.5">
            {p.snapshot_config ? (
              <>
                <Badge
                  variant="outline"
                  className="border-teal-400/60 text-teal-700 dark:text-teal-300"
                >
                  SNAPSHOT SSH
                </Badge>
                <StatusBadge status={p.status} />
              </>
            ) : (
              <StatusBadge status={p.status} />
            )}
            {p.latest_run_status && (
              <RunPill
                status={p.latest_run_status}
                startedAt={p.latest_run_started_at}
              />
            )}
          </div>
        </TableCell>
        <TableCell
          className="text-sm whitespace-nowrap"
          title={scheduleTooltip}
        >
          {scheduleLabel}
        </TableCell>
      </TableRow>
    );
  };

  return (
    <div className="space-y-3">
      {/* [B1 2026-05-18] KPI tile strip — replaces standalone status dropdown. */}
      <div className="grid grid-cols-2 gap-2 sm:grid-cols-3 lg:grid-cols-6">
        <KpiTile
          label={t('pipelines.kpi.total', 'Tổng')}
          value={totalQ.data?.total ?? 0}
          active={statusFilter === ANY && runFilter === ANY}
          onClick={() => setStatus(ANY)}
          icon={Workflow}
          tone="neutral"
        />
        <KpiTile
          label={t('pipelines.statusActive')}
          value={activeQ.data?.total ?? 0}
          active={statusFilter === 'active'}
          onClick={() => setStatus('active')}
          icon={Activity}
          tone="success"
        />
        <KpiTile
          label={t('pipelines.statusInactive')}
          value={inactiveQ.data?.total ?? 0}
          active={statusFilter === 'inactive'}
          onClick={() => setStatus('inactive')}
          icon={PowerOff}
          tone="muted"
        />
        <KpiTile
          label={t('pipelines.statusDraft')}
          value={draftQ.data?.total ?? 0}
          active={statusFilter === 'draft'}
          onClick={() => setStatus('draft')}
          icon={CircleDashed}
          tone="muted"
        />
        {/* Running / failed as filters, not as a sort: Airflow links to
            "Running Dags" the same way instead of reordering the list. */}
        <KpiTile
          label={t('pipelines.kpi.running', 'Đang chạy')}
          value={runningQ.data?.total ?? 0}
          active={runFilter === 'running'}
          onClick={() => setRunState('running')}
          icon={Play}
          tone="primary"
        />
        <KpiTile
          label={t('pipelines.kpi.failed', 'Lỗi lần gần nhất')}
          value={failedQ.data?.total ?? 0}
          active={runFilter === 'failed'}
          onClick={() => setRunState('failed')}
          icon={AlertTriangle}
          tone={(failedQ.data?.total ?? 0) > 0 ? 'danger' : 'muted'}
        />
      </div>

      <div className="flex flex-wrap items-center gap-2">
        <SearchWithSuggestions
          value={search}
          onValueChange={(v) => patchParams({ q: v })}
          placeholder={t('pipelines.searchPlaceholder')}
          storageKey="search_recent_pipelines_batch"
          className="w-72"
        />
        <Select
          value={syncModeFilter}
          onValueChange={(v) => patchParams({ mode: v })}
        >
          <SelectTrigger className="w-44">
            <SelectValue placeholder={t('pipelines.syncModeAll')} />
          </SelectTrigger>
          <SelectContent>
            <SelectItem value={ANY}>{t('pipelines.syncModeAll')}</SelectItem>
            <SelectItem value="full_load">
              {t('pipelines.syncMode.full_load')}
            </SelectItem>
            <SelectItem value="incremental">
              {t('pipelines.syncMode.incremental')}
            </SelectItem>
          </SelectContent>
        </Select>
        <Select
          value={sourceConnFilter}
          onValueChange={(v) => patchParams({ conn: v })}
        >
          <SelectTrigger className="w-52">
            <SelectValue placeholder={t('pipelines.sourceConnAll')} />
          </SelectTrigger>
          <SelectContent>
            <SelectItem value={ANY}>{t('pipelines.sourceConnAll')}</SelectItem>
            {connsQ.data?.items.map((c) => (
              <SelectItem key={c.id} value={c.id}>
                {c.name}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
        <div className="ml-auto flex items-center gap-2">
          <GroupByMenu
            options={groupOptions}
            value={grouping.groupId}
            onChange={grouping.setGroupId}
          />
          {isGrouped && groups.length > 1 && (
            <Button
              variant="ghost"
              size="sm"
              className="h-9 gap-1.5"
              onClick={() => grouping.setAll(allCollapsed ? [] : groups.map((g) => g.key))}
            >
              {allCollapsed ? (
                <ChevronsUpDown className="h-4 w-4" />
              ) : (
                <ChevronsDownUp className="h-4 w-4" />
              )}
              {allCollapsed
                ? t('grouping.expandAll', 'Mở tất cả')
                : t('grouping.collapseAll', 'Thu gọn tất cả')}
            </Button>
          )}
          {/* A2 (2026-05-21) — visible refresh affordance on top of the
              existing 5s auto-poll. Spinning icon = "fetching now" cue so
              users notice the auto-refresh that was already in place. */}
          <TooltipProvider delayDuration={300}>
            <Tooltip>
              <TooltipTrigger asChild>
                <Button
                  variant="ghost"
                  size="icon"
                  className="h-9 w-9"
                  onClick={() => refetch()}
                  disabled={isFetching}
                  aria-label={t('common.refresh', { defaultValue: 'Refresh' })}
                >
                  <RefreshCw
                    className={cn('h-4 w-4', isFetching && 'animate-spin')}
                  />
                </Button>
              </TooltipTrigger>
              <TooltipContent>
                {t('pipelines.autoRefreshHint', {
                  defaultValue:
                    'Tự cập nhật mỗi 5 giây. Click để làm mới ngay.',
                })}
              </TooltipContent>
            </Tooltip>
          </TooltipProvider>
          {draftsTotal > 0 && (
            <Button asChild variant="outline">
              <Link to="/pipelines/drafts">
                <FileText className="mr-2 h-4 w-4" />
                {t('pipelines.drafts.button', 'Nháp')}
                <Badge variant="secondary" className="ml-2 px-1.5 text-[10px]">
                  {draftsTotal}
                </Badge>
              </Link>
            </Button>
          )}
          {/* thư mục snapshot sources do not go through the table wizard; the
              dedicated dialog was reachable only for editing an existing one,
              so a new snapshot connection had no way to get a pipeline. */}
          {hasSnapshotSource && (
            <Button variant="outline" onClick={() => setSnapshotCreateOpen(true)}>
              <Plus className="mr-2 h-4 w-4" />
              Pipeline snapshot SSH
            </Button>
          )}
          <Button
            data-tour="pipeline-new"
            onClick={() => {
              setActiveDraftId(null);
              setWizardV2Open(true);
            }}
          >
            <Plus className="mr-2 h-4 w-4" />
            {t('pipelines.createNew')}
          </Button>
        </div>
      </div>

      {/* "Cách chạy" chips — the facet Airflow and Databricks both expose.
          Multi-select so "cái nào tự chạy" is one click away. */}
      <div className="flex flex-wrap items-center gap-1.5">
        <span className="mr-0.5 text-[11px] font-semibold uppercase tracking-wide text-muted-foreground">
          {t('pipelines.triggerFilterLabel', 'Cách chạy')}
        </span>
        {TRIGGER_ORDER.map((k) => {
          const on = triggerFilter.has(k);
          return (
            <button
              key={k}
              type="button"
              aria-pressed={on}
              onClick={() => toggleTrigger(k)}
              className={cn(
                'inline-flex items-center gap-1.5 rounded-full border px-2.5 py-0.5 text-xs font-medium transition-colors',
                on
                  ? 'border-primary bg-accent text-accent-foreground'
                  : 'border-border bg-card text-muted-foreground hover:bg-muted/60 hover:text-foreground',
              )}
            >
              <span className={cn('h-1.5 w-1.5 rounded-full', TRIGGER_RAIL[k])} />
              {triggerLabel(k)}
            </button>
          );
        })}
        {triggerFilter.size > 0 && (
          <Button
            variant="ghost"
            size="sm"
            className="h-6 px-2 text-xs text-muted-foreground"
            onClick={() => patchParams({ trigger: null })}
          >
            {t('common.clearFilters')}
          </Button>
        )}
      </div>

      <Card data-tour="pipeline-list">
        <CardContent className="p-0">
          <Table>
            <TableHeader>
              <TableRow>
                {/* 2026-05-21 UX: actions moved to first column to mirror
                    ConnectionsPage and let users scan straight to Run/menu.
                    [2026-05-28] header "Thao tác" để icon-only buttons có
                    label rõ ràng (a11y + scan-ability). */}
                <TableHead className="w-20">
                  {t('common.actions', 'Thao tác')}
                </TableHead>
                <TableHead>{t('pipelines.colName')}</TableHead>
                <TableHead>{t('pipelines.colStatus')}</TableHead>
                <TableHead>{t('pipelines.colSchedule')}</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {isLoading && (
                <TableRow>
                  <TableCell colSpan={4} className="text-center text-muted-foreground">
                    {t('common.loading')}
                  </TableCell>
                </TableRow>
              )}
              {!isLoading && visibleItems.length === 0 && (
                <TableRow>
                  <TableCell colSpan={4} className="p-0">
                    {anyFilter ? (
                      // Filter/search miss — distinct from "no pipelines yet"
                      // so we don't show a misleading "create first" CTA.
                      <EmptyState
                        icon={SearchX}
                        title={t('common.noMatchTitle')}
                        description={t('common.noMatchHint')}
                        action={
                          <Button size="sm" variant="outline" onClick={clearFilters}>
                            {t('common.clearFilters')}
                          </Button>
                        }
                      />
                    ) : (
                      <EmptyState
                        icon={Workflow}
                        title={t('pipelines.empty', 'Chưa có pipeline nào')}
                        description={t(
                          'pipelines.emptyDesc',
                          'Tạo pipeline đầu tiên để ingest dữ liệu từ connection vào lakehouse.',
                        )}
                        action={
                          <Button
                            size="sm"
                            onClick={() => {
                              // [F1 2026-05-18] Was navigate('/pipelines/new')
                              // which is not a route — opens wizard inline.
                              setActiveDraftId(null);
                              setWizardV2Open(true);
                            }}
                          >
                            <Plus className="mr-1 h-3.5 w-3.5" />
                            {t('pipelines.createFirst', 'Tạo pipeline đầu tiên')}
                          </Button>
                        }
                      />
                    )}
                  </TableCell>
                </TableRow>
              )}
              {!isGrouped && visibleItems.map(renderRow)}
              {isGrouped &&
                groups.map((g) => {
                  const expanded = !grouping.collapsed.has(g.key);
                  return (
                    <Fragment key={g.key}>
                      <GroupHeaderRow
                        colSpan={4}
                        name={g.key}
                        count={g.items.length}
                        color={g.color}
                        expanded={expanded}
                        onToggle={() => grouping.toggle(g.key)}
                        tones={g.items.map(toneOf)}
                      />
                      {expanded && g.items.map(renderRow)}
                    </Fragment>
                  );
                })}
            </TableBody>
          </Table>
        </CardContent>
      </Card>

      {!fetchAll && data && data.pages > 1 && (
        <div className="flex items-center justify-end gap-2 text-sm">
          <Button variant="outline" size="sm" disabled={page <= 1} onClick={() => setPage(page - 1)}>
            {t('common.back')}
          </Button>
          <span className="text-muted-foreground">{page} / {data.pages}</span>
          <Button variant="outline" size="sm" disabled={page >= data.pages} onClick={() => setPage(page + 1)}>
            {t('common.next')}
          </Button>
        </div>
      )}

      <SnapshotPipelineDialog
        open={snapshotCreateOpen}
        onOpenChange={setSnapshotCreateOpen}
        onCreated={(id) => navigate(`/pipelines/${id}`)}
      />

      <PipelineWizardV2
        open={wizardV2Open}
        onOpenChange={(o) => {
          setWizardV2Open(o);
          if (!o) setActiveDraftId(null);
        }}
        draftId={activeDraftId ?? undefined}
      />

      <PipelineWizardV2
        open={!!editTarget}
        onOpenChange={(o) => !o && setEditTarget(null)}
        mode="edit"
        pipelineId={editTarget?.id}
        onSaveSuccess={onEditSaveSuccess}
      />

      {/* [2026-05-28] Pause-before-edit guard. Triggered when user clicks Edit
          on an active pipeline. Single-purpose modal — no metadata-only path
          (defer; most edits touch tables/sink anyway). */}
      <ConfirmDialog
        open={!!pausePromptFor}
        onOpenChange={(o) => !o && !pausingForEdit && setPausePromptFor(null)}
        title={t('pipelines.pauseForEditTitle', 'Pipeline đang chạy')}
        description={t(
          'pipelines.pauseForEditDesc',
          'Pipeline "{{name}}" đang Active. Để sửa cấu hình bảng/sink/sync cần tạm dừng trước. Sau khi lưu xong, bạn có thể chạy lại ngay.',
          { name: pausePromptFor?.name ?? '' },
        )}
        confirmLabel={t('pipelines.pauseAndEdit', 'Tạm dừng & sửa')}
        cancelLabel={t('common.cancel', 'Hủy')}
        onConfirm={confirmPauseAndEdit}
      />

      {/* Resume-after-save modal. Default = Resume (an toàn cho banking: user
          paused → edited → most likely wants to bring it back online). */}
      <ConfirmDialog
        open={!!resumePromptFor}
        onOpenChange={(o) => !o && setResumePromptFor(null)}
        title={t('pipelines.resumePromptTitle', 'Chạy lại pipeline?')}
        description={t(
          'pipelines.resumePromptDesc',
          'Pipeline "{{name}}" đang Inactive sau khi lưu. Chạy lại ngay hay để inactive để bạn verify thủ công?',
          { name: resumePromptFor?.name ?? '' },
        )}
        confirmLabel={t('pipelines.resumeNow', 'Chạy lại ngay')}
        cancelLabel={t('pipelines.keepPaused', 'Để inactive')}
        onConfirm={confirmResume}
      />

      {/* 2026-05-21 — styled run confirm (replaces window.confirm). */}
      <ConfirmDialog
        open={!!confirmRun}
        onOpenChange={(o) => !o && setConfirmRun(null)}
        title={
          confirmRun ? t('common.confirmRun', { name: confirmRun.name }) : ''
        }
        confirmLabel={t('pipelines.run')}
        onConfirm={async () => {
          if (confirmRun) await doTrigger(confirmRun);
        }}
      />

      <AlertDialog open={!!confirmDelete} onOpenChange={(o) => !o && setConfirmDelete(null)}>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>{t('pipelines.confirmDeleteTitle')}</AlertDialogTitle>
            <AlertDialogDescription>
              {t('pipelines.confirmDeleteDesc', { name: confirmDelete?.name })}
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>{t('common.cancel')}</AlertDialogCancel>
            <AlertDialogAction
              onClick={(e) => {
                e.preventDefault();
                void onDelete();
              }}
              disabled={deleteMu.isPending}
            >
              {deleteMu.isPending && <Loader2 className="mr-2 h-4 w-4 animate-spin" />}
              {t('common.delete')}
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </div>
  );
}
