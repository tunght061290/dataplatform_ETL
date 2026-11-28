import { useEffect, useMemo, useState } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import GuidanceLightbulb from '@/guidance/GuidanceLightbulb';
import { toast } from 'sonner';
import { toastApiError } from '@/lib/apiError';
import { rowActionProps } from '@/lib/rowLink';
import { AlertTriangle, CheckCircle2, CircleDashed, Filter, Plus, Trash2, Workflow, XCircle, Zap, Loader2 } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { Badge } from '@/components/ui/badge';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { CopyButton } from '@/components/ui/copy-button';
import { EmptyState } from '@/components/ui/empty-state';
import { SearchWithSuggestions } from '@/components/ui/search-with-suggestions';
import { useDebounce } from '@/hooks/useDebounce';
import { useFmtRelative } from '@/hooks/useFmtRelative';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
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
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { cn } from '@/lib/utils';
import {
  useConnections,
  useDeleteConnection,
  useTestConnectionById,
} from '@/hooks/useConnections';
import { DB_TYPES } from '@/types/connection';
import type { Connection, DbType, TestStatus } from '@/types/connection';
import { Plug } from 'lucide-react';
import ConnectionFormDialog from './ConnectionFormDialog';

const ANY = '__any__';
const PAGE_SIZE = 20;
// Fetch all in one go and filter client-side — keeps KPI strip, status
// segmented filter and the table in lockstep with a single source of truth.
// Bank-scale deployments rarely exceed 100 connections; 200 is the backend
// page_size ceiling and a comfortable headroom for the typical install.
const FETCH_LIMIT = 200;

type StatusFilter = TestStatus | typeof ANY;

// [P1-10 2026-05-19] Last-test relative-time formatter delegated to the
// shared `useFmtRelative` hook (lives in @/hooks/useFmtRelative) — same
// i18n keys as DashboardPage so VN/EN suffixes stay consistent across the app.

function StatusBadge({ status, latencyMs }: { status: TestStatus; latencyMs?: number | null }) {
  const { t } = useTranslation();
  if (status === 'success')
    return (
      <Badge className="bg-success text-white hover:bg-success/90 tabular">
        {t('connections.statusSuccess')}
        {latencyMs != null && ` · ${latencyMs}ms`}
      </Badge>
    );
  if (status === 'failed')
    return <Badge variant="destructive">{t('connections.statusFailed')}</Badge>;
  return <Badge variant="outline">{t('connections.statusUntested')}</Badge>;
}

// Per-DB visual identity — small 2-letter chip + tint color. Keeps the table
// scannable without pulling in brand SVGs / extra deps.
const DB_CHIP: Record<DbType, { label: string; cls: string }> = {
  mysql: { label: 'MY', cls: 'bg-blue-500/15 text-blue-600 dark:text-blue-400' },
  postgresql: { label: 'PG', cls: 'bg-indigo-500/15 text-indigo-600 dark:text-indigo-400' },
  starrocks: { label: 'SR', cls: 'bg-rose-500/15 text-rose-600 dark:text-rose-400' },
  singlestore: { label: 'S2', cls: 'bg-fuchsia-500/15 text-fuchsia-600 dark:text-fuchsia-400' },
  sqlserver: { label: 'MS', cls: 'bg-cyan-500/15 text-cyan-700 dark:text-cyan-400' },
  oracle: { label: 'OR', cls: 'bg-red-500/15 text-red-600 dark:text-red-400' },
  mongodb: { label: 'MG', cls: 'bg-emerald-500/15 text-emerald-600 dark:text-emerald-400' },
  s3: { label: 'S3', cls: 'bg-orange-500/15 text-orange-600 dark:text-orange-400' },
  rest_api: { label: 'AP', cls: 'bg-purple-500/15 text-purple-600 dark:text-purple-400' },
  file: { label: 'FI', cls: 'bg-slate-500/15 text-slate-700 dark:text-slate-300' },
  snapshot_folder: { label: 'SH', cls: 'bg-teal-500/15 text-teal-700 dark:text-teal-300' },
};

function DbTypeChip({ type }: { type: DbType }) {
  const c = DB_CHIP[type];
  return (
    <span className="inline-flex items-center gap-1.5">
      <span
        className={cn(
          'inline-flex h-5 w-7 items-center justify-center rounded text-[10px] font-bold tracking-tight tabular',
          c.cls,
        )}
      >
        {c.label}
      </span>
      <span className="text-xs">{type === 'snapshot_folder' ? 'Snapshot SSH' : type.toLowerCase()}</span>
    </span>
  );
}

// KPI tile — clickable, highlights when matched by current status filter.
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
  icon: typeof CheckCircle2;
  tone: 'neutral' | 'success' | 'danger' | 'muted';
}) {
  const toneCls = {
    neutral: 'text-foreground',
    success: 'text-success',
    danger: 'text-destructive',
    muted: 'text-muted-foreground',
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

export default function ConnectionsPage() {
  const { t } = useTranslation();
  const fmtRelative = useFmtRelative();
  // 2026-05-18 Search Audit FE-B2+B3: URL-persisted query/filters/page so
  // a deep-linked filter ("show me failed PG connections") survives reload
  // and back-nav from a detail page. Search input is debounced 300ms — fully
  // client-side filter (single fetch of up to 200 items), debounce just keeps
  // the keystroke→render path under control on large lists.
  const [searchParams, setSearchParams] = useSearchParams();
  const urlQ = searchParams.get('q') ?? '';
  const urlDbType = searchParams.get('db_type') ?? ANY;
  const urlRole = searchParams.get('role') ?? ANY;
  const urlStatus = (searchParams.get('status') ?? ANY) as StatusFilter;
  const urlPage = Math.max(1, Number(searchParams.get('page') ?? '1') || 1);
  const [search, setSearch] = useState(urlQ);
  const debouncedSearch = useDebounce(search, 300);

  const setUrlState = (next: {
    q?: string;
    db_type?: string;
    role?: string;
    status?: StatusFilter;
    page?: number;
  }) => {
    const params = new URLSearchParams(searchParams);
    const setOrDel = (k: string, v: string | undefined, sentinel: string) => {
      if (v === undefined) return;
      if (v && v !== sentinel) params.set(k, v);
      else params.delete(k);
    };
    setOrDel('q', next.q, '');
    setOrDel('db_type', next.db_type, ANY);
    setOrDel('role', next.role, ANY);
    setOrDel('status', next.status, ANY);
    if (next.page !== undefined) {
      if (next.page > 1) params.set('page', String(next.page));
      else params.delete('page');
    }
    setSearchParams(params, { replace: true });
  };

  const page = urlPage;
  const dbTypeFilter = urlDbType;
  const roleFilter = urlRole;
  const statusFilter = urlStatus;
  const setPage = (next: number) => setUrlState({ page: next });
  const onSearchChange = (next: string) => {
    setSearch(next);
    setUrlState({ q: next, page: 1 });
  };
  const setDbTypeFilter = (next: string) => setUrlState({ db_type: next, page: 1 });
  const setRoleFilter = (next: string) => setUrlState({ role: next, page: 1 });
  const setStatusFilter = (next: StatusFilter) => setUrlState({ status: next, page: 1 });

  // Single un-filtered fetch — drives both KPI counts and the table. Filters
  // are applied client-side so counts stay accurate when user narrows the view.
  const { data, isLoading } = useConnections({ page: 1, page_size: FETCH_LIMIT });

  const allItems = data?.items ?? [];

  // KPI counts derived from the unfiltered fetch.
  const counts = useMemo(() => {
    const c = { total: allItems.length, success: 0, failed: 0, untested: 0 };
    for (const x of allItems) {
      if (x.last_test_status === 'success') c.success += 1;
      else if (x.last_test_status === 'failed') c.failed += 1;
      else c.untested += 1;
    }
    return c;
  }, [allItems]);

  // Apply all 4 filters client-side, then paginate.
  // [P1-3 2026-05-19] Search now matches slug + db_type + database_name in
  // addition to name+host — users gõ "ke_toan" (slug) hay "my_db" (db) đều ra.
  const filtered = useMemo(() => {
    const q = debouncedSearch.trim().toLowerCase();
    return allItems.filter((c) => {
      if (dbTypeFilter !== ANY && c.db_type !== dbTypeFilter) return false;
      if (roleFilter !== ANY && !c.roles.includes(roleFilter as 'source' | 'sink'))
        return false;
      if (statusFilter !== ANY && c.last_test_status !== statusFilter) return false;
      if (q) {
        const haystack = [
          c.name,
          c.host,
          c.slug,
          c.sink_table_prefix,
          c.db_type,
          c.database_name,
        ]
          .filter(Boolean)
          .map((s) => String(s).toLowerCase());
        if (!haystack.some((h) => h.includes(q))) return false;
      }
      return true;
    });
  }, [allItems, dbTypeFilter, roleFilter, statusFilter, debouncedSearch]);

  // [P1-2 2026-05-19] BE total may exceed FETCH_LIMIT — server-side total is
  // authoritative. Warn user that not all rows are loaded.
  const serverTotal = data?.total ?? 0;
  const isTruncated = serverTotal > allItems.length;

  // [P1-6 2026-05-19] Surface that KPI strip is computed over the WHOLE
  // fetched cohort, not the currently-filtered view — flag visible when any
  // filter is on so user doesn't mis-read "30 healthy" as "30 PG healthy".
  const filterActive =
    dbTypeFilter !== ANY ||
    roleFilter !== ANY ||
    debouncedSearch.trim().length > 0;

  const totalPages = Math.max(1, Math.ceil(filtered.length / PAGE_SIZE));
  const safePage = Math.min(page, totalPages);
  const pageItems = filtered.slice((safePage - 1) * PAGE_SIZE, safePage * PAGE_SIZE);

  const [dialogOpen, setDialogOpen] = useState(false);
  const [editTarget, setEditTarget] = useState<Connection | null>(null);
  const [deleteTarget, setDeleteTarget] = useState<Connection | null>(null);
  const testMut = useTestConnectionById();
  const deleteMut = useDeleteConnection();

  const openCreate = () => {
    setEditTarget(null);
    setDialogOpen(true);
  };

  // [2026-05-31] Mở dialog tạo khi vào với ?new=1 (từ command palette Ctrl+K
  // "Tạo kết nối"). Clear param sau khi mở để F5 không mở lại.
  useEffect(() => {
    if (searchParams.get('new') === '1') {
      setEditTarget(null);
      setDialogOpen(true);
      const next = new URLSearchParams(searchParams);
      next.delete('new');
      setSearchParams(next, { replace: true });
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [searchParams]);

  // Deep-link từ màn HRM tới đúng connection cần bổ sung credential.
  useEffect(() => {
    const editId = searchParams.get('edit');
    if (!editId || !data?.items) return;
    const target = data.items.find((item) => item.id === editId);
    if (!target) return;
    setEditTarget(target);
    setDialogOpen(true);
    const next = new URLSearchParams(searchParams);
    next.delete('edit');
    setSearchParams(next, { replace: true });
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [data?.items, searchParams]);

  const openEdit = (c: Connection) => {
    setEditTarget(c);
    setDialogOpen(true);
  };

  const setStatus = (s: StatusFilter) => setStatusFilter(s);

  const onTest = async (c: Connection) => {
    try {
      const res = await testMut.mutateAsync(c.id);
      if (res.success) {
        toast.success(t('connections.testOk'), {
          description: `${res.server_version ?? ''} · ${res.latency_ms ?? '?'}ms`,
        });
      } else {
        toast.error(t('connections.testFailed'), { description: res.message });
      }
    } catch (e: unknown) {
      toastApiError(e, t('connections.testFailed', 'Test kết nối thất bại'));
    }
  };

  const confirmDelete = async () => {
    if (!deleteTarget) return;
    try {
      await deleteMut.mutateAsync(deleteTarget.id);
      toast.success(t('connections.deleted'));
      setDeleteTarget(null);
    } catch (e: unknown) {
      toastApiError(e, t('connections.deleteFailed', 'Xóa kết nối thất bại'));
    }
  };

  return (
    <div className="space-y-4">
      <div className="flex items-center justify-between">
        <div>
          <div className="flex items-center gap-1.5">
            <h1 className="text-2xl font-semibold">{t('connections.title')}</h1>
            <GuidanceLightbulb />
          </div>
          <p className="text-sm text-muted-foreground">{t('connections.subtitle')}</p>
        </div>
        <Button onClick={openCreate} data-tour="connections-new">
          <Plus className="mr-2 h-4 w-4" />
          {t('connections.create')}
        </Button>
      </div>

      {/* KPI strip — click any tile to apply status filter.
          [P1-6 2026-05-19] When any filter is active, show inline hint that
          KPI numbers reflect ALL connections (not the filtered subset).
          [P1-2 2026-05-19] When server total > fetched, show truncate banner. */}
      <div className="space-y-2">
        <div className="flex items-center justify-between gap-2">
          <span className="text-[11px] uppercase tracking-wide text-muted-foreground">
            {t('connections.kpiSectionLabel', 'Tình trạng kết nối')}
          </span>
          {filterActive && (
            <Badge variant="outline" className="gap-1 text-[10px] font-normal">
              <Filter className="h-3 w-3" />
              {t('connections.kpiAllCohort', 'Số đếm KPI tính trên toàn bộ — bỏ qua filter hiện tại')}
            </Badge>
          )}
        </div>
        <div className="grid grid-cols-2 sm:grid-cols-4 gap-2" data-tour="connections-status">
          <KpiTile
            label={t('connections.kpiTotal')}
            value={counts.total}
            active={statusFilter === ANY}
            onClick={() => setStatus(ANY)}
            icon={Plug}
            tone="neutral"
          />
          <KpiTile
            label={t('connections.kpiHealthy')}
            value={counts.success}
            active={statusFilter === 'success'}
            onClick={() => setStatus('success')}
            icon={CheckCircle2}
            tone="success"
          />
          <KpiTile
            label={t('connections.kpiFailed')}
            value={counts.failed}
            active={statusFilter === 'failed'}
            onClick={() => setStatus('failed')}
            icon={XCircle}
            tone="danger"
          />
          <KpiTile
            label={t('connections.kpiUntested')}
            value={counts.untested}
            active={statusFilter === 'untested'}
            onClick={() => setStatus('untested')}
            icon={CircleDashed}
            tone="muted"
          />
        </div>
        {isTruncated && (
          <div className="flex items-start gap-2 rounded-md border border-warning/40 bg-warning/10 px-3 py-2 text-xs text-warning">
            <AlertTriangle className="h-4 w-4 shrink-0 mt-0.5" />
            <span>
              {t('connections.truncateWarn', {
                shown: allItems.length,
                total: serverTotal,
                defaultValue:
                  'Đang hiển thị {{shown}}/{{total}} kết nối. Hãy dùng tìm kiếm hoặc filter để thu hẹp danh sách.',
              })}
            </span>
          </div>
        )}
      </div>

      <Card>
        <CardHeader className="space-y-3">
          <CardTitle className="text-base">
            {data
              ? t('connections.showingCount', {
                  shown: filtered.length,
                  total: counts.total,
                })
              : t('common.loading')}
          </CardTitle>
          <div className="flex flex-wrap items-center gap-2">
            <SearchWithSuggestions
              value={search}
              onValueChange={onSearchChange}
              placeholder={t('connections.searchPlaceholder')}
              storageKey="search_recent_connections"
              className="max-w-xs"
            />
            <Select
              value={dbTypeFilter}
              onValueChange={(v) => setDbTypeFilter(v)}
            >
              <SelectTrigger className="w-[180px]">
                <SelectValue placeholder={t('connections.dbType')} />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value={ANY}>{t('connections.allTypes')}</SelectItem>
                {DB_TYPES.map((dbt) => (
                  <SelectItem key={dbt} value={dbt}>
                    {dbt}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
            <Select
              value={roleFilter}
              onValueChange={(v) => setRoleFilter(v)}
            >
              <SelectTrigger className="w-[140px]">
                <SelectValue placeholder={t('connections.role')} />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value={ANY}>{t('connections.allRoles')}</SelectItem>
                <SelectItem value="source">source</SelectItem>
                <SelectItem value="sink">sink</SelectItem>
              </SelectContent>
            </Select>
          </div>
        </CardHeader>
        <CardContent>
          <Table>
            <TableHeader>
              {/* 2026-05-21 UX: Actions moved to leftmost column for quicker
                  reach (Fitts) and so the row click → Edit doesn't fight the
                  buttons. Edit button removed — row click is the edit affordance. */}
              <TableRow>
                <TableHead className="w-[88px]">{t('admin.users.actions')}</TableHead>
                <TableHead>{t('connections.name')}</TableHead>
                <TableHead>{t('connections.dbType')}</TableHead>
                <TableHead>{t('connections.host')}</TableHead>
                <TableHead>{t('connections.role')}</TableHead>
                <TableHead>{t('connections.usedBy')}</TableHead>
                <TableHead>{t('connections.status')}</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {isLoading && (
                <TableRow>
                  <TableCell colSpan={7} className="text-center text-muted-foreground py-8">
                    {t('common.loading')}
                  </TableCell>
                </TableRow>
              )}
              {!isLoading && filtered.length === 0 && allItems.length === 0 && (
                <TableRow>
                  <TableCell colSpan={7} className="p-0">
                    <EmptyState
                      icon={Plug}
                      title={t('connections.emptyTitle')}
                      description={t('connections.emptyDesc')}
                      action={
                        <Button size="sm" onClick={openCreate}>
                          <Plus className="mr-1 h-3.5 w-3.5" />
                          {t('connections.createFirst')}
                        </Button>
                      }
                    />
                  </TableCell>
                </TableRow>
              )}
              {!isLoading && filtered.length === 0 && allItems.length > 0 && (
                <TableRow>
                  <TableCell colSpan={7} className="text-center text-muted-foreground py-8">
                    {t('connections.noMatch')}
                  </TableCell>
                </TableRow>
              )}
              {pageItems.map((c) => (
                <TableRow
                  key={c.id}
                  className="group cursor-pointer focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
                  {...rowActionProps(() => openEdit(c))}
                >
                  {/* Actions stay leftmost. Each button stops propagation so
                      the row-click → Edit handler doesn't also fire on Test
                      or Delete. `title` gives the hover hint the user asked
                      for; `aria-label` keeps SR support. */}
                  <TableCell
                    className="w-[88px]"
                    onClick={(e) => e.stopPropagation()}
                  >
                    <div className="flex gap-1">
                      <Button
                        size="icon"
                        variant="ghost"
                        // Only this row's test locks this row's button.
                        disabled={testMut.isPending && testMut.variables === c.id}
                        onClick={(e) => { e.stopPropagation(); onTest(c); }}
                        aria-label={t('connections.test')}
                        title={t('connections.testHint', 'Kiểm tra kết nối')}
                      >
                        <Zap className="h-4 w-4 text-primary" />
                      </Button>
                      <Button
                        size="icon"
                        variant="ghost"
                        onClick={(e) => { e.stopPropagation(); setDeleteTarget(c); }}
                        aria-label={t('common.delete')}
                        title={t('connections.deleteHint', 'Xóa kết nối')}
                      >
                        <Trash2 className="h-4 w-4 text-destructive" />
                      </Button>
                    </div>
                  </TableCell>
                  <TableCell>
                    <div className="font-medium">{c.name}</div>
                    {c.roles.includes('source') && (
                      <div
                        className="text-[11px] text-muted-foreground"
                        title={t('connections.sinkPrefixLabel', 'Prefix tên bảng SS')}
                      >
                        SS: <code className="font-mono uppercase">{c.sink_table_prefix || c.slug}</code>
                      </div>
                    )}
                  </TableCell>
                  <TableCell>
                    <DbTypeChip type={c.db_type} />
                  </TableCell>
                  <TableCell className="text-muted-foreground text-sm">
                    <span className="inline-flex items-center gap-1">
                      <span className="font-mono tabular">
                        {c.host}:{c.port}{c.database_name ? `/${c.database_name}` : ''}
                      </span>
                      <span onClick={(e) => e.stopPropagation()}>
                        <CopyButton
                          value={`${c.host}:${c.port}${c.database_name ? `/${c.database_name}` : ''}`}
                          label="Copy host"
                          successToast={t('common.copied', 'Copied')}
                        />
                      </span>
                    </span>
                  </TableCell>
                  <TableCell>
                    <div className="flex flex-wrap gap-1">
                      {c.roles.map((r) => (
                        <Badge key={r} variant="outline" className="uppercase">
                          {r}
                        </Badge>
                      ))}
                    </div>
                  </TableCell>
                  <TableCell>
                    {/* Used by — blast-radius signal. Zero = safe to delete;
                        N = clickable filter to Pipelines page. */}
                    {c.pipelines_count > 0 ? (
                      <Link
                        to={`/pipelines?connection_id=${c.id}`}
                        className="inline-flex items-center gap-1 text-xs text-primary hover:underline"
                        onClick={(e) => e.stopPropagation()}
                      >
                        <Workflow className="h-3 w-3" />
                        {t('connections.usedByCount', { count: c.pipelines_count })}
                      </Link>
                    ) : (
                      <span className="text-xs text-muted-foreground">—</span>
                    )}
                  </TableCell>
                  <TableCell>
                    <div className="space-y-1">
                      <StatusBadge
                        status={c.last_test_status}
                        latencyMs={c.last_test_latency_ms}
                      />
                      {c.last_test_at && (
                        <div
                          className="text-[11px] text-muted-foreground tabular"
                          title={c.last_test_message || ''}
                        >
                          {fmtRelative(c.last_test_at)}
                        </div>
                      )}
                      {c.last_test_status === 'failed' && c.last_test_message && (
                        <div
                          className="text-[11px] text-destructive max-w-[240px] truncate"
                          title={c.last_test_message}
                        >
                          {c.last_test_message}
                        </div>
                      )}
                    </div>
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>

          {totalPages > 1 && (
            <div className="mt-4 flex items-center justify-between text-sm">
              <span className="text-muted-foreground">
                {t('admin.users.pageOf', { page: safePage, pages: totalPages })}
              </span>
              <div className="flex gap-2">
                <Button
                  size="sm"
                  variant="outline"
                  disabled={safePage <= 1}
                  onClick={() => setPage(safePage - 1)}
                >
                  {t('common.back')}
                </Button>
                <Button
                  size="sm"
                  variant="outline"
                  disabled={safePage >= totalPages}
                  onClick={() => setPage(safePage + 1)}
                >
                  {t('common.next')}
                </Button>
              </div>
            </div>
          )}
        </CardContent>
      </Card>

      <ConnectionFormDialog
        open={dialogOpen}
        onOpenChange={setDialogOpen}
        connection={editTarget}
      />

      {/* [P0-1 2026-05-19] If pipelines still reference this connection,
          surface the blast radius + disable the destructive action with a
          link to the filtered Pipelines page. BE also blocks via
          ConflictException + ON DELETE RESTRICT, but UX-wise we want to
          stop the click before the round-trip. */}
      <AlertDialog open={!!deleteTarget} onOpenChange={(o) => !o && setDeleteTarget(null)}>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>{t('connections.deleteConfirmTitle')}</AlertDialogTitle>
            <AlertDialogDescription>
              {t('connections.deleteConfirmDesc', { name: deleteTarget?.name })}
              <span className="block mt-1 text-xs">{t('connections.deleteBlockedNote')}</span>
            </AlertDialogDescription>
          </AlertDialogHeader>
          {deleteTarget && deleteTarget.pipelines_count > 0 && (
            <div className="flex items-start gap-2 rounded-md border border-destructive/40 bg-destructive/10 px-3 py-2 text-sm text-destructive">
              <AlertTriangle className="h-4 w-4 shrink-0 mt-0.5" />
              <div className="space-y-1">
                <div className="font-medium">
                  {t('connections.deleteBlockedTitle', 'Không thể xóa')}
                </div>
                <div className="text-xs">
                  {t('connections.deleteBlockedDesc', {
                    count: deleteTarget.pipelines_count,
                    defaultValue:
                      'Còn {{count}} pipeline đang dùng connection này. Hủy/đổi pipeline trước khi xóa.',
                  })}
                </div>
                <Link
                  to={`/pipelines?connection_id=${deleteTarget.id}`}
                  className="inline-flex items-center gap-1 text-xs underline"
                  onClick={() => setDeleteTarget(null)}
                >
                  <Workflow className="h-3 w-3" />
                  {t('connections.viewPipelines', 'Xem pipeline phụ thuộc')}
                </Link>
              </div>
            </div>
          )}
          <AlertDialogFooter>
            <AlertDialogCancel>{t('common.cancel')}</AlertDialogCancel>
            <AlertDialogAction
              onClick={(e) => {
                e.preventDefault();
                void confirmDelete();
              }}
              disabled={deleteMut.isPending || !!(deleteTarget && deleteTarget.pipelines_count > 0)}
              className="bg-destructive text-destructive-foreground hover:bg-destructive/90 disabled:opacity-50 disabled:cursor-not-allowed"
            >
              {deleteMut.isPending && <Loader2 className="mr-2 h-4 w-4 animate-spin" />}
              {t('common.delete')}
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </div>
  );
}
