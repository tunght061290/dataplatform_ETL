import { useEffect, useMemo, useRef, useState } from 'react';
import GuidanceLightbulb from '@/guidance/GuidanceLightbulb';
import { useSearchParams } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import { toast } from 'sonner';
import { toastApiError } from '@/lib/apiError';
import { rowActionProps } from '@/lib/rowLink';
import { Download, Loader2, AlertCircle, SearchX, X } from 'lucide-react';
import { subDays, endOfDay } from 'date-fns';
import { Button } from '@/components/ui/button';
import { Card, CardContent } from '@/components/ui/card';
import { SearchWithSuggestions } from '@/components/ui/search-with-suggestions';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { TableSkeleton } from '@/components/ui/table-skeleton';
import {
  Dialog,
  DialogContent,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { useAuditEventCatalog, useAuditExportCsv, useAuditLogs } from '@/hooks/useAudit';
import { useDebounce } from '@/hooks/useDebounce';
import { useUsers } from '@/hooks/useUsers';
import { Combobox } from '@/components/ui/combobox';
import { CopyButton } from '@/components/ui/copy-button';
import { DateRangePicker } from '@/components/ui/date-range-picker';
import CategoryBadge from '@/components/audit/CategoryBadge';
import { SeverityBadge, StatusBadge } from '@/components/audit/SeverityBadge';
import type { AuditLogOut } from '@/types/audit';
import type { DateRange } from 'react-day-picker';
import { formatAppDateTime, formatDateTime } from '@/lib/formatters';
import { cn } from '@/lib/utils';

const CATEGORIES = ['auth', 'data', 'query', 'admin', 'system', 'security'] as const;
const SEVERITIES = ['info', 'warning', 'error', 'critical'] as const;
const STATUSES = ['success', 'failure', 'denied'] as const;

export default function AuditLogPage() {
  const { t } = useTranslation();
  // 2026-05-18 Audit Log redesign:
  // - URL-persisted: q, category, severity, status, user_id, event_type, page,
  //   from, to so incident links ("filtered to security failures by user X") are
  //   shareable. Previously event_type + dateRange were component-only, but
  //   ops want to share full filter state in tickets.
  const [searchParams, setSearchParams] = useSearchParams();
  const urlQ = searchParams.get('q') ?? '';
  const urlCategory = searchParams.get('category') ?? '';
  const urlSeverity = searchParams.get('severity') ?? '';
  const urlStatus = searchParams.get('status') ?? '';
  const urlUserId = searchParams.get('user_id') ?? '';
  const urlEventType = searchParams.get('event_type') ?? '';
  const urlFrom = searchParams.get('from') ?? '';
  const urlTo = searchParams.get('to') ?? '';
  const urlPage = Math.max(1, Number(searchParams.get('page') ?? '1') || 1);
  const [search, setSearch] = useState(urlQ);
  const debouncedSearch = useDebounce(search, 300);
  const [detail, setDetail] = useState<AuditLogOut | null>(null);

  // Parse from/to ISO strings into a DateRange; safe-fall to undefined if
  // the user pasted garbage into the URL.
  const dateRange = useMemo<DateRange | undefined>(() => {
    if (!urlFrom && !urlTo) return undefined;
    const safe = (s: string) => {
      const d = new Date(s);
      return Number.isNaN(d.getTime()) ? undefined : d;
    };
    return { from: urlFrom ? safe(urlFrom) : undefined, to: urlTo ? safe(urlTo) : undefined };
  }, [urlFrom, urlTo]);

  const setUrlState = (next: {
    q?: string;
    category?: string;
    severity?: string;
    status?: string;
    user_id?: string;
    event_type?: string;
    from?: string;
    to?: string;
    page?: number;
  }) => {
    const params = new URLSearchParams(searchParams);
    const setOrDel = (k: string, v: string | undefined) => {
      if (v === undefined) return;
      if (v) params.set(k, v);
      else params.delete(k);
    };
    setOrDel('q', next.q);
    setOrDel('category', next.category);
    setOrDel('severity', next.severity);
    setOrDel('status', next.status);
    setOrDel('user_id', next.user_id);
    setOrDel('event_type', next.event_type);
    setOrDel('from', next.from);
    setOrDel('to', next.to);
    if (next.page !== undefined) {
      if (next.page > 1) params.set('page', String(next.page));
      else params.delete('page');
    }
    setSearchParams(params, { replace: true });
  };

  const page = urlPage;
  const category = urlCategory;
  const severity = urlSeverity;
  const status = urlStatus;
  const userId = urlUserId;
  const eventType = urlEventType;
  const setPage = (next: number) => setUrlState({ page: next });
  const setCategory = (next: string) => setUrlState({ category: next });
  const setSeverity = (next: string) => setUrlState({ severity: next });
  const setStatus = (next: string) => setUrlState({ status: next });
  const setUserId = (next: string) => setUrlState({ user_id: next });
  const setEventType = (next: string) => setUrlState({ event_type: next });
  const setDateRange = (next: DateRange | undefined) => {
    // [P1-5 audit 2026-05-19] Reject reversed ranges. Previously the query
    // silently returned 0 rows when from > to, leaving the operator confused.
    if (next?.from && next?.to && next.from.getTime() > next.to.getTime()) {
      toast.error(t('admin.audit.dateRangeInvalid'));
      return;
    }
    setUrlState({
      from: next?.from ? next.from.toISOString() : '',
      to: next?.to ? next.to.toISOString() : '',
    });
  };
  const onSearchChange = (next: string) => {
    setSearch(next);
    setUrlState({ q: next });
  };

  // Quick range chips — ops are usually scoping to "last 24h" / "last 7d" /
  // "last 30d" before drilling, so expose those as one-click presets.
  const applyQuickRange = (days: number) => {
    const to = new Date();
    const from = subDays(to, days);
    setDateRange({ from, to });
  };
  const isQuickRangeActive = (days: number): boolean => {
    if (!dateRange?.from || !dateRange?.to) return false;
    // [ISS-41] Stable chip detection: a chip stays highlighted as long as
    // (to - from) equals the chip's window AND `to` is within the last
    // 15 min of "now". Previous logic compared `from` directly to
    // `subDays(new Date(), days)` which drifts continuously, so the chip
    // de-highlighted after 2 minutes even though the URL range hadn't
    // changed.
    const expectedDurationMs = days * 24 * 60 * 60_000;
    const actualDurationMs = dateRange.to.getTime() - dateRange.from.getTime();
    const durationMatches =
      Math.abs(actualDurationMs - expectedDurationMs) < 60_000; // ±1 min tolerance
    const toFresh = Math.abs(Date.now() - dateRange.to.getTime()) < 15 * 60_000;
    return durationMatches && toFresh;
  };

  // User filter list — load up to 200 users (covers banking deployments).
  // Combobox does client-side filter on label/hint/value, so this is fine.
  const { data: usersData } = useUsers(1, 200, '');
  const userOptions = useMemo(
    () =>
      (usersData?.items ?? []).map((u) => ({
        value: u.id,
        label: u.username,
        hint:
          u.full_name && u.email
            ? `${u.full_name} · ${u.email}`
            : u.full_name || u.email || undefined,
      })),
    [usersData],
  );
  const selectedUserLabel = useMemo(() => {
    if (!userId) return '';
    const u = userOptions.find((o) => o.value === userId);
    return u?.label ?? userId.slice(0, 8);
  }, [userId, userOptions]);

  const filters = useMemo(
    () => ({
      page,
      size: 20,
      event_type: eventType || undefined,
      event_category: category || undefined,
      severity: severity || undefined,
      status: status || undefined,
      user_id: userId || undefined,
      search: debouncedSearch || undefined,
      from: dateRange?.from ? dateRange.from.toISOString() : undefined,
      // [fix] dateRange.to ở 00:00 đầu ngày kết thúc → bỏ sót sự kiện trong
      // chính ngày đó (quan trọng khi điều tra). Lấy cận trên = cuối ngày.
      to: dateRange?.to ? endOfDay(dateRange.to).toISOString() : undefined,
    }),
    [page, eventType, category, severity, status, userId, debouncedSearch, dateRange],
  );

  // Reset to page 1 whenever a filter (other than page) changes. Driven off
  // the debounced/derived inputs so the user can land on a deep-linked page
  // and only get reset once they actually modify a filter.
  // Skip the first run: effects fire on mount, so a deep link to ?page=5 was
  // reset to 1 the moment the page opened.
  const filtersMounted = useRef(false);
  useEffect(() => {
    if (!filtersMounted.current) {
      filtersMounted.current = true;
      return;
    }
    if (page !== 1) setPage(1);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [debouncedSearch, eventType, category, severity, status, userId, dateRange]);

  const { data, isLoading, isError } = useAuditLogs(filters);
  const { data: events = [] } = useAuditEventCatalog();
  const exportMut = useAuditExportCsv();

  const total = data?.total ?? 0;
  const totalPages = Math.max(1, Math.ceil(total / 20));

  const hasActiveFilter =
    debouncedSearch !== '' ||
    category !== '' ||
    severity !== '' ||
    status !== '' ||
    userId !== '' ||
    eventType !== '' ||
    !!dateRange?.from ||
    !!dateRange?.to;

  const clearAllFilters = () => {
    setSearch('');
    setUrlState({
      q: '', category: '', severity: '', status: '',
      user_id: '', event_type: '', from: '', to: '', page: 1,
    });
  };

  const handleExportCsv = async () => {
    try {
      const { blob, filename } = await exportMut.mutateAsync({
        ...filters,
        page: undefined,
        size: undefined,
      });
      const url = URL.createObjectURL(blob);
      const a = document.createElement('a');
      a.href = url;
      a.download = filename;
      document.body.appendChild(a);
      a.click();
      a.remove();
      URL.revokeObjectURL(url);
      toast.success(t('admin.auditLog.downloaded', { filename }));
    } catch (err) {
      toastApiError(err, t('admin.auditLog.exportFailed'));
    }
  };

  return (
    <div className="space-y-4">
      <div className="flex items-center justify-between">
        <h1 className="text-2xl font-semibold flex items-center gap-2">{t('admin.audit.title')}<GuidanceLightbulb /></h1>
        <div className="flex items-center gap-2">
          <Button variant="outline" onClick={handleExportCsv} disabled={exportMut.isPending}>
            {exportMut.isPending ? (
              <Loader2 className="mr-2 h-4 w-4 animate-spin" />
            ) : (
              <Download className="mr-2 h-4 w-4" />
            )}
            {t('admin.audit.exportCsv')}
          </Button>
        </div>
      </div>

      {isError && (
        <div className="flex items-center gap-2 rounded-md border border-danger-border bg-danger-bg px-4 py-3 text-sm text-danger-fg">
          <AlertCircle className="h-4 w-4 shrink-0" />
          {t('admin.audit.loadError')}
        </div>
      )}

      <Card>
        <CardContent className="space-y-3 pt-4">
          {/* Quick range chips — most common ops use-case is "last 24h" /
              "7 days" before any other filter. Surfacing them first makes
              that path one click instead of two date pickers. */}
          <div className="flex flex-wrap items-center gap-1">
            <span className="mr-1 text-xs text-muted-foreground">
              {t('admin.audit.labelDateRange')}:
            </span>
            {[
              { days: 1, label: t('admin.audit.quick24h') },
              { days: 7, label: t('admin.audit.quick7d') },
              { days: 30, label: t('admin.audit.quick30d') },
            ].map(({ days, label }) => (
              <button
                key={days}
                type="button"
                onClick={() => applyQuickRange(days)}
                className={cn(
                  'rounded-full border px-3 py-1 text-xs transition-colors',
                  isQuickRangeActive(days)
                    ? 'bg-primary text-primary-foreground border-primary'
                    : 'bg-background hover:bg-muted',
                )}
                aria-pressed={isQuickRangeActive(days)}
              >
                {label}
              </button>
            ))}
            <div className="ml-1">
              <DateRangePicker
                value={dateRange}
                onChange={setDateRange}
                placeholder={t('admin.audit.quickCustom')}
              />
            </div>
          </div>

          {/* Row 1 — Search + User. Each control wears a small label so
              the user never wonders "what does this dropdown filter?" */}
          <div className="grid grid-cols-1 gap-3 md:grid-cols-2">
            <FilterField label={t('admin.audit.labelSearch')}>
              <div className="relative">
                <SearchWithSuggestions
                  value={search}
                  onValueChange={onSearchChange}
                  placeholder={t('admin.audit.searchPlaceholder')}
                  storageKey="search_recent_audit"
                  inputClassName="pr-8"
                />
                {search !== debouncedSearch && (
                  <Loader2 className="pointer-events-none absolute right-2 top-1/2 z-10 h-3.5 w-3.5 -translate-y-1/2 animate-spin text-muted-foreground" />
                )}
              </div>
            </FilterField>
            <FilterField label={t('admin.audit.labelUser')}>
              <Combobox
                options={userOptions}
                value={userId || null}
                onChange={(v) => setUserId(v ?? '')}
                placeholder={t('admin.audit.userPlaceholder')}
                searchPlaceholder={t('admin.audit.userSearchPlaceholder')}
              />
            </FilterField>
          </div>

          {/* Row 2 — Category / Severity / Status / Event type. Now each
              dropdown is unambiguous: previously all 4 said "All..." which
              was the original UX complaint. */}
          <div className="grid grid-cols-1 gap-3 md:grid-cols-4">
            <FilterField label={t('admin.audit.labelCategory')}>
              <Select value={category || '__all'} onValueChange={(v) => setCategory(v === '__all' ? '' : v)}>
                <SelectTrigger><SelectValue placeholder={t('admin.audit.allCategories')} /></SelectTrigger>
                <SelectContent>
                  <SelectItem value="__all">{t('admin.audit.allCategories')}</SelectItem>
                  {CATEGORIES.map((c) => (
                    <SelectItem key={c} value={c}>{c}</SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </FilterField>
            <FilterField label={t('admin.audit.labelSeverity')}>
              <Select value={severity || '__all'} onValueChange={(v) => setSeverity(v === '__all' ? '' : v)}>
                <SelectTrigger><SelectValue placeholder={t('admin.audit.allSeverities')} /></SelectTrigger>
                <SelectContent>
                  <SelectItem value="__all">{t('admin.audit.allSeverities')}</SelectItem>
                  {SEVERITIES.map((s) => (
                    <SelectItem key={s} value={s}>{s}</SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </FilterField>
            <FilterField label={t('admin.audit.labelStatus')}>
              <Select value={status || '__all'} onValueChange={(v) => setStatus(v === '__all' ? '' : v)}>
                <SelectTrigger><SelectValue placeholder={t('admin.audit.allStatuses')} /></SelectTrigger>
                <SelectContent>
                  <SelectItem value="__all">{t('admin.audit.allStatuses')}</SelectItem>
                  {STATUSES.map((s) => (
                    <SelectItem key={s} value={s}>{s}</SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </FilterField>
            <FilterField label={t('admin.audit.labelEvent')}>
              <Combobox
                options={events.map((e) => ({ value: e.event_type, label: e.event_type, hint: e.label_vi }))}
                value={eventType || null}
                onChange={(v) => setEventType(v ?? '')}
                placeholder={t('admin.audit.searchEvent')}
                searchPlaceholder={t('admin.audit.searchEvent')}
              />
            </FilterField>
          </div>

          {/* Active filters bar — shows every filter currently applied as a
              removable chip + a single "Clear all" button. Without this the
              user has to hunt through 7 controls to figure out what's set. */}
          <ActiveFiltersBar
            chips={[
              search && {
                key: 'q',
                label: t('admin.audit.filterChipSearch', { value: search }),
                clear: () => { setSearch(''); setUrlState({ q: '' }); },
              },
              dateRange && (dateRange.from || dateRange.to) && {
                key: 'date',
                label: t('admin.audit.filterChipDate', {
                  value: `${dateRange.from ? dateRange.from.toLocaleDateString() : '…'} → ${dateRange.to ? dateRange.to.toLocaleDateString() : '…'}`,
                }),
                clear: () => setDateRange(undefined),
              },
              userId && {
                key: 'user',
                label: t('admin.audit.filterChipUser', { value: selectedUserLabel }),
                clear: () => setUserId(''),
              },
              category && {
                key: 'category',
                label: t('admin.audit.filterChipCategory', { value: category }),
                clear: () => setCategory(''),
              },
              severity && {
                key: 'severity',
                label: t('admin.audit.filterChipSeverity', { value: severity }),
                clear: () => setSeverity(''),
              },
              status && {
                key: 'status',
                label: t('admin.audit.filterChipStatus', { value: status }),
                clear: () => setStatus(''),
              },
              eventType && {
                key: 'event',
                label: t('admin.audit.filterChipEvent', { value: eventType }),
                clear: () => setEventType(''),
              },
            ].filter(Boolean) as ChipDef[]}
            label={t('admin.audit.activeFilters')}
            clearAllLabel={t('admin.audit.clearAllFilters')}
            onClearAll={clearAllFilters}
          />
        </CardContent>
      </Card>

      <Card>
        <CardContent className="p-0">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>{t('admin.audit.colTime')}</TableHead>
                <TableHead>Category</TableHead>
                <TableHead>Event</TableHead>
                <TableHead>Severity</TableHead>
                <TableHead>Status</TableHead>
                <TableHead>User</TableHead>
                <TableHead>IP</TableHead>
                <TableHead>Resource</TableHead>
                <TableHead>HTTP</TableHead>
              </TableRow>
            </TableHeader>
            {isLoading && <TableSkeleton rows={6} cols={9} />}
            <TableBody>
              {!isLoading && data?.data.length === 0 && (
                <TableRow>
                  <TableCell colSpan={9} className="text-center text-muted-foreground">
                    {hasActiveFilter ? (
                      <div className="flex flex-col items-center gap-2 py-4">
                        <SearchX className="h-8 w-8 text-muted-foreground/60" />
                        <div className="font-medium text-foreground">
                          {t('common.noMatchTitle')}
                        </div>
                        <div className="text-xs">{t('common.noMatchHint')}</div>
                        <Button
                          size="sm"
                          variant="outline"
                          onClick={clearAllFilters}
                        >
                          {t('common.clearFilters')}
                        </Button>
                      </div>
                    ) : (
                      t('admin.audit.empty')
                    )}
                  </TableCell>
                </TableRow>
              )}
              {data?.data.map((r) => (
                <TableRow
                  key={r.id}
                  className="cursor-pointer hover:bg-muted/40 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
                  {...rowActionProps(() => setDetail(r))}
                >
                  <TableCell className="whitespace-nowrap text-xs tabular">
                    {formatDateTime(r.created_at)}
                  </TableCell>
                  <TableCell><CategoryBadge category={r.event_category} /></TableCell>
                  <TableCell
                    className="font-mono text-xs whitespace-nowrap"
                    title={r.event_type}
                  >
                    {r.event_type}
                  </TableCell>
                  <TableCell><SeverityBadge severity={r.severity} /></TableCell>
                  <TableCell><StatusBadge status={r.status} /></TableCell>
                  <TableCell>{r.username ?? '—'}</TableCell>
                  <TableCell className="text-xs tabular">{r.client_ip ?? '—'}</TableCell>
                  <TableCell className="text-xs group">
                    {r.resource_type ? (
                      <span className="inline-flex items-center gap-1">
                        <span className="font-mono">
                          {r.resource_type}:{r.resource_id ?? ''}
                        </span>
                        {r.resource_id && (
                          <CopyButton
                            value={r.resource_id}
                            label="Copy resource ID"
                          />
                        )}
                      </span>
                    ) : (
                      '—'
                    )}
                  </TableCell>
                  <TableCell className="text-xs tabular">
                    {r.http_status ? `${r.http_method} ${r.http_status}` : '—'}
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </CardContent>
      </Card>

      <div className="flex items-center justify-between text-sm text-muted-foreground">
        <div>{t('admin.audit.total', { count: total })}</div>
        <div className="flex items-center gap-2">
          <Button
            variant="outline"
            size="sm"
            disabled={page <= 1}
            onClick={() => setPage(page - 1)}
          >
            {t('admin.audit.prevPage')}
          </Button>
          <span>{t('admin.audit.pageOf', { page, pages: totalPages })}</span>
          <Button
            variant="outline"
            size="sm"
            disabled={page >= totalPages}
            onClick={() => setPage(page + 1)}
          >
            {t('admin.audit.nextPage')}
          </Button>
        </div>
      </div>

      <Dialog open={Boolean(detail)} onOpenChange={(o) => !o && setDetail(null)}>
        <DialogContent className="max-w-2xl">
          <DialogHeader>
            <DialogTitle>{t('admin.audit.detailTitle')}</DialogTitle>
          </DialogHeader>
          {detail && (
            <div className="grid grid-cols-1 gap-2 text-sm md:grid-cols-2">
              <Field label="ID" value={detail.id} />
              <Field label={t('admin.audit.colTime')} value={formatAppDateTime(detail.created_at)} />
              <Field label="Event" value={detail.event_type} />
              <Field label="Category" value={detail.event_category} />
              <Field label="Severity" value={detail.severity} />
              <Field label="Status" value={detail.status} />
              <Field label="User" value={detail.username ?? '—'} />
              <Field label="IP" value={detail.client_ip ?? '—'} />
              <Field label="Resource" value={detail.resource_type ? `${detail.resource_type}:${detail.resource_id ?? ''}` : '—'} />
              <Field label="HTTP" value={detail.http_status ? `${detail.http_method} ${detail.http_path} → ${detail.http_status}` : '—'} />
              <Field label="Duration" value={detail.duration_ms ? `${detail.duration_ms.toFixed(1)} ms` : '—'} />
              <Field label="Error code" value={detail.error_code ?? '—'} />
              <div className="md:col-span-2">
                <div className="text-xs text-muted-foreground">Message</div>
                <pre className="mt-1 whitespace-pre-wrap rounded bg-muted p-2 text-xs">
                  {detail.message ?? '—'}
                </pre>
              </div>
              {detail.metadata && (
                <div className="md:col-span-2">
                  <div className="text-xs text-muted-foreground">Metadata</div>
                  <pre className="mt-1 whitespace-pre-wrap rounded bg-muted p-2 text-xs">
                    {JSON.stringify(detail.metadata, null, 2)}
                  </pre>
                </div>
              )}
              {detail.changes && (
                <div className="md:col-span-2">
                  <div className="text-xs text-muted-foreground">Changes</div>
                  <pre className="mt-1 whitespace-pre-wrap rounded bg-muted p-2 text-xs">
                    {JSON.stringify(detail.changes, null, 2)}
                  </pre>
                </div>
              )}
            </div>
          )}
        </DialogContent>
      </Dialog>
    </div>
  );
}

function Field({ label, value }: { label: string; value: string }) {
  return (
    <div>
      <div className="text-xs text-muted-foreground">{label}</div>
      <div className="font-mono text-xs break-all">{value}</div>
    </div>
  );
}

function FilterField({
  label,
  children,
}: {
  label: string;
  children: React.ReactNode;
}) {
  return (
    <div className="space-y-1">
      <label className="text-xs font-medium text-muted-foreground">{label}</label>
      {children}
    </div>
  );
}

interface ChipDef {
  key: string;
  label: string;
  clear: () => void;
}

function ActiveFiltersBar({
  chips,
  label,
  clearAllLabel,
  onClearAll,
}: {
  chips: ChipDef[];
  label: string;
  clearAllLabel: string;
  onClearAll: () => void;
}) {
  if (chips.length === 0) return null;
  return (
    <div className="flex flex-wrap items-center gap-1.5 border-t pt-3">
      <span className="text-xs text-muted-foreground">{label}</span>
      {chips.map((c) => (
        <span
          key={c.key}
          className="inline-flex items-center gap-1 rounded-full border bg-muted/50 px-2 py-0.5 text-xs"
        >
          <span className="max-w-[240px] truncate">{c.label}</span>
          <button
            type="button"
            onClick={c.clear}
            className="rounded-full p-0.5 hover:bg-background"
            aria-label={`Remove ${c.label}`}
          >
            <X className="h-3 w-3" />
          </button>
        </span>
      ))}
      <Button
        variant="ghost"
        size="sm"
        className="ml-1 h-6 text-xs"
        onClick={onClearAll}
      >
        {clearAllLabel}
      </Button>
    </div>
  );
}
