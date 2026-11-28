// A7 — Dedicated Query History page cho workspace.
//
// Khác với /admin/queries/history (account-wide), trang này dùng `useQueryHistory`
// chỉ trả về history của user hiện tại. UX: click "Load" → quay lại
// /workspace với SQL được preload vào tab mới (qua location state).
import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useNavigate, useSearchParams } from 'react-router-dom';
import { format } from 'date-fns';
import { Activity, ArrowLeft, Filter, Play } from 'lucide-react';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { SearchWithSuggestions } from '@/components/ui/search-with-suggestions';
import { Skeleton } from '@/components/ui/skeleton';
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
import { CopyButton } from '@/components/ui/copy-button';
import { QueryErrorState } from '@/components/common/QueryErrorState';
import { useQueryHistory } from '@/hooks/useQuery';
import { useDebounce } from '@/hooks/useDebounce';

const PAGE_SIZE = 50;

export default function WorkspaceHistoryPage() {
  const { t } = useTranslation();
  const navigate = useNavigate();
  // 2026-05-18 Search Audit FE-B3: URL-persisted q/status/page. Workspace
  // history is mostly browsed casually so the cost of a deep link is low,
  // but it pays off when sharing "this is the query I ran yesterday" links.
  const [searchParams, setSearchParams] = useSearchParams();
  const urlQ = searchParams.get('q') ?? '';
  const urlStatus = searchParams.get('status') ?? '';
  const urlPage = Math.max(1, Number(searchParams.get('page') ?? '1') || 1);
  const [sqlSearch, setSqlSearch] = useState(urlQ);
  const page = urlPage;
  const statusFilter = urlStatus;

  const setUrlState = (next: { q?: string; status?: string; page?: number }) => {
    const params = new URLSearchParams(searchParams);
    if (next.q !== undefined) {
      if (next.q) params.set('q', next.q);
      else params.delete('q');
    }
    if (next.status !== undefined) {
      if (next.status) params.set('status', next.status);
      else params.delete('status');
    }
    if (next.page !== undefined) {
      if (next.page > 1) params.set('page', String(next.page));
      else params.delete('page');
    }
    setSearchParams(params, { replace: true });
  };

  const setPage = (next: number) => setUrlState({ page: next });
  const setStatusFilter = (next: string) =>
    setUrlState({ status: next, page: 1 });
  const onSearchChange = (next: string) => {
    setSqlSearch(next);
    setUrlState({ q: next, page: 1 });
  };

  // Filtered on the server so paging counts only matching rows.
  const debouncedSql = useDebounce(sqlSearch, 300);
  const { data, isLoading, isError, refetch } = useQueryHistory(page, PAGE_SIZE, {
    status: statusFilter || undefined,
    q: debouncedSql,
  });
  const items = data?.items ?? [];

  const totalPages = data ? Math.ceil(data.total / PAGE_SIZE) : 0;

  const loadInWorkspace = (sql: string) => {
    navigate('/workspace', { state: { presetSql: sql } });
  };

  return (
    <div className="h-full flex flex-col">
      {/* Header sát đỉnh, đồng bộ với workspace */}
      <div className="flex shrink-0 items-center gap-2 border-b bg-card px-3 py-2">
        <Button variant="ghost" size="sm" className="h-7" onClick={() => navigate('/workspace')}>
          <ArrowLeft className="mr-1 h-3.5 w-3.5" /> Workspace
        </Button>
        <div className="h-5 w-px bg-border" />
        <Activity className="h-4 w-4 text-primary" />
        <span className="text-sm font-medium">{t('workspace.historyPage.title')}</span>
        {data && (
          <span className="ml-auto text-xs text-muted-foreground">
            <span className="tabular-nums">{data.total.toLocaleString()}</span> {t('workspace.historyPage.records')}
          </span>
        )}
      </div>

      {/* Filters */}
      <div className="flex shrink-0 flex-wrap items-center gap-2 border-b bg-muted/30 px-3 py-2">
        <Filter className="h-4 w-4 text-muted-foreground" />
        <SearchWithSuggestions
          value={sqlSearch}
          onValueChange={onSearchChange}
          placeholder={t('workspace.historyPage.searchPlaceholder')}
          storageKey="search_recent_workspace_history"
          className="w-64"
          inputClassName="h-7 text-xs"
        />
        <Select
          value={statusFilter || 'all'}
          onValueChange={(v) => setStatusFilter(v === 'all' ? '' : v)}
        >
          <SelectTrigger className="h-7 w-36 text-xs">
            <SelectValue placeholder={t('workspace.historyPage.status')} />
          </SelectTrigger>
          <SelectContent>
            <SelectItem value="all">{t('workspace.historyPage.allStatus')}</SelectItem>
            <SelectItem value="success">Success</SelectItem>
            <SelectItem value="failed">Failed</SelectItem>
          </SelectContent>
        </Select>
        {(sqlSearch || statusFilter) && (
          <Button
            variant="ghost"
            size="sm"
            className="h-7 text-xs"
            onClick={() => {
              setSqlSearch('');
              setUrlState({ q: '', status: '', page: 1 });
            }}
          >
            {t('workspace.historyPage.clearFilter')}
          </Button>
        )}
      </div>

      {/* Table */}
      <Table containerClassName="flex-1 min-h-0">
        <TableHeader sticky>
            <TableRow>
              <TableHead className="w-20">Status</TableHead>
              <TableHead className="w-40">{t('workspace.historyPage.colTime')}</TableHead>
              <TableHead className="w-24 text-right">{t('workspace.historyPage.colDuration', 'Thời gian chạy')}</TableHead>
              <TableHead className="w-24 text-right">{t('workspace.historyPage.colRows', 'Số dòng')}</TableHead>
              <TableHead>SQL</TableHead>
              <TableHead className="w-32">{t('common.actions', 'Thao tác')}</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {isLoading
              ? Array.from({ length: 8 }).map((_, i) => (
                  <TableRow key={i}>
                    {Array.from({ length: 6 }).map((__, c) => (
                      <TableCell key={c}>
                        <Skeleton className="h-4 w-full" />
                      </TableCell>
                    ))}
                  </TableRow>
                ))
              : items.map((q) => (
                  <TableRow key={q.id}>
                    <TableCell>
                      <Badge variant={q.status === 'success' ? 'success' : 'danger'}>
                        {q.status}
                      </Badge>
                    </TableCell>
                    <TableCell className="text-xs tabular-nums text-muted-foreground">
                      {format(new Date(q.created_at), 'yyyy-MM-dd HH:mm:ss')}
                    </TableCell>
                    <TableCell className="text-xs tabular-nums text-right">
                      {q.duration_ms != null ? `${q.duration_ms}ms` : '—'}
                    </TableCell>
                    <TableCell className="text-xs tabular-nums text-right">
                      {q.row_count != null ? q.row_count.toLocaleString() : '—'}
                    </TableCell>
                    <TableCell>
                      <pre className="line-clamp-2 whitespace-pre-wrap font-mono text-xs">
                        {q.sql_text}
                      </pre>
                    </TableCell>
                    <TableCell>
                      <div className="flex items-center gap-1">
                        <Button
                          size="sm"
                          variant="outline"
                          className="h-7 text-xs"
                          onClick={() => loadInWorkspace(q.sql_text)}
                          title={t('workspace.historyPage.loadToNewTab')}
                        >
                          <Play className="mr-1 h-3 w-3" /> {t('workspace.historyPage.load')}
                        </Button>
                        <CopyButton value={q.sql_text} successToast={t('workspace.historyPage.sqlCopied')} />
                      </div>
                    </TableCell>
                  </TableRow>
                ))}
            {!isLoading && isError && (
              <TableRow>
                <TableCell colSpan={6} className="py-6">
                  <QueryErrorState onRetry={() => void refetch()} />
                </TableCell>
              </TableRow>
            )}
            {!isLoading && !isError && items.length === 0 && (
              <TableRow>
                <TableCell colSpan={6} className="text-center text-sm text-muted-foreground py-12">
                  {sqlSearch || statusFilter
                    ? t('workspace.historyPage.noMatch')
                    : t('workspace.historyPage.noQueries')}
                </TableCell>
              </TableRow>
            )}
          </TableBody>
      </Table>

      {/* Pagination */}
      {totalPages > 1 && (
        <div className="flex shrink-0 items-center justify-end gap-2 border-t bg-muted/30 px-3 py-2">
          <Button
            variant="outline"
            size="sm"
            className="h-7"
            disabled={page <= 1}
            onClick={() => setPage(page - 1)}
          >
            {t('workspace.historyPage.prev')}
          </Button>
          <span className="text-xs tabular-nums text-muted-foreground">
            {page} / {totalPages}
          </span>
          <Button
            variant="outline"
            size="sm"
            className="h-7"
            disabled={page >= totalPages}
            onClick={() => setPage(page + 1)}
          >
            {t('workspace.historyPage.next')}
          </Button>
        </div>
      )}
    </div>
  );
}
