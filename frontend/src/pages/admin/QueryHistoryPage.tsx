// T1.2 — Account-wide Query History (admin + de). PG-backed for dev.
import { useState } from 'react';
import GuidanceLightbulb from '@/guidance/GuidanceLightbulb';
import { useTranslation } from 'react-i18next';
import { useQuery } from '@tanstack/react-query';
import { format } from 'date-fns';
import { Activity, Filter } from 'lucide-react';
import api from '@/lib/api';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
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
import { useDebounce } from '@/hooks/useDebounce';
import { CopyButton } from '@/components/ui/copy-button';

interface QueryHistoryItem {
  id: string;
  user_id: string;
  sql_text: string;
  status: string;
  error_message: string | null;
  row_count: number | null;
  duration_ms: number | null;
  tables_accessed: string[] | null;
  created_at: string;
}

interface ListResponse {
  items: QueryHistoryItem[];
  total: number;
  page: number;
  page_size: number;
}

const PAGE_SIZE = 50;

export default function QueryHistoryPage() {
  const { t } = useTranslation();
  const [page, setPage] = useState(1);
  const [statusFilter, setStatusFilter] = useState<string>('');
  const [sqlSearch, setSqlSearch] = useState('');
  const [minDuration, setMinDuration] = useState('');
  const sqlSearchDebounced = useDebounce(sqlSearch, 300);

  const { data, isLoading } = useQuery<ListResponse>({
    queryKey: [
      'admin', 'query-history', page, statusFilter, sqlSearchDebounced, minDuration,
    ],
    queryFn: async () => {
      const params: Record<string, string | number> = {
        page,
        page_size: PAGE_SIZE,
      };
      if (statusFilter) params.status = statusFilter;
      if (sqlSearchDebounced) params.sql_contains = sqlSearchDebounced;
      if (minDuration) params.min_duration_ms = Number(minDuration) || 0;
      const { data } = await api.get<ListResponse>('/queries/admin/history', { params });
      return data;
    },
  });

  const totalPages = data ? Math.ceil(data.total / PAGE_SIZE) : 0;

  return (
    <div className="space-y-4">
      <div className="flex items-start justify-between gap-4 flex-wrap">
        <div>
          <h1 className="text-2xl font-semibold flex items-center gap-2">
            <Activity className="h-5 w-5" /> {t('admin.queryHistory.title')}
            <GuidanceLightbulb />
          </h1>
          <p className="text-sm text-muted-foreground">
            {t('admin.queryHistory.subtitle')}
          </p>
        </div>
        {data && (
          <div className="text-sm text-muted-foreground">
            <span className="tabular">{data.total.toLocaleString()}</span> {t('admin.queryHistory.rows')}
          </div>
        )}
      </div>

      {/* Filters */}
      <div className="flex flex-wrap items-center gap-2 rounded-md border bg-card p-3">
        <Filter className="h-4 w-4 text-muted-foreground" />
        <Input
          placeholder={t('admin.queryHistory.sqlContains')}
          value={sqlSearch}
          onChange={(e) => {
            setSqlSearch(e.target.value);
            // [ISS-40] Reset to page 1 when filter changes — otherwise
            // user lands on an empty page N of a filtered set < N pages.
            setPage(1);
          }}
          className="w-64"
        />
        <Select
          value={statusFilter || 'all'}
          onValueChange={(v) => {
            setStatusFilter(v === 'all' ? '' : v);
            // [ISS-40] Reset to page 1 when filter changes.
            setPage(1);
          }}
        >
          <SelectTrigger className="w-40"><SelectValue placeholder={t('admin.queryHistory.statusPlaceholder')} /></SelectTrigger>
          <SelectContent>
            <SelectItem value="all">{t('admin.queryHistory.allStatus')}</SelectItem>
            <SelectItem value="success">{t('admin.queryHistory.statusSuccess')}</SelectItem>
            <SelectItem value="failed">{t('admin.queryHistory.statusFailed')}</SelectItem>
          </SelectContent>
        </Select>
        <Input
          placeholder={t('admin.queryHistory.minDuration')}
          type="number"
          value={minDuration}
          onChange={(e) => {
            setMinDuration(e.target.value);
            // [ISS-40] Reset to page 1 when filter changes.
            setPage(1);
          }}
          className="w-40"
        />
        {(sqlSearch || statusFilter || minDuration) && (
          <Button
            variant="ghost"
            size="sm"
            onClick={() => {
              setSqlSearch('');
              setStatusFilter('');
              setMinDuration('');
              setPage(1);
            }}
          >
            {t('admin.queryHistory.clearFilters')}
          </Button>
        )}
      </div>

      {/* Table */}
      <div className="rounded-md border overflow-hidden">
        <Table containerClassName="h-[600px]">
          <TableHeader sticky>
            <TableRow>
              <TableHead className="w-20">{t('admin.queryHistory.colStatus')}</TableHead>
              <TableHead className="w-32">{t('admin.queryHistory.colTime')}</TableHead>
              <TableHead className="w-24">{t('admin.queryHistory.colDuration')}</TableHead>
              <TableHead className="w-24">{t('admin.queryHistory.colRows')}</TableHead>
              <TableHead>{t('admin.queryHistory.colSql')}</TableHead>
              <TableHead className="w-32">{t('admin.queryHistory.colUser')}</TableHead>
              <TableHead className="w-20">{t('admin.queryHistory.colActions')}</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {isLoading
              ? Array.from({ length: 10 }).map((_, i) => (
                  <TableRow key={i}>
                    {Array.from({ length: 7 }).map((__, c) => (
                      <TableCell key={c}><Skeleton className="h-4 w-full" /></TableCell>
                    ))}
                  </TableRow>
                ))
              : data?.items.map((q) => (
                  <TableRow key={q.id}>
                    <TableCell>
                      <Badge variant={q.status === 'success' ? 'success' : 'danger'}>
                        {q.status}
                      </Badge>
                    </TableCell>
                    <TableCell className="text-xs tabular text-muted-foreground">
                      {format(new Date(q.created_at), 'yyyy-MM-dd HH:mm:ss')}
                    </TableCell>
                    <TableCell className="text-xs tabular">
                      {q.duration_ms != null ? `${q.duration_ms}ms` : '—'}
                    </TableCell>
                    <TableCell className="text-xs tabular">
                      {q.row_count != null ? q.row_count.toLocaleString() : '—'}
                    </TableCell>
                    <TableCell>
                      <pre className="line-clamp-2 whitespace-pre-wrap font-mono text-xs">
                        {q.sql_text}
                      </pre>
                    </TableCell>
                    <TableCell>
                      <code className="font-mono text-xs text-muted-foreground">
                        {q.user_id.slice(0, 8)}
                      </code>
                    </TableCell>
                    <TableCell>
                      <CopyButton value={q.sql_text} successToast={t('admin.queryHistory.sqlCopied')} />
                    </TableCell>
                  </TableRow>
                ))}
            {!isLoading && data?.items.length === 0 && (
              <TableRow>
                <TableCell colSpan={7} className="text-center text-sm text-muted-foreground py-12">
                  {t('admin.queryHistory.noMatch')}
                </TableCell>
              </TableRow>
            )}
          </TableBody>
        </Table>
      </div>

      {/* Pagination */}
      {totalPages > 1 && (
        <div className="flex items-center justify-end gap-2">
          <Button variant="outline" size="sm" disabled={page <= 1} onClick={() => setPage(page - 1)}>
            ← {t('admin.common.prev')}
          </Button>
          <span className="text-sm tabular text-muted-foreground">
            {page} / {totalPages}
          </span>
          <Button variant="outline" size="sm" disabled={page >= totalPages} onClick={() => setPage(page + 1)}>
            {t('admin.common.next')} →
          </Button>
        </div>
      )}
    </div>
  );
}
