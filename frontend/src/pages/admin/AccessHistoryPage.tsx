// T2.8 — Admin page: table-level access history with filter.
import { useState } from 'react';
import GuidanceLightbulb from '@/guidance/GuidanceLightbulb';
import { useTranslation } from 'react-i18next';
import { useQuery } from '@tanstack/react-query';
import { format } from 'date-fns';
import { Activity, Filter, SearchX } from 'lucide-react';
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

interface AccessItem {
  id: string;
  query_id: string | null;
  user_id: string | null;
  tables_accessed: string[];
  operation: string | null;
  created_at: string;
}

interface AccessListResponse {
  items: AccessItem[];
  total: number;
  page: number;
  page_size: number;
}

const PAGE_SIZE = 50;

export default function AccessHistoryPage() {
  const { t } = useTranslation();
  const [page, setPage] = useState(1);
  const [tableSearch, setTableSearch] = useState('');
  const [operationFilter, setOperationFilter] = useState<string>('');
  const tableSearchDebounced = useDebounce(tableSearch, 300);

  const { data, isLoading } = useQuery<AccessListResponse>({
    queryKey: ['admin', 'access-history', page, tableSearchDebounced, operationFilter],
    queryFn: async () => {
      const params: Record<string, string | number> = { page, page_size: PAGE_SIZE };
      if (tableSearchDebounced) params.table_fqn = tableSearchDebounced;
      if (operationFilter) params.operation = operationFilter;
      const { data } = await api.get<AccessListResponse>('/admin/access-history', { params });
      return data;
    },
  });

  const totalPages = data ? Math.ceil(data.total / PAGE_SIZE) : 0;

  return (
    <div className="space-y-4">
      <div className="flex items-start justify-between gap-4 flex-wrap">
        <div>
          <h1 className="text-2xl font-semibold flex items-center gap-2">
            <Activity className="h-5 w-5" /> {t('admin.accessHistory.title')}
            <GuidanceLightbulb />
          </h1>
          <p className="text-sm text-muted-foreground">
            {t('admin.accessHistory.subtitle')}
          </p>
        </div>
        {data && (
          <div className="text-sm text-muted-foreground">
            <span className="tabular">{data.total.toLocaleString()}</span> {t('admin.accessHistory.events')}
          </div>
        )}
      </div>

      <div className="flex flex-wrap items-center gap-2 rounded-md border bg-card p-3">
        <Filter className="h-4 w-4 text-muted-foreground" />
        <Input
          placeholder={t('admin.accessHistory.tableFqnPlaceholder')}
          value={tableSearch}
          onChange={(e) => {
            setTableSearch(e.target.value);
            // A new filter starts from page 1 (page 4 of the old filter
            // may not exist and showed "no rows").
            setPage(1);
          }}
          className="w-64"
        />
        <Select
          value={operationFilter || 'all'}
          onValueChange={(v) => {
            setOperationFilter(v === 'all' ? '' : v);
            setPage(1);
          }}
        >
          <SelectTrigger className="w-40"><SelectValue placeholder={t('admin.accessHistory.operationPlaceholder')} /></SelectTrigger>
          <SelectContent>
            <SelectItem value="all">{t('admin.accessHistory.allOperations')}</SelectItem>
            <SelectItem value="SELECT">SELECT</SelectItem>
            <SelectItem value="INSERT">INSERT</SelectItem>
            <SelectItem value="UPDATE">UPDATE</SelectItem>
            <SelectItem value="DELETE">DELETE</SelectItem>
            <SelectItem value="DDL">DDL</SelectItem>
          </SelectContent>
        </Select>
        {(tableSearch || operationFilter) && (
          <Button variant="ghost" size="sm" onClick={() => { setTableSearch(''); setOperationFilter(''); setPage(1); }}>
            {t('common.clearFilters')}
          </Button>
        )}
      </div>

      <div className="rounded-md border overflow-hidden">
        <Table containerClassName="h-[600px]">
          <TableHeader sticky>
            <TableRow>
              <TableHead className="w-24">{t('admin.accessHistory.colOperation')}</TableHead>
              <TableHead className="w-32">{t('admin.accessHistory.colTime')}</TableHead>
              <TableHead>{t('admin.accessHistory.colTables')}</TableHead>
              <TableHead className="w-32">{t('admin.accessHistory.colUser')}</TableHead>
              <TableHead className="w-32">{t('admin.accessHistory.colQueryId')}</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {isLoading
              ? Array.from({ length: 10 }).map((_, i) => (
                  <TableRow key={i}>
                    {Array.from({ length: 5 }).map((__, c) => (
                      <TableCell key={c}><Skeleton className="h-4 w-full" /></TableCell>
                    ))}
                  </TableRow>
                ))
              : data?.items.map((row) => (
                  <TableRow key={row.id}>
                    <TableCell>
                      {row.operation && (
                        <Badge
                          variant={
                            row.operation === 'SELECT' ? 'info'
                            : row.operation === 'DDL' ? 'warning'
                            : 'secondary'
                          }
                          className="text-xs"
                        >
                          {row.operation}
                        </Badge>
                      )}
                    </TableCell>
                    <TableCell className="text-xs tabular text-muted-foreground">
                      {format(new Date(row.created_at), 'yyyy-MM-dd HH:mm:ss')}
                    </TableCell>
                    <TableCell>
                      <div className="flex flex-wrap gap-1">
                        {row.tables_accessed.length === 0 && (
                          <span className="text-xs text-muted-foreground">—</span>
                        )}
                        {row.tables_accessed.map((tbl) => (
                          <code key={tbl} className="font-mono text-xs bg-muted px-1.5 py-0.5 rounded">
                            {tbl}
                          </code>
                        ))}
                      </div>
                    </TableCell>
                    <TableCell>
                      <code className="font-mono text-xs text-muted-foreground">
                        {row.user_id?.slice(0, 8) ?? '—'}
                      </code>
                    </TableCell>
                    <TableCell>
                      <code className="font-mono text-xs text-muted-foreground">
                        {row.query_id?.slice(0, 8) ?? '—'}
                      </code>
                    </TableCell>
                  </TableRow>
                ))}
            {!isLoading && data?.items.length === 0 && (
              <TableRow>
                <TableCell colSpan={5} className="text-center text-sm text-muted-foreground py-12">
                  {tableSearchDebounced !== '' || operationFilter !== '' ? (
                    <div className="flex flex-col items-center gap-2">
                      <SearchX className="h-8 w-8 text-muted-foreground/60" />
                      <div className="font-medium text-foreground">
                        {t('common.noMatchTitle')}
                      </div>
                      <div className="text-xs">{t('common.noMatchHint')}</div>
                      <Button
                        variant="outline"
                        size="sm"
                        onClick={() => {
                          setTableSearch('');
                          setOperationFilter('');
                          setPage(1);
                        }}
                      >
                        {t('common.clearFilters')}
                      </Button>
                    </div>
                  ) : (
                    t('admin.accessHistory.empty')
                  )}
                </TableCell>
              </TableRow>
            )}
          </TableBody>
        </Table>
      </div>

      {totalPages > 1 && (
        <div className="flex items-center justify-end gap-2">
          <Button variant="outline" size="sm" disabled={page <= 1} onClick={() => setPage(page - 1)}>← {t('admin.common.prev')}</Button>
          <span className="text-sm tabular text-muted-foreground">{page} / {totalPages}</span>
          <Button variant="outline" size="sm" disabled={page >= totalPages} onClick={() => setPage(page + 1)}>{t('admin.common.next')} →</Button>
        </div>
      )}
    </div>
  );
}
