// T1.6 — Admin page: dropped Iceberg tables + UNDROP action.
// ISS-34 — added client-side search (debounced 300ms) + pagination.
// Backend GET /admin/dropped-tables returns flat list[] with `limit` only —
// no `q` and no total/page fields. So both filtering and slicing are FE.
import { useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useQuery, useMutation, useQueryClient } from '@tanstack/react-query';
import { format } from 'date-fns';
import { ChevronLeft, ChevronRight, Database, RotateCcw, Trash2 } from 'lucide-react';
import { toast } from 'sonner';
import { toastApiError } from '@/lib/apiError';
import api from '@/lib/api';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Skeleton } from '@/components/ui/skeleton';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { CopyButton } from '@/components/ui/copy-button';
import { ConfirmDialog } from '@/components/ui/confirm-dialog';
import { useDebounce } from '@/hooks/useDebounce';

interface DroppedTable {
  id: string;
  namespace: string;
  table_name: string;
  fqn: string;
  snapshot_id: number | null;
  dropped_at: string;
  dropped_by: string | null;
  restored_at: string | null;
  restored_by: string | null;
}

const PAGE_SIZE = 50;

export default function DroppedTablesPage() {
  const { t } = useTranslation();
  const qc = useQueryClient();
  const [includeRestored, setIncludeRestored] = useState(false);
  const [confirmRestore, setConfirmRestore] = useState<DroppedTable | null>(null);
  // ISS-34 — search by table name / FQN. Debounced 300ms; reset page when query changes.
  const [query, setQuery] = useState('');
  const debouncedQuery = useDebounce(query, 300);
  const [page, setPage] = useState(1);

  const { data, isLoading } = useQuery<DroppedTable[]>({
    queryKey: ['admin', 'dropped-tables', includeRestored],
    queryFn: async () => {
      const { data } = await api.get<DroppedTable[]>('/admin/dropped-tables', {
        params: { include_restored: includeRestored, limit: 200 },
      });
      return data;
    },
  });

  // ISS-34 — client-side filter + page slice. BE doesn't expose `q` or pagination
  // params, so we filter the full 200-row response in memory.
  const filtered = useMemo(() => {
    const q = debouncedQuery.trim().toLowerCase();
    if (!q) return data ?? [];
    return (data ?? []).filter(
      (r) =>
        r.table_name.toLowerCase().includes(q) ||
        r.fqn.toLowerCase().includes(q) ||
        r.namespace.toLowerCase().includes(q),
    );
  }, [data, debouncedQuery]);

  const totalPages = Math.max(1, Math.ceil(filtered.length / PAGE_SIZE));
  // Clamp page if filter shrinks result set below current page.
  const safePage = Math.min(page, totalPages);
  const pageRows = useMemo(
    () => filtered.slice((safePage - 1) * PAGE_SIZE, safePage * PAGE_SIZE),
    [filtered, safePage],
  );

  const onQueryChange = (next: string) => {
    setQuery(next);
    setPage(1);
  };

  const restore = useMutation({
    mutationFn: async (id: string) => {
      const { data } = await api.post<DroppedTable>(`/admin/dropped-tables/${id}/restore`);
      return data;
    },
    onSuccess: (r) => {
      toast.success(t('admin.droppedTables.restored', { fqn: r.fqn }));
      qc.invalidateQueries({ queryKey: ['admin', 'dropped-tables'] });
    },
    onError: (e: unknown) => toastApiError(e, t('admin.droppedTables.restoreFailed')),
  });

  return (
    <div className="space-y-4">
      <div className="flex items-start justify-between gap-4 flex-wrap">
        <div>
          <h2 className="text-xl font-semibold flex items-center gap-2">
            <Trash2 className="h-5 w-5" /> {t('admin.droppedTables.title')}
          </h2>
          <p className="text-sm text-muted-foreground">
            {t('admin.droppedTables.subtitle')}
          </p>
        </div>
        <Button
          variant="outline"
          size="sm"
          onClick={() => setIncludeRestored((v) => !v)}
        >
          {includeRestored ? t('admin.droppedTables.activeOnly') : t('admin.droppedTables.showRestored')}
        </Button>
      </div>

      <div className="flex items-center gap-3 flex-wrap">
        <Input
          value={query}
          onChange={(e) => onQueryChange(e.target.value)}
          placeholder={t('admin.droppedTables.searchPlaceholder')}
          className="max-w-md"
        />
        <span className="text-xs text-muted-foreground">
          {data ? t('admin.droppedTables.countLabel', { shown: filtered.length, total: data.length }) : ''}
        </span>
      </div>

      <div className="rounded-md border">
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead className="w-12">{t('admin.droppedTables.colStatus')}</TableHead>
              <TableHead>FQN</TableHead>
              <TableHead className="w-32">{t('admin.droppedTables.colSnapshot')}</TableHead>
              <TableHead className="w-40">{t('admin.droppedTables.colDroppedAt')}</TableHead>
              <TableHead className="w-40">{t('admin.droppedTables.colRestoredAt')}</TableHead>
              <TableHead className="w-24 text-right">{t('admin.droppedTables.colAction')}</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {isLoading &&
              Array.from({ length: 5 }).map((_, i) => (
                <TableRow key={i}>
                  {Array.from({ length: 6 }).map((__, c) => (
                    <TableCell key={c}><Skeleton className="h-4 w-full" /></TableCell>
                  ))}
                </TableRow>
              ))}
            {!isLoading && pageRows.length === 0 && (
              <TableRow>
                <TableCell colSpan={6} className="text-center text-sm text-muted-foreground py-12">
                  {debouncedQuery.trim()
                    ? t('admin.droppedTables.noMatch')
                    : t('admin.droppedTables.empty')}
                </TableCell>
              </TableRow>
            )}
            {!isLoading &&
              pageRows.map((row) => (
                <TableRow key={row.id}>
                  <TableCell>
                    {row.restored_at ? (
                      <Badge variant="muted" className="gap-1">
                        <RotateCcw className="h-3 w-3" /> {t('admin.droppedTables.statusRestored')}
                      </Badge>
                    ) : (
                      <Badge variant="warning" className="gap-1">
                        <Trash2 className="h-3 w-3" /> {t('admin.droppedTables.statusDropped')}
                      </Badge>
                    )}
                  </TableCell>
                  <TableCell>
                    <div className="flex items-center gap-1.5">
                      <Database className="h-3.5 w-3.5 text-muted-foreground" />
                      <code className="font-mono text-xs">{row.fqn}</code>
                      <CopyButton value={row.fqn} successToast={t('admin.droppedTables.fqnCopied')} />
                    </div>
                  </TableCell>
                  <TableCell>
                    {row.snapshot_id != null ? (
                      <code className="font-mono text-xs tabular text-muted-foreground">
                        {row.snapshot_id.toString().slice(0, 12)}
                      </code>
                    ) : (
                      <span className="text-xs text-muted-foreground">—</span>
                    )}
                  </TableCell>
                  <TableCell className="text-xs tabular text-muted-foreground">
                    {format(new Date(row.dropped_at), 'yyyy-MM-dd HH:mm:ss')}
                  </TableCell>
                  <TableCell className="text-xs tabular text-muted-foreground">
                    {row.restored_at
                      ? format(new Date(row.restored_at), 'yyyy-MM-dd HH:mm:ss')
                      : '—'}
                  </TableCell>
                  <TableCell className="text-right">
                    {!row.restored_at && (
                      <Button
                        variant="outline"
                        size="sm"
                        onClick={() => setConfirmRestore(row)}
                        disabled={restore.isPending && restore.variables === row.id}
                      >
                        <RotateCcw className="h-3.5 w-3.5 mr-1" /> {t('admin.droppedTables.restore')}
                      </Button>
                    )}
                  </TableCell>
                </TableRow>
              ))}
          </TableBody>
        </Table>
      </div>

      {totalPages > 1 && (
        <div className="flex items-center justify-end gap-2">
          <Button
            variant="outline"
            size="sm"
            disabled={safePage <= 1}
            onClick={() => setPage((p) => Math.max(1, p - 1))}
          >
            <ChevronLeft className="h-4 w-4 mr-1" />
            {t('admin.common.prev')}
          </Button>
          <span className="text-xs text-muted-foreground tabular px-2">
            {t('admin.common.pageOf', { page: safePage, total: totalPages })}
          </span>
          <Button
            variant="outline"
            size="sm"
            disabled={safePage >= totalPages}
            onClick={() => setPage((p) => Math.min(totalPages, p + 1))}
          >
            {t('admin.common.next')}
            <ChevronRight className="h-4 w-4 ml-1" />
          </Button>
        </div>
      )}

      <ConfirmDialog
        open={confirmRestore !== null}
        onOpenChange={(o) => !o && setConfirmRestore(null)}
        title={t('admin.droppedTables.confirmRestoreTitle')}
        description={
          confirmRestore
            ? t('admin.droppedTables.confirmRestoreDesc', { fqn: confirmRestore.fqn })
            : ''
        }
        confirmLabel={t('admin.droppedTables.restore')}
        onConfirm={() => {
          if (confirmRestore) {
            restore.mutate(confirmRestore.id);
            setConfirmRestore(null);
          }
        }}
      />
    </div>
  );
}
