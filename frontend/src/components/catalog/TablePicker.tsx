import { useEffect, useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { ChevronLeft, ChevronRight, Loader2, Search } from 'lucide-react';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { Checkbox } from '@/components/ui/checkbox';
import { Button } from '@/components/ui/button';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { ScrollArea } from '@/components/ui/scroll-area';
import { Badge } from '@/components/ui/badge';
import { useCatalogSchemas, useCatalogTables } from '@/hooks/useCatalog';
import { useConnection } from '@/hooks/useConnections';
import SourceObjectLookup from '@/components/catalog/SourceObjectLookup';

export interface PickedTable {
  schema: string;
  table: string;
  /** [OpenSpec 011] Set when this row is several source tables into one target. */
  sourceSet?: import('@/types/pipeline').SourceSetConfig;
  /** The target such a row loads into (named by the business, not derived). */
  sinkTable?: string;
  /** Members found by the last preview, for display. */
  memberCount?: number;
}

interface Props {
  connectionId: string;
  selected: PickedTable[];
  onChange: (next: PickedTable[]) => void;
  pageSize?: number;
}

const key = (t: PickedTable) => `${t.schema}.${t.table}`;

// [D-032/D-033] TablePicker — read source_table_cache only, NEVER hit source.
// Server-side filter (schema + search) + pagination. Cross-page selection
// preserved via controlled `selected` prop.
export default function TablePicker({
  connectionId,
  selected,
  onChange,
  pageSize = 50,
}: Props) {
  const { t } = useTranslation();
  const [schema, setSchema] = useState<string | undefined>();
  const [search, setSearch] = useState('');
  const [debounced, setDebounced] = useState('');
  const [page, setPage] = useState(1);

  useEffect(() => {
    const h = setTimeout(() => setDebounced(search.trim()), 300);
    return () => clearTimeout(h);
  }, [search]);

  // Reset to page 1 when filter changes
  useEffect(() => {
    setPage(1);
  }, [schema, debounced]);

  const schemasQ = useCatalogSchemas(connectionId);
  // Lookup by name reads the Oracle dictionary; other sources crawl fast.
  const isOracle = useConnection(connectionId).data?.db_type === 'oracle';
  const tablesQ = useCatalogTables(connectionId, {
    schema,
    search: debounced || undefined,
    page,
    page_size: pageSize,
  });

  const selectedKeys = useMemo(() => new Set(selected.map(key)), [selected]);

  const toggle = (row: PickedTable) => {
    const k = key(row);
    if (selectedKeys.has(k)) {
      onChange(selected.filter((s) => key(s) !== k));
    } else {
      onChange([...selected, row]);
    }
  };

  const items = tablesQ.data?.items ?? [];
  const total = tablesQ.data?.total ?? 0;
  const pages = tablesQ.data?.pages ?? 0;

  const allOnPageSelected =
    items.length > 0 && items.every((it) => selectedKeys.has(`${it.schema_name}.${it.table_name}`));
  const togglePage = () => {
    const rows: PickedTable[] = items.map((it) => ({
      schema: it.schema_name,
      table: it.table_name,
    }));
    if (allOnPageSelected) {
      const rowKeys = new Set(rows.map(key));
      onChange(selected.filter((s) => !rowKeys.has(key(s))));
    } else {
      const merged = [...selected];
      for (const r of rows) {
        if (!selectedKeys.has(key(r))) merged.push(r);
      }
      onChange(merged);
    }
  };

  const schemas = schemasQ.data?.schemas ?? [];
  const cacheEmpty = schemasQ.data?.cache_total === 0;

  return (
    <div className="space-y-2">
      <div className="flex items-end gap-2">
        <div className="w-48">
          <Label className="text-xs">{t('catalog.schema')}</Label>
          <Select
            value={schema ?? '__all__'}
            onValueChange={(v) => setSchema(v === '__all__' ? undefined : v)}
          >
            <SelectTrigger>
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value="__all__">{t('catalog.allSchemas')}</SelectItem>
              {schemas.map((s) => (
                <SelectItem key={s} value={s}>
                  {s}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </div>
        <div className="flex-1">
          <Label className="text-xs">{t('catalog.search')}</Label>
          <div className="relative">
            <Search className="pointer-events-none absolute left-2 top-1/2 h-4 w-4 -translate-y-1/2 text-muted-foreground" />
            <Input
              className="pl-7"
              placeholder={t('catalog.searchPlaceholder')}
              value={search}
              onChange={(e) => setSearch(e.target.value)}
            />
          </div>
        </div>
        {/* CatalogRefreshButton moved to CatalogStatusWidget (D-038, 3.7a):
            picker only consumes cache; refresh lives on connection-level. */}
      </div>

      {cacheEmpty && !schemasQ.isLoading && (
        <div className="rounded-md border border-dashed p-4 text-center text-sm text-muted-foreground">
          {t('catalog.cacheEmpty')}
        </div>
      )}

      <ScrollArea className="h-64 rounded-md border">
        {tablesQ.isLoading ? (
          <div className="flex h-full items-center justify-center py-8 text-muted-foreground">
            <Loader2 className="mr-2 h-4 w-4 animate-spin" />
            {t('common.loading')}
          </div>
        ) : items.length === 0 ? (
          <div className="px-3 py-6 text-center text-sm text-muted-foreground">
            {t('catalog.noTables')}
          </div>
        ) : (
          <div>
            <div className="sticky top-0 z-10 flex items-center gap-2 border-b bg-muted/60 px-3 py-1.5 text-xs">
              <Checkbox
                checked={allOnPageSelected}
                onCheckedChange={togglePage}
                aria-label={t('catalog.selectPage')}
              />
              <span className="font-medium">{t('catalog.selectPage')}</span>
              <span className="ml-auto text-muted-foreground">
                {t('catalog.totalRows', { count: total })}
              </span>
            </div>
            {items.map((row) => {
              const k = `${row.schema_name}.${row.table_name}`;
              const checked = selectedKeys.has(k);
              return (
                <label
                  key={row.id}
                  className="flex cursor-pointer items-center gap-2 px-3 py-1.5 text-sm hover:bg-accent/40"
                >
                  <Checkbox
                    checked={checked}
                    onCheckedChange={() =>
                      toggle({ schema: row.schema_name, table: row.table_name })
                    }
                  />
                  <span className="font-mono">
                    {row.schema_name}.<span className="font-semibold">{row.table_name}</span>
                  </span>
                  {row.object_type === 'VIEW' ? (
                    <Badge
                      variant="outline"
                      className="ml-auto px-1.5 py-0 text-[10px]"
                      title={
                        row.source_object_status && row.source_object_status !== 'VALID'
                          ? t('catalog.viewInvalid')
                          : t('catalog.viewHint')
                      }
                    >
                      {t('catalog.viewBadge')}
                      {row.source_object_status && row.source_object_status !== 'VALID'
                        ? ` · ${row.source_object_status}`
                        : ''}
                    </Badge>
                  ) : (
                    // Oracle without optimizer statistics reports 0 for every
                    // table, so "~0 rows" read as "empty" on tables holding
                    // thousands of rows. Zero means "unknown" here.
                    <span
                      className="ml-auto text-xs tabular-nums text-muted-foreground"
                      title={row.row_count_est ? undefined : 'Nguồn chưa có thống kê số dòng cho bảng này'}
                    >
                      {row.row_count_est ? `~${row.row_count_est.toLocaleString('vi-VN')} dòng` : '—'}
                    </span>
                  )}
                </label>
              );
            })}
          </div>
        )}
      </ScrollArea>

      {isOracle && (
        <SourceObjectLookup
          connectionId={connectionId}
          onFound={(row) => {
            const picked = { schema: row.schema_name, table: row.table_name };
            if (!selectedKeys.has(key(picked))) onChange([...selected, picked]);
            setSchema(row.schema_name);
            setSearch(row.table_name);
          }}
        />
      )}

      <div className="flex items-center justify-between text-xs">
        <span className="text-muted-foreground">
          {t('catalog.selectedCount', { count: selected.length })}
        </span>
        {pages > 1 && (
          <div className="flex items-center gap-2">
            {/* Icon-only: "Quay lại / Tiếp" here read as the wizard's own
                navigation buttons sitting right below. */}
            <Button
              size="icon"
              variant="ghost"
              className="h-8 w-8"
              disabled={page <= 1}
              onClick={() => setPage((p) => Math.max(1, p - 1))}
              aria-label="Trang trước"
              title="Trang trước"
            >
              <ChevronLeft className="h-4 w-4" />
            </Button>
            <span className="tabular-nums text-muted-foreground">
              Trang {page} / {pages}
            </span>
            <Button
              size="icon"
              variant="ghost"
              className="h-8 w-8"
              disabled={page >= pages}
              onClick={() => setPage((p) => Math.min(pages, p + 1))}
              aria-label="Trang sau"
              title="Trang sau"
            >
              <ChevronRight className="h-4 w-4" />
            </Button>
          </div>
        )}
      </div>
    </div>
  );
}
