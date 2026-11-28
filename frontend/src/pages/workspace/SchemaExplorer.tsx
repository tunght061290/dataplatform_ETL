// Schema Explorer (left panel).
//
// Queries both Iceberg (raw zone) and StarRocks internal (mart zone) so all
// medallion layers are visible. Row format: [src, schema, table, col, dtype].
// src='iceberg' → qualify as iceberg_catalog.<schema>.<table>
// src='starrocks' → qualify as <schema>.<table>
//
// RBAC: business role sees only 'mart' (curated transform output); all other
// roles (admin/de/da) see both 'raw' and 'mart'. Query-level masking (row/col)
// still applies regardless of what's visible in the browser.
// [2026-05-29] Refactored for dual-catalog + role-based schema filter.
import { useEffect, useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { ChevronDown, ChevronRight, Database, Lock, RefreshCw, Table2 } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { ScrollArea } from '@/components/ui/scroll-area';
import { Skeleton } from '@/components/ui/skeleton';
import { Tooltip, TooltipContent, TooltipProvider, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { extractApiError } from '@/lib/apiError';
import { useQueryExecute } from '@/hooks/useQuery';
import { useAuthStore } from '@/stores/authStore';
import { isPiiColumn, schemaIntrospectSql } from './constants';
import { useIngestNamespaces } from '@/hooks/useAppConfig';

interface ColumnNode {
  name: string;
  type: string;
}
interface TableNode {
  name: string;
  columns: ColumnNode[];
}
interface SchemaNode {
  name: string;
  tables: TableNode[];
  /** 'iceberg' → prefix SELECT with iceberg_catalog.<schema>
   *  'starrocks' → prefix with <schema> only (StarRocks internal) */
  src: 'iceberg' | 'starrocks';
}

/** Table ref chèn vào editor. [2026-06-11] Dùng dạng NGẮN `<schema>.<table>`
 *  cho cả iceberg lẫn starrocks — user không cần biết iceberg_catalog. Backend
 *  /query/execute expand `raw.x` → `iceberg_catalog.raw.x` (expand_short_iceberg_refs);
 *  `mart.x` chạy thẳng vì default_catalog là current. */
function tableRef(schema: SchemaNode, table: string): string {
  return `${schema.name}.${table}`;
}

interface Props {
  onInsertSql: (sql: string) => void;
  /** Phát ra schema tree mỗi khi load thành công — dùng cho autocomplete A8 */
  onSchemaLoad?: (tree: SchemaNode[]) => void;
}

export default function SchemaExplorer({ onInsertSql, onSchemaLoad }: Props) {
  const { t } = useTranslation();
  const exec = useQueryExecute();
  const user = useAuthStore((s) => s.user);
  const [tree, setTree] = useState<SchemaNode[]>([]);
  const [expandedSchemas, setExpandedSchemas] = useState<Set<string>>(new Set());
  const [expandedTables, setExpandedTables] = useState<Set<string>>(new Set());
  const [filter, setFilter] = useState('');
  const [error, setError] = useState<string | null>(null);

  // RBAC: business role sees only mart (curated output), not raw (landing zone).
  const isBusinessOnly = user?.roles?.includes('business') && !user.roles.some(
    (r) => ['admin', 'de', 'da'].includes(r),
  );
  // Ingest namespaces (`raw_daily`, legacy `raw`) from the app config.
  const ingestNs = useIngestNamespaces();

  const refresh = async (silent = false) => {
    setError(null);
    try {
      const res = await exec.mutateAsync({ sql: schemaIntrospectSql(ingestNs), database: 'datalake' });
      // Row format: [src, schema, table, col, dtype] — 5 columns (SCHEMA_INTROSPECT_SQL).
      // src='iceberg' or 'starrocks'. Key = `${src}:${schema}` to keep
      // iceberg:mart and starrocks:mart as separate nodes (different SQL prefix).
      type NodeKey = string; // `${src}:${schema}`
      const map = new Map<NodeKey, { src: 'iceberg' | 'starrocks'; schema: string; tables: Map<string, ColumnNode[]> }>();

      for (const row of res.rows) {
        const [srcRaw, schema, table, col, dtype] = row as [string, string, string, string, string];
        const src = srcRaw === 'iceberg' ? 'iceberg' : 'starrocks' as const;
        // RBAC: business-only users see only mart (curated output), not raw.
        if (isBusinessOnly && ingestNs.includes(schema)) continue;
        const key: NodeKey = `${src}:${schema}`;
        if (!map.has(key)) map.set(key, { src, schema, tables: new Map() });
        const entry = map.get(key)!;
        if (!entry.tables.has(table)) entry.tables.set(table, []);
        // [2026-06-02] Iceberg part chỉ trả tên bảng (col rỗng — xem
        // SCHEMA_INTROSPECT_SQL): vẫn tạo node bảng nhưng KHÔNG push cột rỗng.
        if (col) entry.tables.get(table)!.push({ name: col, type: dtype });
      }

      const built: SchemaNode[] = [];
      for (const { src, schema, tables } of map.values()) {
        const tableNodes: TableNode[] = [];
        for (const [t, cols] of tables) tableNodes.push({ name: t, columns: cols });
        tableNodes.sort((a, b) => a.name.localeCompare(b.name));
        // Only include schemas that have tables — empty schemas are hidden.
        if (tableNodes.length > 0) built.push({ name: schema, src, tables: tableNodes });
      }
      // Sort: iceberg before starrocks, then alphabetically within each.
      built.sort((a, b) => {
        if (a.src !== b.src) return a.src === 'iceberg' ? -1 : 1;
        return a.name.localeCompare(b.name);
      });
      setTree(built);
      onSchemaLoad?.(built);
      // Auto-expand raw + mart.
      const auto = new Set<string>();
      for (const s of built) if ([...ingestNs, 'mart'].includes(s.name)) auto.add(`${s.src}:${s.name}`);
      setExpandedSchemas(auto);
    } catch (e: unknown) {
      // [M11-M2 audit round 3] Suppress error toast when abort is due to
      // component unmount (user navigated away). The AbortError / CanceledError
      // would otherwise appear as a stale toast on a different page.
      const err = e as { code?: string; name?: string };
      if (err.name === 'AbortError' || err.name === 'CanceledError' || err.code === 'ERR_CANCELED') return;
      if (silent) return;
      const raw = extractApiError(e, '');
      setError(raw === 'canceled' || !raw ? t('workspace.schemaLoadFailed') : raw);
    }
  };

  // Re-list once the app config names the ingest namespace (it loads after
  // mount; until then only legacy `raw` is known).
  const ingestKey = ingestNs.join(',');
  useEffect(() => {
    void refresh(true);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [ingestKey]);

  const filtered = useMemo(() => {
    if (!filter.trim()) return tree;
    const q = filter.toLowerCase();
    return tree
      .map((s) => ({
        ...s,
        tables: s.tables.filter(
          (t) =>
            t.name.toLowerCase().includes(q) ||
            t.columns.some((c) => c.name.toLowerCase().includes(q)),
        ),
      }))
      .filter((s) => s.tables.length > 0);
  }, [tree, filter]);

  // toggleSchema key = `${src}:${schema}` to distinguish iceberg:mart vs starrocks:mart.
  const toggleSchema = (schemaKey: string) =>
    setExpandedSchemas((prev) => {
      const n = new Set(prev);
      if (n.has(schemaKey)) n.delete(schemaKey);
      else n.add(schemaKey);
      return n;
    });

  const toggleTable = (key: string) =>
    setExpandedTables((prev) => {
      const n = new Set(prev);
      if (n.has(key)) n.delete(key);
      else n.add(key);
      return n;
    });

  // [2026-05-29] Use tableRef() helper to choose correct catalog prefix per source.
  const insertSelectStar = (schema: SchemaNode, table: string) =>
    onInsertSql(`SELECT * FROM ${tableRef(schema, table)} LIMIT 100`);

  return (
    <TooltipProvider delayDuration={300}>
      <div className="flex h-full flex-col border-r bg-card">
        <div className="flex items-center justify-between border-b px-3 py-2">
          <div className="flex items-center gap-2 text-sm font-medium">
            <Database className="h-4 w-4" />
            <span>datalake</span>
          </div>
          <Button
            variant="ghost"
            size="icon"
            className="h-7 w-7"
            onClick={() => void refresh(false)}
            disabled={exec.isPending}
            aria-label={t('workspace.refreshSchema', 'Tải lại schema')}
          >
            <RefreshCw className={cn('h-4 w-4', exec.isPending && 'animate-spin')} />
          </Button>
        </div>

        <div className="border-b p-2">
          <Input
            value={filter}
            onChange={(e) => setFilter(e.target.value)}
            placeholder={t('workspace.filterPlaceholder')}
            className="h-8 text-xs"
          />
        </div>

        <ScrollArea className="flex-1">
          {error && <div className="p-3 text-xs text-destructive">{error}</div>}
          {!error && exec.isPending && tree.length === 0 && (
            <div className="space-y-2 p-3">
              <Skeleton className="h-4 w-32" />
              <Skeleton className="h-4 w-24" />
              <Skeleton className="h-4 w-28" />
            </div>
          )}
          {!error && !exec.isPending && filtered.length === 0 && (
            <div className="p-3 text-xs text-muted-foreground">
              {t('workspace.schemaEmpty')}
            </div>
          )}

          <ul className="px-1 py-1 text-sm">
            {filtered.map((s) => {
              // Compound key distinguishes iceberg:mart vs starrocks:mart.
              const schemaKey = `${s.src}:${s.name}`;
              // Label: add "(mart)" badge when both iceberg+SR have same schema name.
              const hasDuplicate = filtered.filter((x) => x.name === s.name).length > 1;
              const label = hasDuplicate
                ? `${s.name} (${s.src === 'iceberg' ? 'Iceberg' : 'SR'})`
                : s.name;
              return (
              <li key={schemaKey}>
                <button
                  type="button"
                  onClick={() => toggleSchema(schemaKey)}
                  className="flex w-full items-center gap-1 rounded px-2 py-1 text-left hover:bg-accent"
                >
                  {expandedSchemas.has(schemaKey) ? (
                    <ChevronDown className="h-3 w-3" />
                  ) : (
                    <ChevronRight className="h-3 w-3" />
                  )}
                  <span className="font-medium">{label}</span>
                  <span className="ml-auto text-xs text-muted-foreground">{s.tables.length}</span>
                </button>
                {expandedSchemas.has(schemaKey) && (
                  <ul className="ml-4">
                    {s.tables.map((tbl) => {
                      const key = `${schemaKey}.${tbl.name}`;
                      return (
                        <li key={key} className="group">
                          <div className="flex items-center gap-1">
                            <button
                              type="button"
                              onClick={() => toggleTable(key)}
                              className="flex flex-1 items-center gap-1 rounded px-2 py-1 text-left hover:bg-accent"
                              onDoubleClick={() => insertSelectStar(s, tbl.name)}
                              title="Double-click → SELECT * FROM ..."
                            >
                              {expandedTables.has(key) ? (
                                <ChevronDown className="h-3 w-3" />
                              ) : (
                                <ChevronRight className="h-3 w-3" />
                              )}
                              <Table2 className="h-3.5 w-3.5 text-muted-foreground" />
                              <span className="truncate">{tbl.name}</span>
                            </button>
                          </div>
                          {expandedTables.has(key) && (
                            <ul className="ml-7 border-l pl-2">
                              {tbl.columns.map((c) => (
                                <li
                                  key={c.name}
                                  className="flex items-center gap-1.5 py-0.5 text-xs"
                                  onDoubleClick={() => onInsertSql(c.name)}
                                  title={t('workspace.doubleClickInsertCol')}
                                >
                                  {isPiiColumn(c.name) ? (
                                    <Tooltip>
                                      <TooltipTrigger asChild>
                                        <Lock className="h-3 w-3 text-amber-500" />
                                      </TooltipTrigger>
                                      <TooltipContent>{t('workspace.piiGuess', 'Có thể là dữ liệu cá nhân (đoán theo tên cột)')}</TooltipContent>
                                    </Tooltip>
                                  ) : (
                                    <span className="inline-block w-3" />
                                  )}
                                  <span className="truncate">{c.name}</span>
                                  <span className="ml-auto truncate text-muted-foreground">
                                    {c.type}
                                  </span>
                                </li>
                              ))}
                            </ul>
                          )}
                        </li>
                      );
                    })}
                  </ul>
                )}
              </li>
              );
            })}
          </ul>
        </ScrollArea>
      </div>
    </TooltipProvider>
  );
}
