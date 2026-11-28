// Results panel — bảng kết quả + status bar + menu Export.
// Virtualized via @tanstack/react-virtual khi rows > 200 (J-D virtual scroll).
//
// A1 (2026-05-16) — multi-result tab strip phía trên panel. Mỗi lần Run sẽ
// push một ResultEntry mới; user có thể chuyển giữa các lần chạy mà không
// mất kết quả cũ (Snowsight pattern: "Run history" của worksheet).
// A4 (2026-05-16) — column header dropdown: Sort asc/desc, Hide column.
import { useEffect, useMemo, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useVirtualizer } from '@tanstack/react-virtual';
import {
  Activity,
  AlertTriangle,
  ArrowDown,
  ArrowUp,
  ArrowUpDown,
  BarChart3,
  ChevronDown,
  Download,
  EyeOff,
  FileJson,
  FileSpreadsheet,
  FileText,
  Filter,
  Loader2,
  Lock,
  Table2,
  X,
} from 'lucide-react';
import { Input } from '@/components/ui/input';
import { Button } from '@/components/ui/button';
import ResultChart from './ResultChart';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { ScrollArea } from '@/components/ui/scroll-area';
import { Badge } from '@/components/ui/badge';
import { useAuthStore } from '@/stores/authStore';
import type { ExportFormat, QueryExecuteResponse } from '@/types/query';
import { cn } from '@/lib/utils';
import { ColumnTypeIconSmart } from './columnTypeIcon';
import { hasRole } from '@/lib/roles';
import { formatAppDateTime } from '@/lib/formatters';
import { toast } from 'sonner';
import { safeClipboardWrite } from '@/lib/utils';

/** Format relative time như Snowsight: "just now" / "5m ago" / "2h ago" / date. */
function relTime(ts: number): string {
  const diff = Date.now() - ts;
  if (diff < 5_000) return 'just now';
  if (diff < 60_000) return `${Math.round(diff / 1000)}s ago`;
  if (diff < 3_600_000) return `${Math.round(diff / 60_000)}m ago`;
  if (diff < 86_400_000) return `${Math.round(diff / 3_600_000)}h ago`;
  return formatAppDateTime(ts);
}

export interface ResultEntry {
  id: string;
  /** SQL snippet đã chạy — để hiển thị title hover */
  sql: string;
  result: QueryExecuteResponse | null;
  error: string | null;
  ranAt: number;
  label: string;
}

interface Props {
  /** Nếu `results` được cung cấp → ưu tiên multi-result mode (A1). */
  results?: ResultEntry[];
  activeResultId?: string | null;
  onSelectResult?: (id: string) => void;
  onCloseResult?: (id: string) => void;
  /** Single-result fallback (legacy). Nếu `results` rỗng, dùng các props sau. */
  result?: QueryExecuteResponse | null;
  error?: string | null;
  isPending: boolean;
  onExport: (fmt: ExportFormat) => void;
  exporting: boolean;
  /** S6 — nút × ở header → dismiss toàn bộ result panel của tab hiện tại. */
  onCloseAllResults?: () => void;
  /** Mở Query Profile (StarRocks EXPLAIN) — chỉ hiện khi có result. */
  onShowProfile?: () => void;
}

const ROW_HEIGHT = 28;
const VIRTUAL_THRESHOLD = 200;

function fmtCell(v: unknown): string {
  if (v === null || v === undefined) return '';
  if (typeof v === 'object') return JSON.stringify(v);
  return String(v);
}

/** NULL must look different from an empty string (both rendered blank). */
function CellValue({ v }: { v: unknown }) {
  if (v === null || v === undefined) {
    return <span className="italic text-muted-foreground/70">NULL</span>;
  }
  const text = fmtCell(v);
  if (text === '') return <span className="text-muted-foreground/50">""</span>;
  return <>{text}</>;
}

/** Double-click a cell to copy its raw value. */
async function copyCell(v: unknown) {
  const ok = await safeClipboardWrite(v === null || v === undefined ? 'NULL' : fmtCell(v));
  if (ok) toast.success('Đã sao chép giá trị ô');
}

export default function ResultsPanel({
  results,
  activeResultId,
  onSelectResult,
  onCloseResult,
  result: legacyResult,
  error: legacyError,
  isPending,
  onExport,
  exporting,
  onCloseAllResults,
  onShowProfile,
}: Props) {
  const { t } = useTranslation();
  const canExport = hasRole(useAuthStore((s) => s.user), 'admin', 'de', 'da');

  // Resolve active result from multi-tab mode or fall back to legacy single result.
  const activeEntry = useMemo(() => {
    if (results && results.length > 0) {
      return results.find((r) => r.id === activeResultId) ?? results[results.length - 1];
    }
    return null;
  }, [results, activeResultId]);

  const result = activeEntry ? activeEntry.result : legacyResult ?? null;
  const error = activeEntry ? activeEntry.error : legacyError ?? null;

  // W3 — Column filter (cross-row substring match, case-insensitive). Snowsight
  // pattern: "search in results" stays on top of the grid, doesn't re-query the
  // server. We filter pre-render so virtual-grid count stays accurate.
  const [filter, setFilter] = useState('');
  // W6 — Table | Chart view toggle
  const [view, setView] = useState<'table' | 'chart'>('table');
  // A4 — per-column sort. Click header → cycle: none → asc → desc → none.
  // Sort áp dụng SAU filter để giữ thứ tự nhất quán cho cả virtualized lẫn
  // normal grid (đều render từ `displayRows`).
  const [sortCol, setSortCol] = useState<number | null>(null);
  const [sortDir, setSortDir] = useState<'asc' | 'desc'>('asc');
  // A4 — hidden columns (index set). Reset khi đổi active result để tránh
  // ẩn nhầm cột của result khác.
  const [hiddenCols, setHiddenCols] = useState<Set<number>>(new Set());
  useEffect(() => {
    setHiddenCols(new Set());
    setSortCol(null);
  }, [activeEntry?.id]);

  const toggleColHidden = (i: number) =>
    setHiddenCols((prev) => {
      const n = new Set(prev);
      if (n.has(i)) n.delete(i);
      else n.add(i);
      return n;
    });
  const showAllCols = () => setHiddenCols(new Set());

  const setSort = (i: number, dir: 'asc' | 'desc' | null) => {
    if (dir === null) {
      setSortCol(null);
      return;
    }
    setSortCol(i);
    setSortDir(dir);
  };

  const cycleSort = (i: number) => {
    if (sortCol !== i) {
      setSortCol(i);
      setSortDir('asc');
      return;
    }
    if (sortDir === 'asc') {
      setSortDir('desc');
      return;
    }
    // desc → reset
    setSortCol(null);
  };

  const filtered = useMemo(() => {
    if (!result) return null;
    const q = filter.trim().toLowerCase();
    if (!q) return result.rows;
    return result.rows.filter((r) =>
      r.some((cell) => fmtCell(cell).toLowerCase().includes(q)),
    );
  }, [result, filter]);

  const displayRows = useMemo(() => {
    if (!filtered) return null;
    if (sortCol === null) return filtered;
    const dir = sortDir === 'asc' ? 1 : -1;
    // Type-aware: số sort number, còn lại sort string. null/undef → cuối luôn.
    const isNumericCol =
      result?.columns[sortCol] &&
      /int|float|double|decimal|numeric|number|bigint|real/i.test(result.columns[sortCol].type);
    return [...filtered].sort((a, b) => {
      const va = a[sortCol];
      const vb = b[sortCol];
      if (va === null || va === undefined) return 1;
      if (vb === null || vb === undefined) return -1;
      if (isNumericCol) {
        const na = Number(va);
        const nb = Number(vb);
        if (Number.isFinite(na) && Number.isFinite(nb)) return (na - nb) * dir;
      }
      return String(va).localeCompare(String(vb)) * dir;
    });
  }, [filtered, sortCol, sortDir, result]);

  // A1 — Strip header (result tabs). Render BEFORE early-returns để vẫn thấy
  // các lần chạy trước khi query mới đang loading.
  const resultStrip =
    results && results.length > 0 ? (
      <div className="flex shrink-0 items-center gap-1 border-b bg-muted/20 px-2 py-1 overflow-x-auto">
        <span className="text-[10px] uppercase tracking-wide text-muted-foreground shrink-0 pr-1">
          {t('workspace.results.runsLabel')}
        </span>
        {results.map((r) => {
          const active = r.id === activeEntry?.id;
          const ok = r.result != null && !r.error;
          return (
            <div
              key={r.id}
              onClick={() => onSelectResult?.(r.id)}
              className={cn(
                'group flex items-center gap-1.5 rounded border px-2 py-0.5 text-[11px] cursor-pointer shrink-0',
                active
                  ? 'bg-background border-border'
                  : 'bg-transparent border-transparent text-muted-foreground hover:bg-accent',
              )}
              title={r.sql.slice(0, 200)}
            >
              <span className={cn(ok ? 'text-emerald-600' : 'text-destructive')}>
                {ok ? '✓' : '✕'}
              </span>
              <span>{r.label}</span>
              {r.result && (
                <span className="text-[10px] text-muted-foreground tabular-nums">
                  {r.result.row_count.toLocaleString()}r·{r.result.duration_ms}ms
                </span>
              )}
              {onCloseResult && results.length > 1 && (
                <X
                  className="h-3 w-3 opacity-40 hover:opacity-100"
                  onClick={(e) => {
                    e.stopPropagation();
                    onCloseResult(r.id);
                  }}
                />
              )}
            </div>
          );
        })}
      </div>
    ) : null;

  if (isPending) {
    return (
      <div className="flex h-full flex-col">
        {resultStrip}
        <div className="flex flex-1 items-center justify-center text-sm text-muted-foreground">
          <Loader2 className="mr-2 h-4 w-4 animate-spin" /> {t('workspace.results.running')}
        </div>
      </div>
    );
  }

  if (error) {
    // Tách "mã lỗi: xxx" ra khỏi message chính để hiển thị riêng
    const errorCodeMatch = error.match(/\(mã lỗi:\s*([a-f0-9]+)\)\s*$/i);
    const errorCode = errorCodeMatch?.[1] ?? null;
    const mainMsg = errorCode
      ? error.slice(0, error.lastIndexOf(errorCodeMatch![0])).trim()
      : error;
    // Nhận diện SQL error (có "dòng X") để highlight khác infra error
    const isSqlError = /lỗi sql|dòng \d+|unknown column|unknown table|syntax error/i.test(mainMsg);
    const lineMatch = mainMsg.match(/dòng\s+(\d+)(?:,\s*cột\s*(\d+))?/i);
    return (
      <div className="flex h-full flex-col">
        {resultStrip}
        <div className="flex items-center gap-2 border-b bg-destructive/10 px-3 py-2 text-sm text-destructive">
          <AlertTriangle className="h-4 w-4 shrink-0" />
          <span className="font-medium">
            {isSqlError ? 'Lỗi SQL' : t('workspace.results.queryError')}
          </span>
          {lineMatch && (
            <span className="ml-1 rounded bg-destructive/20 px-1.5 py-0.5 font-mono text-xs">
              dòng {lineMatch[1]}{lineMatch[2] ? `, cột ${lineMatch[2]}` : ''}
            </span>
          )}
          {errorCode && (
            <span
              className="ml-auto font-mono text-[10px] text-destructive/60 select-all"
              title="Mã lỗi — dùng để tra log khi báo ops"
            >
              #{errorCode}
            </span>
          )}
        </div>
        <ScrollArea className="flex-1">
          <pre className="whitespace-pre-wrap p-3 text-xs text-destructive">{mainMsg}</pre>
        </ScrollArea>
      </div>
    );
  }

  if (!result) {
    return (
      <div className="flex h-full flex-col">
        {resultStrip}
        <div className="flex flex-1 items-center justify-center text-sm text-muted-foreground">
          {t('workspace.results.emptyPrefix')} <kbd className="mx-1 rounded border px-1">Ctrl</kbd>+
          <kbd className="ml-1 rounded border px-1">Enter</kbd> {t('workspace.results.emptySuffix')}
        </div>
      </div>
    );
  }

  const visibleColIdx = result.columns.map((_, i) => i).filter((i) => !hiddenCols.has(i));

  return (
    <div className="flex h-full flex-col">
      {resultStrip}
      {/* S6 — Snowsight-style header "Results (just now) ×" */}
      {activeEntry && (
        <div className="flex shrink-0 items-center gap-2 border-b bg-card px-3 py-1.5">
          <span className="text-xs font-medium">{t('workspace.results.resultsLabel')}</span>
          <span className="text-xs text-muted-foreground">
            ({relTime(activeEntry.ranAt)})
          </span>
          <div className="ml-auto flex items-center gap-0.5">
            {onShowProfile && activeEntry.result && (
              <Button
                variant="ghost"
                size="sm"
                className="h-6 px-2 text-xs"
                onClick={onShowProfile}
                title="Xem kế hoạch thực thi StarRocks"
              >
                <Activity className="mr-1 h-3 w-3" /> Profile
              </Button>
            )}
            {onCloseAllResults && (
              <Button
                variant="ghost"
                size="icon"
                className="h-5 w-5"
                onClick={onCloseAllResults}
                aria-label={t('workspace.results.closePanel')}
                title={t('workspace.results.closePanelTitle')}
              >
                <X className="h-3.5 w-3.5" />
              </Button>
            )}
          </div>
        </div>
      )}
      {/* Toolbar */}
      <div className="flex items-center justify-between border-b bg-muted/30 px-3 py-1.5 text-xs gap-2">
        <div className="flex items-center gap-3 flex-wrap">
          <span>
            <strong>{filtered?.length ?? result.row_count}</strong>
            {filter && filtered && filtered.length !== result.row_count && (
              <span className="text-muted-foreground"> / {result.row_count}</span>
            )}{' '}
            rows
          </span>
          <span>•</span>
          <span>{result.duration_ms}ms</span>
          {result.tables_accessed.length > 0 && (
            <>
              <span>•</span>
              <span className="text-muted-foreground">
                Tables: {result.tables_accessed.join(', ')}
              </span>
            </>
          )}
          {result.auto_limit_applied && (
            <Badge variant="outline" className="border-amber-500 text-amber-600">
              <AlertTriangle className="mr-1 h-3 w-3" /> {t('workspace.results.limitApplied')}
            </Badge>
          )}
          {result.pii_masked && (
            <Badge variant="outline" className="border-amber-500 text-amber-600">
              <Lock className="mr-1 h-3 w-3" /> {t('workspace.results.piiMasked')}
            </Badge>
          )}
          {hiddenCols.size > 0 && (
            <button
              type="button"
              onClick={showAllCols}
              className="inline-flex items-center gap-1 rounded border border-dashed px-1.5 py-0.5 text-[10px] text-muted-foreground hover:bg-muted"
              title={t('workspace.results.unhideAllTitle')}
            >
              <EyeOff className="h-3 w-3" /> {t('workspace.results.hiddenCols', { count: hiddenCols.size })}
            </button>
          )}
        </div>
        <div className="flex items-center gap-2">
          {/* W6 — Table | Chart toggle */}
          <div className="inline-flex rounded-md border overflow-hidden">
            <button
              type="button"
              onClick={() => setView('table')}
              className={cn(
                'px-2 py-1 text-xs flex items-center gap-1',
                view === 'table'
                  ? 'bg-primary text-primary-foreground'
                  : 'bg-background hover:bg-muted',
              )}
            >
              <Table2 className="h-3 w-3" /> {t('workspace.results.tableView')}
            </button>
            <button
              type="button"
              onClick={() => setView('chart')}
              className={cn(
                'px-2 py-1 text-xs flex items-center gap-1 border-l',
                view === 'chart'
                  ? 'bg-primary text-primary-foreground'
                  : 'bg-background hover:bg-muted',
              )}
            >
              <BarChart3 className="h-3 w-3" /> {t('workspace.results.chartView')}
            </button>
          </div>

          {/* W3 — column filter */}
          <div className="relative">
            <Filter className="absolute left-2 top-1/2 -translate-y-1/2 h-3 w-3 text-muted-foreground pointer-events-none" />
            <Input
              value={filter}
              onChange={(e) => setFilter(e.target.value)}
              placeholder={t('workspace.results.filterPlaceholder')}
              className="h-7 w-44 pl-7 pr-7 text-xs"
            />
            {filter && (
              <button
                type="button"
                onClick={() => setFilter('')}
                className="absolute right-1 top-1/2 -translate-y-1/2 p-0.5 hover:bg-muted rounded"
                aria-label={t('workspace.results.clearFilter')}
              >
                <X className="h-3 w-3 text-muted-foreground" />
              </button>
            )}
          </div>
          {canExport ? (
            <DropdownMenu>
              <DropdownMenuTrigger asChild>
                <Button variant="outline" size="sm" className="h-7" disabled={exporting}>
                  {exporting ? (
                    <Loader2 className="mr-1 h-3.5 w-3.5 animate-spin" />
                  ) : (
                    <Download className="mr-1 h-3.5 w-3.5" />
                  )}
                  Export
                </Button>
              </DropdownMenuTrigger>
              <DropdownMenuContent align="end">
                <DropdownMenuItem onClick={() => onExport('csv')}>
                  <FileText className="mr-2 h-4 w-4" /> CSV
                </DropdownMenuItem>
                <DropdownMenuItem onClick={() => onExport('xlsx')}>
                  <FileSpreadsheet className="mr-2 h-4 w-4" /> Excel
                </DropdownMenuItem>
                <DropdownMenuItem onClick={() => onExport('json')}>
                  <FileJson className="mr-2 h-4 w-4" /> JSON
                </DropdownMenuItem>
              </DropdownMenuContent>
            </DropdownMenu>
          ) : (
            <span className="text-muted-foreground">{t('workspace.results.noExportPermission')}</span>
          )}
        </div>
      </div>

      {/* W6 — Chart view */}
      {view === 'chart' ? (
        <ResultChart result={result} rows={displayRows ?? result.rows} />
      ) : /* Grid — virtualize khi rows nhiều. Sort + filter pre-applied trong displayRows */
      (displayRows ?? result.rows).length > VIRTUAL_THRESHOLD ? (
        <VirtualizedGrid
          result={result}
          rows={displayRows ?? result.rows}
          sortCol={sortCol}
          sortDir={sortDir}
          onSort={cycleSort}
          visibleColIdx={visibleColIdx}
          onHide={toggleColHidden}
          onSortAsc={(i) => setSort(i, 'asc')}
          onSortDesc={(i) => setSort(i, 'desc')}
          onSortClear={(i) => setSort(i, null)}
        />
      ) : (
        // Native overflow-auto (2 chiều). Trước dùng Radix <ScrollArea> chỉ có
        // scrollbar DỌC → cột tràn phải bị clip, không kéo ngang được. Bảng bỏ
        // w-full + cột whitespace-nowrap → giữ bề rộng tự nhiên → tràn → cuộn
        // ngang. border-separate để cell sticky vẫn giữ viền. Cột "#" sticky
        // trái + header sticky trên (kiểu spreadsheet).
        <div className="flex-1 overflow-auto">
          <table className="min-w-full border-separate border-spacing-0 text-xs">
            <thead>
              <tr>
                <th className="sticky left-0 top-0 z-30 border-b border-r bg-muted px-2 py-1.5 text-right font-medium text-muted-foreground">
                  #
                </th>
                {visibleColIdx.map((i) => {
                  const c = result.columns[i];
                  const active = sortCol === i;
                  return (
                    <th
                      key={c.name}
                      className={cn(
                        'sticky top-0 z-20 border-b border-r bg-muted px-2 py-1.5 text-left font-medium select-none whitespace-nowrap',
                        c.is_pii && 'text-amber-600',
                      )}
                    >
                      <div className="flex items-center gap-1">
                        <button
                          type="button"
                          onClick={() => cycleSort(i)}
                          className="flex flex-1 items-center gap-1 cursor-pointer hover:underline"
                          title={t('workspace.results.clickToSort', { type: c.type })}
                        >
                          {c.is_pii && <Lock className="h-3 w-3" />}
                          <ColumnTypeIconSmart type={c.type} name={c.name} />
                          <span>{c.name}</span>
                          {active ? (
                            sortDir === 'asc' ? (
                              <ArrowUp className="h-3 w-3 text-primary" />
                            ) : (
                              <ArrowDown className="h-3 w-3 text-primary" />
                            )
                          ) : (
                            <ArrowUpDown className="h-3 w-3 opacity-30" />
                          )}
                        </button>
                        <ColumnMenu
                          active={active}
                          sortDir={sortDir}
                          onSortAsc={() => setSort(i, 'asc')}
                          onSortDesc={() => setSort(i, 'desc')}
                          onSortClear={() => setSort(i, null)}
                          onHide={() => toggleColHidden(i)}
                        />
                      </div>
                    </th>
                  );
                })}
              </tr>
            </thead>
            <tbody>
              {(displayRows ?? result.rows).length === 0 && (
                <tr>
                  <td
                    colSpan={visibleColIdx.length + 1}
                    className="px-3 py-6 text-center text-muted-foreground"
                  >
                    {filter ? t('workspace.results.noMatch', { filter }) : t('workspace.results.noData')}
                  </td>
                </tr>
              )}
              {(displayRows ?? result.rows).map((row, i) => (
                <tr key={i} className="group hover:bg-accent/40">
                  <td className="sticky left-0 z-10 border-b border-r bg-background px-2 py-1 text-right text-muted-foreground tabular-nums group-hover:bg-accent/40">
                    {i + 1}
                  </td>
                  {visibleColIdx.map((j) => (
                    <td
                      key={j}
                      className={cn(
                        'border-b border-r px-2 py-1 whitespace-nowrap',
                        result.columns[j]?.is_pii && 'text-amber-700',
                      )}
                    >
                      <span
                        className="block max-w-[28rem] truncate"
                        title={fmtCell(row[j])}
                        onDoubleClick={() => void copyCell(row[j])}
                      >
                        <CellValue v={row[j]} />
                      </span>
                    </td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
}

/* ─── Column menu helper (sort / hide) ─────────────────────────────────── */
function ColumnMenu({
  active,
  sortDir,
  onSortAsc,
  onSortDesc,
  onSortClear,
  onHide,
}: {
  active: boolean;
  sortDir: 'asc' | 'desc';
  onSortAsc: () => void;
  onSortDesc: () => void;
  onSortClear: () => void;
  onHide: () => void;
}) {
  const { t } = useTranslation();
  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <button
          type="button"
          onClick={(e) => e.stopPropagation()}
          className="opacity-40 hover:opacity-100 ml-auto p-0.5 rounded hover:bg-background"
          aria-label={t('workspace.results.columnOptions')}
        >
          <ChevronDown className="h-3 w-3" />
        </button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end" className="w-44">
        <DropdownMenuItem onClick={onSortAsc}>
          <ArrowUp className="mr-2 h-3.5 w-3.5" /> {t('workspace.results.sortAsc')}
        </DropdownMenuItem>
        <DropdownMenuItem onClick={onSortDesc}>
          <ArrowDown className="mr-2 h-3.5 w-3.5" /> {t('workspace.results.sortDesc')}
        </DropdownMenuItem>
        {active && (
          <DropdownMenuItem onClick={onSortClear}>
            <ArrowUpDown className="mr-2 h-3.5 w-3.5" /> {t('workspace.results.clearSort')}
            <span className="ml-auto text-[10px] text-muted-foreground">{sortDir}</span>
          </DropdownMenuItem>
        )}
        <DropdownMenuSeparator />
        <DropdownMenuItem onClick={onHide}>
          <EyeOff className="mr-2 h-3.5 w-3.5" /> {t('workspace.results.hideColumn')}
        </DropdownMenuItem>
      </DropdownMenuContent>
    </DropdownMenu>
  );
}

/* ─── Virtualized grid (>200 rows) ─────────────────────────────────────── */
function VirtualizedGrid({
  result,
  rows,
  sortCol,
  sortDir,
  onSort,
  visibleColIdx,
  onHide,
  onSortAsc,
  onSortDesc,
  onSortClear,
}: {
  result: QueryExecuteResponse;
  rows: unknown[][];
  sortCol: number | null;
  sortDir: 'asc' | 'desc';
  onSort: (i: number) => void;
  visibleColIdx: number[];
  onHide: (i: number) => void;
  onSortAsc: (i: number) => void;
  onSortDesc: (i: number) => void;
  onSortClear: (i: number) => void;
}) {
  const { t } = useTranslation();
  const parentRef = useRef<HTMLDivElement>(null);
  const virtualizer = useVirtualizer({
    count: rows.length,
    getScrollElement: () => parentRef.current,
    estimateSize: () => ROW_HEIGHT,
    overscan: 12,
  });

  // Grid template: # column (3rem) + N data columns (minmax(8rem,1fr))
  const gridTemplate = `3rem repeat(${visibleColIdx.length}, minmax(8rem, 1fr))`;

  return (
    <div ref={parentRef} className="flex-1 overflow-auto relative">
      {/* Header */}
      <div
        className="sticky top-0 z-10 grid bg-muted/90 backdrop-blur text-xs font-medium"
        style={{ gridTemplateColumns: gridTemplate }}
      >
        <div className="sticky left-0 z-20 border-b border-r bg-muted px-2 py-1.5 text-right text-muted-foreground">
          #
        </div>
        {visibleColIdx.map((i) => {
          const c = result.columns[i];
          const active = sortCol === i;
          return (
            <div
              key={c.name}
              className={cn(
                'border-b border-r px-2 py-1.5 text-left flex items-center gap-1 select-none',
                c.is_pii && 'text-amber-600',
                active && 'bg-muted',
              )}
            >
              <button
                type="button"
                onClick={() => onSort(i)}
                className="flex flex-1 items-center gap-1 cursor-pointer hover:underline min-w-0"
                title={t('workspace.results.clickToSort', { type: c.type })}
              >
                {c.is_pii && <Lock className="h-3 w-3 shrink-0" />}
                <ColumnTypeIconSmart type={c.type} name={c.name} />
                <span className="truncate">{c.name}</span>
                {active ? (
                  sortDir === 'asc' ? (
                    <ArrowUp className="h-3 w-3 text-primary shrink-0" />
                  ) : (
                    <ArrowDown className="h-3 w-3 text-primary shrink-0" />
                  )
                ) : (
                  <ArrowUpDown className="h-3 w-3 opacity-30 shrink-0" />
                )}
              </button>
              <ColumnMenu
                active={active}
                sortDir={sortDir}
                onSortAsc={() => onSortAsc(i)}
                onSortDesc={() => onSortDesc(i)}
                onSortClear={() => onSortClear(i)}
                onHide={() => onHide(i)}
              />
            </div>
          );
        })}
      </div>

      {/* Virtual body */}
      <div
        style={{ height: `${virtualizer.getTotalSize()}px`, position: 'relative' }}
      >
        {virtualizer.getVirtualItems().map((vRow) => {
          const row = rows[vRow.index];
          return (
            <div
              key={vRow.index}
              className="group grid hover:bg-accent/40 text-xs absolute left-0 right-0"
              style={{
                gridTemplateColumns: gridTemplate,
                transform: `translateY(${vRow.start}px)`,
                height: `${vRow.size}px`,
              }}
            >
              <div className="sticky left-0 z-10 border-b border-r bg-background px-2 py-1 text-right text-muted-foreground tabular group-hover:bg-accent/40">
                {vRow.index + 1}
              </div>
              {visibleColIdx.map((j) => (
                <div
                  key={j}
                  className={cn(
                    'border-b border-r px-2 py-1 truncate',
                    result.columns[j]?.is_pii && 'text-amber-700',
                  )}
                  title={fmtCell(row[j])}
                  onDoubleClick={() => void copyCell(row[j])}
                >
                  <CellValue v={row[j]} />
                </div>
              ))}
            </div>
          );
        })}
      </div>
    </div>
  );
}
