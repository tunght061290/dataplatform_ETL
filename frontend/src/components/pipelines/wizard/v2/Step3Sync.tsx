import { useTranslation } from 'react-i18next';
import { useEffect, useMemo, useState } from 'react';
import {
  Info,
  RefreshCw,
  Sparkles,
  ArrowUpRight,
  AlertTriangle,
  Wand2,
  ChevronRight,
  ChevronLeft,
  Filter,
  Trash2,
  Search,
  X,
  Loader2,
} from 'lucide-react';
import { Badge } from '@/components/ui/badge';
import {
  Tooltip,
  TooltipContent,
  TooltipProvider,
  TooltipTrigger,
} from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { useDetectIncremental, useCurrentWatermark } from '@/hooks/usePipelines';
import { toast } from 'sonner';
import type { PickedTable } from '@/components/catalog/TablePicker';
import type {
  DeleteHandling,
  DetectIncrementalSuggestion,
  DetectReason,
  SyncMode,
  WatermarkValueKind,
} from '@/types/pipeline';
import type { Step1Mode } from './Step1Tables';
import { rowKey } from './collisionUtils';
import {
  describeScheduledValue,
  inferKindFromColumnName,
  WatermarkInitialInput,
} from './WatermarkInitialInput';
import { SourceFilterBuilder } from './SourceFilterBuilder';
import { ReadStrategyRow } from './ReadStrategyRow';
import { WatermarkColumnPicker } from './WatermarkColumnPicker';
import { WatermarkFormatFacts } from './WatermarkFormatFacts';
import { adaptInitialToKind } from './watermarkFormat';
import { assessWatermarkColumn } from './watermarkSemantics';

// [D-056 / 2026-05-14 / Phase 3.7d] Step 3 Sync — Smart Auto Incremental.
//
// Trước: multi-table chặn cứng incremental, single watermark text-input. Giờ:
// - Mode pipeline-level (Full | Incremental) vẫn 2 cards như cũ, KHÔNG còn
//   disable theo tableCount.
// - Khi user pick Incremental ở explicit mode: call detect-incremental trên
//   source_table_cache để HIỂN THỊ gợi ý. Detector không được tự ghi mode hay
//   watermark vào state; operator phải chủ động chọn.
// - Render preview table: schema.table · mode override · watermark override.
//   Per-table override lưu ở parent state (`perTableSync`).
// - Pattern mode: incremental freezes the current match immediately. Deploy
//   never expands a hidden or possibly truncated table list.
// - Bảng chưa được Crawl source → banner amber yêu cầu Crawl trước.

export type PerTableSyncMap = Record<
  string,
  {
    sync_mode: SyncMode;
    watermark_column: string | null;
    reason?: DetectReason;
    // [D-056 Phase 2] Per-row delete handling — default 'none'.
    delete_handling?: DeleteHandling;
    // [2026-06-11] Mốc bắt đầu incremental — lần đầu nạp `wm_col >= initial`.
    // Để trống = full lần đầu. Bắt buộc cân nhắc với bảng nguồn lớn.
    watermark_initial?: string | null;
    // Persist semantic operator đã xác nhận để reopen wizard không đoán lại.
    watermark_value_kind?: WatermarkValueKind | null;
    // Optional SQL predicate appended to the source query for this table.
    where_filter?: string | null;
    // Per-table JDBC range split. Useful for a heavy view inside a mixed
    // pipeline without multiplying readers for every sibling table.
    partition_column?: string | null;
    reader_parallelism?: number | null;
    partition_splits?: number | null;
    partition_lower_bound?: string | null;
    partition_upper_bound?: string | null;
    // Discrete domain for sources a range split cannot read (heavy views).
    partition_values?: string | null;
    // null = automatic (Oracle: cut a partition that holds up the run, or a
    // plain table with no split key, into ROWID ranges); "off" = keep the read.
    read_split_mode?: string | null;
  }
>;

interface Props {
  // Sync mode pipeline-level (full_load = mọi bảng full; incremental = per-table
  // detect/override). Vẫn giữ để FE/BE backward-compat + làm default cho row mới.
  value: {
    sync_mode: SyncMode;
    watermark_column: string | null;
  };
  onChange: (v: { sync_mode: SyncMode; watermark_column: string | null }) => void;

  // [D-056] Bối cảnh cho Smart Auto detect.
  connectionId: string;
  selected: PickedTable[];
  tableMode: Step1Mode;

  // [D-056] Per-table state lifted lên wizard. None → fallback pipeline-level.
  perTableSync: PerTableSyncMap;
  setPerTableSync: (m: PerTableSyncMap) => void;
  // [2026-06-11] Chỉ edit mode (đích đã tồn tại) → cho nút "Lấy MAX hiện tại"
  // auto-điền mốc bắt đầu = MAX(watermark) ở đích (chống nhân đôi full→incremental).
  pipelineId?: string;
  sourceDbType?: string | null;
  onConvertPatternToExplicit?: () => Promise<boolean>;
  patternConversionPending?: boolean;
}

const MODES: { mode: SyncMode; labelKey: string; descKey: string; icon: React.ReactNode }[] = [
  {
    mode: 'full_load',
    labelKey: 'pipelines.wizardV2.step3.fullLoad',
    descKey: 'pipelines.wizardV2.step3.fullLoadDesc',
    icon: <RefreshCw className="h-4 w-4" />,
  },
  {
    mode: 'incremental',
    labelKey: 'pipelines.wizardV2.step3.incremental',
    descKey: 'pipelines.wizardV2.step3.incrementalDescAuto',
    icon: <ArrowUpRight className="h-4 w-4" />,
  },
];

function valueKindFromDetection(
  reason: DetectReason | undefined,
  column: string,
): WatermarkValueKind | undefined {
  // The detection reason belongs to the original Smart Auto suggestion and
  // can be stale after an operator changes the watermark column. Prefer the
  // current column's well-known naming convention before using that reason.
  const inferredFromCurrentColumn = inferKindFromColumnName(column);
  if (inferredFromCurrentColumn !== 'unknown') return inferredFromCurrentColumn;
  if (
    reason === 'matched_updated_at_timestamp' ||
    reason === 'matched_modified_at_timestamp' ||
    reason === 'matched_created_at_append_only' ||
    reason === 'matched_generic_timestamp_column'
  ) {
    return 'iso_datetime';
  }
  if (reason === 'matched_int_date_pattern') {
    return /(^|_)(mo|month)(_|$)/i.test(column) ? 'yyyymm' : 'yyyymmdd';
  }
  if (reason === 'matched_monotonic_int_id') return 'integer';
  return undefined;
}

type TranslationFn = ReturnType<typeof useTranslation>['t'];

function formatWatermarkSummary(
  column: string,
  initial: string,
  t: TranslationFn,
): string {
  const value = initial.trim();
  if (!value) return column;
  // Jinja point/range được runtime resolve thành slice: WHERE col BETWEEN lo
  // AND hi (point: lo = hi), kèm pre-delete chính slice đó.
  if (value.includes('{{') || value.includes('{%')) {
    return describeScheduledValue(column, value, t);
  }
  // Literal watermark_initial giữ semantics floor cho lần đầu.
  return t(
    'pipelines.wizardV2.step3.incrementalFixedInitialSummary',
    '{{column}} ≥ {{value}} ở lần đầu → sau đó > mốc đã lưu',
    { column, value },
  );
}

export default function Step3Sync({
  value,
  onChange,
  connectionId,
  selected,
  tableMode,
  perTableSync,
  setPerTableSync,
  pipelineId,
  sourceDbType,
  onConvertPatternToExplicit,
  patternConversionPending = false,
}: Props) {
  const { t } = useTranslation();
  const currentWm = useCurrentWatermark();

  const isExplicit = tableMode === 'explicit';
  const tableCount = selected.length;

  // Detect chỉ lấy metadata để HIỂN THỊ GỢI Ý. Kết quả detect không được tự
  // ghi vào cấu hình thật: mode và watermark luôn do operator chọn.
  // The same cached column metadata powers both watermark suggestions and
  // the safe source-filter builder. Load it in full-load mode too so a user
  // can directly configure e.g. KY_CUOC = 20260701 without first toggling
  // through incremental. This endpoint reads catalog cache, not source rows.
  const detectEnabled = isExplicit && tableCount > 0;
  const detectTables = useMemo(
    () =>
      selected.map((s) => ({
        source_schema: s.schema || null,
        source_table: s.table,
      })),
    [selected],
  );
  const detectQ = useDetectIncremental(connectionId, detectTables, detectEnabled);

  // Migration cho draft sinh bởi UI cũ: detector từng tự ghi entry có `reason`
  // thành incremental ngay cả khi bulk mode đang là full_load. Đây chính là
  // trạng thái mâu thuẫn "trên Đầy đủ, dưới Nạp bù". Chỉ dọn entry có marker
  // auto-detect; lựa chọn mới của operator không còn lưu marker này.
  useEffect(() => {
    if (!isExplicit || value.sync_mode !== 'full_load') return;
    const next = { ...perTableSync };
    let changed = false;
    for (const row of selected) {
      const key = rowKey(row);
      const current = next[key];
      if (current?.sync_mode !== 'incremental' || !current.reason) continue;
      next[key] = {
        ...current,
        sync_mode: 'full_load',
        watermark_column: null,
        reason: undefined,
        delete_handling: 'none',
        watermark_initial: null,
      };
      changed = true;
    }
    if (changed) setPerTableSync(next);
  }, [isExplicit, perTableSync, selected, setPerTableSync, value.sync_mode]);

  // Suggestion map for quick UI lookup.
  const sugByKey = useMemo(() => {
    const m = new Map<string, DetectIncrementalSuggestion>();
    if (detectQ.data) {
      for (const s of detectQ.data.suggestions) {
        m.set(rowKey({ schema: s.source_schema ?? '', table: s.source_table }), s);
      }
    }
    return m;
  }, [detectQ.data]);

  // Aggregate counts cho footer summary.
  const counts = useMemo(() => {
    let inc = 0;
    let full = 0;
    for (const row of selected) {
      const key = rowKey(row);
      const per = perTableSync[key];
      const mode = per?.sync_mode ?? value.sync_mode;
      if (mode === 'incremental') inc++;
      else full++;
    }
    return { inc, full };
  }, [selected, perTableSync, value.sync_mode]);

  // Hai nút phía trên là bulk action, không phải một giá trị có thể che mất
  // override bên dưới. Khi các bảng khác mode, không tô chọn sai một mode nào.
  const aggregateMode: SyncMode | 'mixed' = useMemo(() => {
    if (!isExplicit || tableCount === 0) return value.sync_mode;
    if (counts.full === tableCount) return 'full_load';
    if (counts.inc === tableCount) return 'incremental';
    return 'mixed';
  }, [counts, isExplicit, tableCount, value.sync_mode]);

  // [2026-06-11] Cột "Xóa" (soft-delete) chỉ có nghĩa khi nguồn có cột tín
  // hiệu xóa (deleted_at/is_deleted). Phần lớn bảng BI batch KHÔNG có → ẩn
  // hẳn cột cho đỡ rối thay vì để dropdown disabled vô dụng.
  const anyDeleteSignal = useMemo(
    () =>
      (detectQ.data?.suggestions ?? []).some(
        (s) => !!s.delete_signal_column,
      ),
    [detectQ.data],
  );

  const updateRow = (
    key: string,
    patch: Partial<{
      sync_mode: SyncMode;
      watermark_column: string | null;
      delete_handling: DeleteHandling;
      watermark_initial: string | null;
      watermark_value_kind: WatermarkValueKind | null;
      where_filter: string | null;
      partition_column: string | null;
      reader_parallelism: number | null;
      partition_splits: number | null;
      partition_lower_bound: string | null;
      partition_upper_bound: string | null;
      partition_values: string | null;
    }>,
  ) => {
    const cur = perTableSync[key] ?? { sync_mode: value.sync_mode, watermark_column: null };
    const merged = { ...cur, ...patch };
    // Nếu user chuyển về full_load → clear watermark + delete_handling + mốc
    // (BE validator reject delete_handling != 'none' khi full_load; mốc vô nghĩa).
    if (merged.sync_mode === 'full_load') {
      merged.watermark_column = null;
      merged.delete_handling = 'none';
      merged.watermark_initial = null;
      merged.watermark_value_kind = null;
    }
    // Bỏ watermark column → mốc cũng vô nghĩa.
    if (!merged.watermark_column) {
      merged.watermark_initial = null;
      merged.watermark_value_kind = null;
    }
    setPerTableSync({ ...perTableSync, [key]: merged });
  };

  // [2026-06-11] Auto-điền mốc bắt đầu = MAX(watermark) hiện tại ở đích cho
  // mọi bảng incremental có watermark → chuyển full→incremental không nhân đôi.
  const applyCurrentMax = async () => {
    if (!pipelineId) return;
    try {
      const rows = await currentWm.mutateAsync(pipelineId);
      const byTable = new Map(
        rows.map((r) => [r.source_table, { max: r.current_max, status: r.status }]),
      );
      const next = { ...perTableSync };
      let filled = 0;
      let missing = 0;
      let empty = 0;
      selected.forEach((row) => {
        const key = rowKey(row);
        const per = next[key];
        const mode = per?.sync_mode ?? value.sync_mode;
        if (mode !== 'incremental' || !per?.watermark_column) return;
        const entry = byTable.get(row.table);
        if (entry?.max) {
          next[key] = { ...per, watermark_initial: entry.max };
          filled++;
        } else if (entry?.status === 'missing') {
          missing++;
        } else {
          empty++;
        }
      });
      setPerTableSync(next);
      // [2026-06-23] Toast phân loại: missing/empty → gợi ý dùng biểu thức
      // động (preset có sẵn ở mỗi input). Trước fix chỉ "rỗng — bỏ qua" mơ hồ.
      const parts: string[] = [];
      if (filled > 0) {
        parts.push(
          t('pipelines.wizardV2.step3.maxFilled', {
            count: filled,
            defaultValue: 'Đã điền mốc cho {{count}} bảng từ MAX hiện tại',
          }),
        );
      }
      if (missing > 0) {
        parts.push(
          t('pipelines.wizardV2.step3.maxMissing', {
            count: missing,
            defaultValue:
              '{{count}} bảng đích CHƯA TẠO — dùng biểu thức động ở input',
          }),
        );
      }
      if (empty > 0) {
        parts.push(
          t('pipelines.wizardV2.step3.maxEmpty', {
            count: empty,
            defaultValue:
              '{{count}} bảng đích rỗng — dùng biểu thức động hoặc nhập tay',
          }),
        );
      }
      if (filled > 0) {
        toast.success(parts.join(' · '));
      } else {
        toast.info(parts.join(' · ') || t('pipelines.wizardV2.step3.maxFailed', 'Không đọc được MAX ở đích'));
      }
    } catch {
      toast.error(
        t('pipelines.wizardV2.step3.maxFailed', 'Không đọc được MAX ở đích'),
      );
    }
  };

  // Default: collapse every row when the pipeline is wide (≥4 tables) so a
  // 30-table job doesn't unfold as a 30×250px scroll. Small pipelines keep
  // everything visible because there is no scan cost. User can still toggle
  // any row manually via the chevron.
  const shouldDefaultCollapse = selected.length >= 4;
  const [expandedRows, setExpandedRows] = useState<Set<string>>(new Set());
  const [collapsedRows, setCollapsedRows] = useState<Set<string>>(new Set());
  const [inlineFilterRows, setInlineFilterRows] = useState<Set<string>>(new Set());
  // Search + pagination — pipeline hàng chục bảng cần lọc nhanh để nhập
  // liệu, không scroll mù. Search visible khi ≥6 bảng, pagination khi ≥15.
  const [query, setQuery] = useState('');
  const [page, setPage] = useState(0);
  const PAGE_SIZE = 10;
  const SEARCH_THRESHOLD = 6;
  const PAGINATION_THRESHOLD = 15;

  const filteredSelected = useMemo(() => {
    const q = query.trim().toLowerCase();
    if (!q) return selected;
    return selected.filter((row) => {
      const full = `${row.schema ? row.schema + '.' : ''}${row.table}`.toLowerCase();
      return full.includes(q);
    });
  }, [selected, query]);
  const usePagination =
    filteredSelected.length > PAGINATION_THRESHOLD;
  const pageCount = usePagination
    ? Math.max(1, Math.ceil(filteredSelected.length / PAGE_SIZE))
    : 1;
  const safePage = Math.min(page, pageCount - 1);
  const pagedSelected = useMemo(() => {
    if (!usePagination) return filteredSelected;
    return filteredSelected.slice(
      safePage * PAGE_SIZE,
      (safePage + 1) * PAGE_SIZE,
    );
  }, [filteredSelected, usePagination, safePage]);
  useEffect(() => {
    // Clamp page nếu query thu hẹp danh sách.
    if (safePage !== page) setPage(safePage);
  }, [safePage, page]);
  const isRowExpanded = (key: string, _isIncremental: boolean) => {
    // Explicit collapse thắng — user vừa bấm "thu gọn" thì tôn trọng dù mặc
    // định là expand.
    if (collapsedRows.has(key)) return false;
    if (expandedRows.has(key)) return true;
    // Pipeline nhỏ giữ mặc định expand để user thấy ngay cả watermark lẫn
    // bộ lọc nguồn của full-load. Chỉ danh sách rộng mới collapse để tránh
    // cuộn qua hàng chục form chi tiết.
    return !shouldDefaultCollapse;
  };
  const toggleRow = (key: string, isIncremental: boolean) => {
    const isDefault = !shouldDefaultCollapse;
    const currentlyExpanded = isRowExpanded(key, isIncremental);
    if (currentlyExpanded) {
      // Collapse: nếu đang default-expand thì phải add vào collapsedRows.
      if (isDefault) {
        setCollapsedRows((prev) => new Set(prev).add(key));
      } else {
        setExpandedRows((prev) => {
          const next = new Set(prev);
          next.delete(key);
          return next;
        });
      }
    } else {
      // Expand: nếu đang bị explicit collapse, unset. Ngược lại add expanded.
      if (collapsedRows.has(key)) {
        setCollapsedRows((prev) => {
          const next = new Set(prev);
          next.delete(key);
          return next;
        });
      } else {
        setExpandedRows((prev) => new Set(prev).add(key));
      }
    }
  };
  const expandAll = () => {
    setExpandedRows(new Set(filteredSelected.map((r) => rowKey(r))));
    setCollapsedRows(new Set());
  };
  const collapseAll = () => {
    setExpandedRows(new Set());
    setCollapsedRows(new Set(filteredSelected.map((r) => rowKey(r))));
  };

  const applyModeToAll = async (m: SyncMode) => {
    if (!isExplicit && m === 'incremental') {
      const converted = await onConvertPatternToExplicit?.();
      if (!converted) return;
      return;
    }
    onChange({
      sync_mode: m,
      watermark_column: m === 'incremental' ? value.watermark_column : null,
    });
    // Cascade CẢ 2 chiều — trước đây chỉ cascade khi Full load nên chuyển
    // Full → Incremental thấy per-row vẫn giữ Full (user hoang mang). Giờ
    // luôn overwrite per-row mode, giữ where_filter (WHERE hợp lệ cả 2 mode).
    const next = { ...perTableSync };
    for (const row of selected) {
      const key = rowKey(row);
      const cur = next[key];
      if (m === 'full_load') {
        next[key] = {
          ...cur,
          sync_mode: 'full_load',
          watermark_column: null,
          delete_handling: 'none',
          watermark_initial: null,
          where_filter: cur?.where_filter ?? null,
        };
      } else {
        // Chuyển sang incremental chỉ đổi mode. Không tự chọn watermark từ
        // detector; operator sẽ chọn rõ ràng ở từng bảng.
        next[key] = {
          ...cur,
          sync_mode: 'incremental',
          watermark_column:
            cur?.sync_mode === 'incremental' ? cur.watermark_column : null,
          delete_handling: cur?.delete_handling ?? 'none',
          watermark_initial:
            cur?.sync_mode === 'incremental' ? cur.watermark_initial ?? null : null,
          where_filter: cur?.where_filter ?? null,
        };
      }
    }
    setPerTableSync(next);
    // Đổi mode top = coi như bắt đầu lại — thu gọn tất cả filter đang mở
    // để user không tưởng full_load "kéo theo" bộ lọc cũ.
    setInlineFilterRows(new Set());
  };

  return (
    <TooltipProvider delayDuration={200}>
      <div className="space-y-4 max-w-4xl">
        <div>
          <h3 className="text-base font-semibold">
            {t('pipelines.wizardV2.step3.title')}
          </h3>
          <p className="text-sm text-muted-foreground mt-1">
            {t('pipelines.wizardV2.step3.subtitleAuto')}
          </p>
        </div>

        {/* Pipeline-level default — compact segmented control. Không dùng 2
            card to như trước vì user chỉ set 1 lần rồi tinh chỉnh per-table
            bên dưới; visual weight nên nhỏ. */}
        {(!isExplicit || tableCount > 1) && (
        <div className="flex flex-wrap items-center gap-3 rounded-md border bg-muted/20 px-3 py-2">
          <span className="text-xs text-muted-foreground">
            {t(
              'pipelines.wizardV2.step3.defaultForAll',
              'Áp dụng cho tất cả bảng',
            )}
          </span>
          <div className="inline-flex overflow-hidden rounded-md border bg-background">
            {MODES.map((m) => {
              const selectedMode = aggregateMode === m.mode;
              return (
                <button
                  key={m.mode}
                  type="button"
                  onClick={() => void applyModeToAll(m.mode)}
                  disabled={patternConversionPending}
                  className={cn(
                    'flex items-center gap-1.5 px-3 py-1.5 text-xs transition-colors',
                    selectedMode
                      ? 'bg-primary text-primary-foreground'
                      : 'hover:bg-muted',
                  )}
                >
                  {m.mode === 'incremental' && patternConversionPending
                    ? <Loader2 className="h-4 w-4 animate-spin" />
                    : m.icon}
                  <span className="font-medium">{t(m.labelKey)}</span>
                </button>
              );
            })}
          </div>
          {aggregateMode === 'mixed' && (
            <Badge variant="secondary" className="font-normal">
              {t('pipelines.wizardV2.step3.mixedModes', 'Tùy chỉnh theo bảng')}
            </Badge>
          )}
          <Tooltip>
            <TooltipTrigger asChild>
              <Info className="h-3.5 w-3.5 text-muted-foreground" />
            </TooltipTrigger>
            <TooltipContent className="max-w-xs text-xs">
              {t(
                'pipelines.wizardV2.step3.defaultForAllHint',
                'Chọn ở đây để áp cho tất cả bảng. Bạn có thể chỉnh riêng từng bảng bên dưới.',
              )}
            </TooltipContent>
          </Tooltip>
        </div>
        )}

        {/* Pattern incremental must become an explicit, reviewable table list. */}
        {!isExplicit && value.sync_mode === 'incremental' && (
          <div className="rounded-md border border-primary/30 bg-primary/5 px-3 py-2 text-xs flex items-start gap-2">
            <Wand2 className="h-3.5 w-3.5 mt-0.5 shrink-0 text-primary" />
            <div>
              <div className="font-medium">{t('pipelines.wizardV2.step3.patternIncrTitle')}</div>
              <div className="text-muted-foreground mt-0.5">
                {t('pipelines.wizardV2.step3.patternIncrNote')}
              </div>
              <button
                type="button"
                disabled={patternConversionPending}
                onClick={() => void onConvertPatternToExplicit?.()}
                className="mt-2 inline-flex items-center gap-1.5 rounded-md border bg-background px-2.5 py-1.5 font-medium hover:bg-muted disabled:opacity-50"
              >
                {patternConversionPending && <Loader2 className="h-3.5 w-3.5 animate-spin" />}
                {t(
                  'pipelines.wizardV2.step3.freezePatternTables',
                  'Cố định danh sách bảng hiện tại',
                )}
              </button>
            </div>
          </div>
        )}

        {/* Explicit mode: per-table list. Không giới hạn theo Incremental như
            trước — full_load pipeline vẫn cho user override WHERE per-table
            trong section này (mở "Lọc thêm dữ liệu nguồn"). */}
        {isExplicit && tableCount > 0 && (
          <div className="space-y-2">
            <div className="sticky top-0 z-10 flex flex-col gap-2 rounded-md border bg-background/95 px-3 py-2 backdrop-blur">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div className="flex items-center gap-1.5 text-sm font-medium">
                  <Wand2 className="h-3.5 w-3.5 text-primary" />
                  {t(
                    'pipelines.wizardV2.step3.tableSetupTitle',
                    'Cách đồng bộ từng bảng',
                  )}
                  <Tooltip>
                    <TooltipTrigger asChild>
                      <Info className="h-3.5 w-3.5 text-muted-foreground" />
                    </TooltipTrigger>
                    <TooltipContent className="max-w-xs text-xs">
                      {t('pipelines.wizardV2.step3.autoTip')}
                    </TooltipContent>
                  </Tooltip>
                </div>
                <div className="flex flex-wrap items-center gap-2">
                  {tableCount >= 3 && (
                    <div className="flex items-center gap-0.5 text-xs">
                      <button
                        type="button"
                        onClick={expandAll}
                        className="rounded px-1.5 py-0.5 text-muted-foreground hover:bg-muted hover:text-foreground"
                      >
                        {t(
                          'pipelines.wizardV2.step3.expandAll',
                          'Mở hết',
                        )}
                      </button>
                      <span className="text-muted-foreground/40">·</span>
                      <button
                        type="button"
                        onClick={collapseAll}
                        className="rounded px-1.5 py-0.5 text-muted-foreground hover:bg-muted hover:text-foreground"
                      >
                        {t(
                          'pipelines.wizardV2.step3.collapseAll',
                          'Thu hết',
                        )}
                      </button>
                    </div>
                  )}
                  {pipelineId && counts.inc > 0 && (
                    <button
                      type="button"
                      disabled={currentWm.isPending}
                      onClick={applyCurrentMax}
                      title={t(
                        'pipelines.wizardV2.step3.fillMaxHint',
                        'Đặt mốc bootstrap = MAX đang có ở bảng đích. Mốc này chỉ áp dụng khi chưa có checkpoint runtime; nó không ghi đè checkpoint đã commit.',
                      )}
                      className="rounded-md border bg-background px-2.5 py-1 text-xs hover:bg-muted disabled:opacity-50"
                    >
                      {currentWm.isPending
                        ? t('common.loading')
                        : t(
                            'pipelines.wizardV2.step3.fillFromExistingData',
                            'Lấy mốc từ dữ liệu hiện có',
                          )}
                    </button>
                  )}
                  {counts.inc > 0 && (
                    <Badge variant="secondary" className="font-normal">
                      {counts.inc} {t('pipelines.syncMode.incremental')}
                    </Badge>
                  )}
                  {counts.full > 0 && (
                    <Badge variant="secondary" className="font-normal">
                      {counts.full} {t('pipelines.syncMode.full_load')}
                    </Badge>
                  )}
                </div>
              </div>

              {/* Search input — chỉ hiện khi pipeline có nhiều bảng, tránh
                  clutter cho case đơn giản. Debounce không cần vì filter là
                  in-memory + list vốn chỉ vài chục item. */}
              {tableCount >= SEARCH_THRESHOLD && (
                <div className="relative">
                  <Search className="pointer-events-none absolute left-2 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-muted-foreground" />
                  <input
                    type="text"
                    value={query}
                    onChange={(e) => {
                      setQuery(e.target.value);
                      setPage(0);
                    }}
                    placeholder={t(
                      'pipelines.wizardV2.step3.searchPlaceholder',
                      'Tìm bảng theo tên…',
                    )}
                    className="h-8 w-full rounded-md border bg-background pl-7 pr-8 text-xs"
                  />
                  {query && (
                    <button
                      type="button"
                      onClick={() => {
                        setQuery('');
                        setPage(0);
                      }}
                      className="absolute right-1.5 top-1/2 -translate-y-1/2 rounded p-0.5 text-muted-foreground hover:bg-muted hover:text-foreground"
                      aria-label={t('common.clear', 'Xóa')}
                    >
                      <X className="h-3 w-3" />
                    </button>
                  )}
                </div>
              )}
              {query && (
                <div className="text-[11px] text-muted-foreground">
                  {t(
                    'pipelines.wizardV2.step3.searchResult',
                    '{{n}}/{{total}} bảng khớp',
                    { n: filteredSelected.length, total: tableCount },
                  )}
                </div>
              )}
            </div>

            {detectQ.isLoading && (
              <div className="text-xs text-muted-foreground italic">
                {t('pipelines.wizardV2.step3.detecting')}
              </div>
            )}

            {detectQ.data && detectQ.data.unknown_tables.length > 0 && (
              <div className="rounded-md border border-amber-500/60 bg-amber-50 dark:bg-amber-950/20 px-3 py-2 text-xs flex items-start gap-2">
                <AlertTriangle className="h-3.5 w-3.5 mt-0.5 shrink-0 text-amber-600" />
                <div>
                  <div className="font-medium text-amber-900 dark:text-amber-200">
                    {t('pipelines.wizardV2.step3.unknownTitle', {
                      count: detectQ.data.unknown_tables.length,
                    })}
                  </div>
                  <div className="text-muted-foreground mt-0.5 break-all">
                    {detectQ.data.unknown_tables.slice(0, 5).join(', ')}
                    {detectQ.data.unknown_tables.length > 5 && '…'}
                  </div>
                </div>
              </div>
            )}

            {filteredSelected.length === 0 && query && (
              <div className="rounded-md border border-dashed bg-muted/10 px-3 py-6 text-center text-sm text-muted-foreground">
                {t(
                  'pipelines.wizardV2.step3.searchNoMatch',
                  'Không có bảng nào khớp với "{{q}}"',
                  { q: query },
                )}
              </div>
            )}

            <div className="overflow-hidden rounded-lg border bg-card">
              {pagedSelected.map((row, index) => {
                const key = rowKey(row);
                const sug = sugByKey.get(key);
                const per = perTableSync[key];
                const mode: SyncMode = per?.sync_mode ?? value.sync_mode;
                const wm = per?.watermark_column ?? '';
                const suggestedWatermark = sug?.suggested_watermark ?? null;
                const reason: DetectReason | undefined =
                  wm && wm === suggestedWatermark ? sug?.reason : undefined;
                const candidates = sug?.candidates ?? [];
                const allColumns = sug?.all_columns ?? [];
                const pickerColumns = allColumns.length > 0 ? allColumns : candidates;
                const selectedColumn = pickerColumns.find(
                  (candidate) => candidate.column.toLowerCase() === wm.toLowerCase(),
                );
                const selectedCapability = assessWatermarkColumn(
                  selectedColumn ?? {
                    column: wm,
                    data_type: null,
                    reason: '',
                  },
                  sourceDbType,
                );
                const deleteSignal = sug?.delete_signal_column ?? null;
                const deleteHandling: DeleteHandling = per?.delete_handling ?? 'none';
                const canSoftDelete = mode === 'incremental' && !!deleteSignal;
                const detectedKind = per?.watermark_value_kind
                  ?? selectedColumn?.value_kind
                  ?? selectedCapability.valueKind;
                const isIncr = mode === 'incremental';
                const expanded = isRowExpanded(key, isIncr);
                const hasAdvanced =
                  !!per?.where_filter || !!per?.partition_column
                  || (isIncr && deleteHandling !== 'none');
                const showInlineFilter =
                  inlineFilterRows.has(key) || !!per?.where_filter;
                const wmInitial = per?.watermark_initial ?? '';

                // Header summary — 1 dòng tóm tắt cấu hình để user quét nhanh
                // 30 bảng không cần expand từng cái.
                const summary = isIncr
                  ? wm
                    ? wmInitial
                      ? formatWatermarkSummary(wm, wmInitial, t)
                      : t(
                          'pipelines.wizardV2.step3.incrementalAllThenNewSummary',
                          '{{column}}: lần đầu lấy toàn bộ → sau đó > mốc đã lưu',
                          { column: wm },
                        )
                    : t(
                        'pipelines.wizardV2.step3.incrementalNeedsColumnShort',
                        'chưa chọn cột',
                      )
                  : t(
                      'pipelines.wizardV2.step3.fullLoadSummaryShort',
                      'nạp lại toàn bộ',
                    );

                return (
                  <section
                    key={key}
                    className={cn(index > 0 && 'border-t')}
                    aria-labelledby={`sync-table-${index}`}
                  >
                    {/* Header row — click chevron/tên để expand. Compact 40px
                        cho pipeline nhiều bảng. Border-l đậm khi expanded để
                        anchor visual "hàng này đang mở". Hover state để scan
                        rõ ràng — trước đây row liền mạch, khó xác định hàng
                        đang trỏ tới. */}
                    <div
                      className={cn(
                        'flex flex-wrap items-center gap-2 px-3 py-2 transition-colors',
                        'border-l-2 border-transparent',
                        expanded
                          ? 'border-l-primary bg-primary/5'
                          : 'hover:bg-muted/40',
                      )}
                    >
                      <button
                        type="button"
                        onClick={() => toggleRow(key, isIncr)}
                        className="rounded p-0.5 text-muted-foreground hover:bg-muted"
                        aria-expanded={expanded}
                        aria-label={
                          expanded
                            ? t('common.collapse', 'Thu gọn')
                            : t('common.expand', 'Mở rộng')
                        }
                      >
                        <ChevronRight
                          className={cn(
                            'h-4 w-4 transition-transform',
                            expanded && 'rotate-90',
                          )}
                        />
                      </button>
                      <div
                        role="button"
                        tabIndex={0}
                        onClick={() => toggleRow(key, isIncr)}
                        onKeyDown={(e) => {
                          if (e.key === 'Enter' || e.key === ' ') {
                            e.preventDefault();
                            toggleRow(key, isIncr);
                          }
                        }}
                        className="min-w-0 flex-1 cursor-pointer"
                      >
                        {/* Tên bảng: schema mờ, tên bảng ĐẬM để mắt bám dễ.
                            Trước đây cùng font-weight nên schema chiếm chỗ
                            visual ngang tên bảng chính. */}
                        <div
                          id={`sync-table-${index}`}
                          title={`${row.schema ? `${row.schema}.` : ''}${row.table}`}
                          className="truncate font-mono text-sm"
                        >
                          {row.schema && (
                            <span className="text-muted-foreground/70">
                              {row.schema}.
                            </span>
                          )}
                          <span className="font-bold text-foreground">
                            {row.table}
                          </span>
                        </div>
                        <div className="mt-0.5 flex items-center gap-1.5 text-xs text-muted-foreground">
                          <span className="truncate">{summary}</span>
                          {hasAdvanced && (
                            <span className="rounded-full bg-primary/10 px-1.5 text-[10px] text-primary">
                              {t('common.configured', 'Đã cấu hình')}
                            </span>
                          )}
                        </div>
                      </div>
                      <label className="block w-full min-w-0 sm:w-auto sm:shrink-0">
                        <span className="sr-only">
                          {t('pipelines.wizardV2.step3.colMode')} {row.table}
                        </span>
                        <select
                          value={mode}
                          onChange={(e) =>
                            updateRow(key, {
                              sync_mode: e.target.value as SyncMode,
                            })
                          }
                          onClick={(e) => e.stopPropagation()}
                          className="h-8 w-full min-w-0 rounded-md border bg-background px-2 text-xs sm:w-[190px]"
                        >
                          <option value="full_load">
                            {t('pipelines.wizardV2.step3.fullLoad')}
                          </option>
                          <option value="incremental">
                            {t('pipelines.wizardV2.step3.incremental')}
                          </option>
                        </select>
                      </label>
                    </div>

                    {expanded && (
                      <div className="border-t bg-muted/10 px-3 py-3 space-y-3">
                        {/* Incremental body — 2 cột chỉ hiện khi cần */}
                        {isIncr && (
                          <div className="grid gap-4 lg:grid-cols-2">
                            <div className="min-w-0 space-y-1.5">
                              <label
                                htmlFor={`watermark-${index}`}
                                className="text-xs font-medium"
                              >
                                {t(
                                  'pipelines.wizardV2.step3.watermarkFriendlyLabel',
                                  'Cột nhận biết dữ liệu mới',
                                )}
                              </label>
                              {pickerColumns.length > 0 ? (
                                <WatermarkColumnPicker
                                  id={`watermark-${index}`}
                                  value={wm}
                                  columns={pickerColumns}
                                  recommendedColumns={candidates
                                    .filter((candidate) => [
                                      'matched_updated_at_timestamp',
                                      'matched_modified_at_timestamp',
                                      'matched_int_date_pattern',
                                    ].includes(candidate.reason))
                                    .map((candidate) => candidate.column)}
                                  sourceDbType={sourceDbType}
                                  onChange={(column) => {
                                    const capability = column
                                      ? assessWatermarkColumn(column, sourceDbType)
                                      : null;
                                    updateRow(key, {
                                      watermark_column: column?.column ?? null,
                                      watermark_initial: null,
                                      watermark_value_kind: capability?.valueKind ?? null,
                                    });
                                  }}
                                />
                              ) : (
                                <input
                                  id={`watermark-${index}`}
                                  type="text"
                                  value={wm}
                                  placeholder={t(
                                    'pipelines.wizardV2.step3.watermarkPlaceholder',
                                    'Nhập tên cột…',
                                  )}
                                  onChange={(e) => {
                                    const nextColumn = e.target.value || null;
                                    updateRow(key, {
                                      watermark_column: nextColumn,
                                      watermark_initial: null,
                                      watermark_value_kind: nextColumn
                                        ? inferKindFromColumnName(nextColumn)
                                        : null,
                                    });
                                  }}
                                  className="h-9 w-full rounded-md border bg-background px-3 font-mono text-sm"
                                />
                              )}
                              <WatermarkFormatFacts
                                connectionId={connectionId}
                                sourceSchema={row.schema}
                                sourceTable={row.table}
                                column={wm || null}
                                dataType={selectedColumn?.data_type ?? null}
                                sourceDbType={sourceDbType}
                                cachedProfile={selectedColumn?.value_profile ?? null}
                                probeWorthwhile={selectedCapability.probeWorthwhile}
                                dateCandidate={selectedCapability.encodedDateCandidate}
                                storedKind={per?.watermark_value_kind ?? null}
                                autoKind={selectedCapability.valueKind}
                                onKindChange={(nextKind, grain, written) => {
                                  const adapted = adaptInitialToKind(per?.watermark_initial, nextKind, grain);
                                  // Writing the column's type through must not change a
                                  // table that already runs. 29/10: CSS.GHTT_CHUYENDOI
                                  // (Oracle DATE, saved as iso_date with a T-1..T window)
                                  // lost the window on merely opening step 3 on SS, and on
                                  // Lake became iso_datetime, which the period backfill
                                  // does not cover. Changing the format by hand still works.
                                  const saved = per?.watermark_initial?.trim() || '';
                                  const settledKind = !!per?.watermark_value_kind
                                    && !['date_key', 'unknown'].includes(per.watermark_value_kind);
                                  if (written && saved && (adapted === null || (settledKind && saved.includes('{{')))) return;
                                  updateRow(key, {
                                    watermark_value_kind: nextKind,
                                    watermark_initial: adapted,
                                  });
                                }}
                              />
                              {!wm && suggestedWatermark && (
                                <button
                                  type="button"
                                  onClick={() => {
                                    const suggestedColumn = pickerColumns.find(
                                      (candidate) => candidate.column === suggestedWatermark,
                                    );
                                    updateRow(key, {
                                      watermark_column: suggestedWatermark,
                                      watermark_initial: null,
                                      watermark_value_kind: suggestedColumn
                                        ? assessWatermarkColumn(suggestedColumn, sourceDbType).valueKind
                                        : valueKindFromDetection(sug?.reason, suggestedWatermark) ?? null,
                                    });
                                  }}
                                  className="inline-flex items-center gap-1.5 rounded-md border border-dashed px-2 py-1 text-xs text-muted-foreground hover:border-primary/50 hover:bg-primary/5 hover:text-foreground"
                                >
                                  <Sparkles className="h-3.5 w-3.5 text-primary" />
                                  {t(
                                    'pipelines.wizardV2.step3.useWatermarkSuggestion',
                                    'Gợi ý: {{column}} — bấm để chọn',
                                    { column: suggestedWatermark },
                                  )}
                                </button>
                              )}
                              {reason && (
                                <div className="flex items-start gap-1.5 text-xs text-muted-foreground">
                                  <Sparkles className="mt-0.5 h-3.5 w-3.5 shrink-0 text-primary" />
                                  <span>
                                    {t(
                                      'pipelines.wizardV2.step3.autoSuggestedShort',
                                      'Đã chọn theo gợi ý',
                                    )}
                                  </span>
                                  <Tooltip>
                                    <TooltipTrigger asChild>
                                      <Info className="mt-0.5 h-3.5 w-3.5 shrink-0 cursor-help" />
                                    </TooltipTrigger>
                                    <TooltipContent className="max-w-xs text-xs">
                                      <div className="font-medium">
                                        {t(
                                          `pipelines.wizardV2.step3.reason.${reason}`,
                                        )}
                                      </div>
                                      <div>
                                        {t(
                                          `pipelines.wizardV2.step3.reasonHint.${reason}`,
                                          { defaultValue: '' },
                                        )}
                                      </div>
                                    </TooltipContent>
                                  </Tooltip>
                                </div>
                              )}
                            </div>

                            <div className="min-w-0 space-y-1.5">
                              {wm ? (
                                <WatermarkInitialInput
                                  value={per?.watermark_initial ?? ''}
                                  watermarkColumn={wm}
                                  connectionId={connectionId}
                                  sourceSchema={row.schema}
                                  sourceTable={row.table}
                                  valueKind={detectedKind}
                                  dataType={selectedColumn?.data_type ?? null}
                                  probeWorthwhile={selectedCapability.probeWorthwhile}
                                  cachedProfile={selectedColumn?.value_profile ?? null}
                                  onChange={(nextValue) =>
                                    updateRow(key, {
                                      watermark_initial: nextValue,
                                    })
                                  }
                                />
                              ) : (
                                <>
                                  <div className="text-xs font-medium">
                                    {t('pipelines.wizardV2.step3.loadRangeLabel', 'Cách xác định dữ liệu cần lấy')}
                                  </div>
                                  <div className="rounded-md border border-dashed px-3 py-2 text-xs text-muted-foreground">
                                    {t(
                                      'pipelines.wizardV2.step3.chooseWatermarkFirst',
                                      'Chọn cột nhận biết dữ liệu mới trước.',
                                    )}
                                  </div>
                                </>
                              )}
                            </div>
                          </div>
                        )}

                        {/* Advanced — không còn <details> wrapper. Hiển thị
                            inline buttons "+ Lọc thêm" / "+ Xử lý xóa" và
                            expand khi bấm. Full_load: chỉ có Lọc thêm. */}
                        <div className="flex flex-wrap items-center gap-2 text-xs">
                          {!showInlineFilter && (
                            <button
                              type="button"
                              onClick={() =>
                                setInlineFilterRows((prev) => {
                                  const next = new Set(prev);
                                  next.add(key);
                                  return next;
                                })
                              }
                              className="inline-flex items-center gap-1 rounded-md border border-dashed px-2 py-1 text-muted-foreground hover:bg-muted hover:text-foreground"
                              title={
                                isIncr
                                  ? t(
                                      'pipelines.wizardV2.step3.addFilterHintIncr',
                                      'Điều kiện nghiệp vụ bổ sung trên cột khác cột mốc. Không dùng để chọn phạm vi dữ liệu mới.',
                                    )
                                  : t(
                                      'pipelines.wizardV2.step3.addFilterHintFull',
                                      'Mặc định nạp lại toàn bộ bảng. Thêm điều kiện nếu chỉ muốn nạp một phần, ví dụ KY_CUOC = 20260701.',
                                    )
                              }
                            >
                              <Filter className="h-3 w-3" />
                              {isIncr
                                ? t(
                                    'pipelines.wizardV2.step3.addFilter',
                                    'Điều kiện bổ sung (nâng cao)',
                                  )
                                : t(
                                    'pipelines.wizardV2.step3.addFilterFull',
                                    'Chỉ nạp một phần dữ liệu',
                                  )}
                            </button>
                          )}
                          {anyDeleteSignal && isIncr && deleteHandling === 'none' && (
                            <button
                              type="button"
                              onClick={() =>
                                updateRow(key, { delete_handling: 'soft' })
                              }
                              disabled={!canSoftDelete}
                              className="inline-flex items-center gap-1 rounded-md border border-dashed px-2 py-1 text-muted-foreground hover:bg-muted hover:text-foreground disabled:opacity-50"
                            >
                              <Trash2 className="h-3 w-3" />
                              {t(
                                'pipelines.wizardV2.step3.addSoftDelete',
                                'Xử lý bản ghi bị xóa',
                              )}
                            </button>
                          )}
                        </div>

                        {showInlineFilter && (
                          <SourceFilterBuilder
                            value={per?.where_filter}
                            onChange={(nextValue) =>
                              updateRow(key, { where_filter: nextValue })
                            }
                            columns={sug?.all_columns ?? []}
                            watermarkColumn={isIncr ? wm : null}
                            isExistingPipeline={!!pipelineId}
                            syncMode={mode}
                          />
                        )}

                        {/* [2026-09-11] Cách đọc song song. Trước đây khối này
                            bị ẩn hẳn vì analyzer "tự chọn rồi", nhưng analyzer
                            chỉ thấy kiểu cột chứ không thấy phân bố dữ liệu —
                            nên nó chọn nhầm và không ai biết nó chọn gì. Giờ
                            quyết định luôn hiện thành một dòng kèm bằng chứng,
                            còn các ô chỉnh nằm sau nút "Đổi cách đọc". */}
                        <ReadStrategyRow
                          plan={sug?.read_plan}
                          override={{
                            partition_column: per?.partition_column,
                            partition_values: per?.partition_values,
                            read_split_mode: per?.read_split_mode,
                            reader_parallelism: per?.reader_parallelism,
                          }}
                          dbType={sourceDbType}
                          onChange={(patch) => updateRow(key, patch)}
                        />

                        {anyDeleteSignal && isIncr && deleteHandling !== 'none' && (
                          <label className="block space-y-1.5">
                            <span className="text-xs font-medium">
                              {t('pipelines.wizardV2.step3.colDelete')}
                            </span>
                            <select
                              value={deleteHandling}
                              onChange={(e) =>
                                updateRow(key, {
                                  delete_handling: e.target.value as DeleteHandling,
                                })
                              }
                              className="h-9 w-full rounded-md border bg-background px-3 text-sm md:w-64"
                            >
                              <option value="none">
                                {t('pipelines.wizardV2.step3.deleteNone')}
                              </option>
                              <option value="soft" disabled={!canSoftDelete}>
                                {t('pipelines.wizardV2.step3.deleteSoft')}
                              </option>
                            </select>
                          </label>
                        )}
                      </div>
                    )}
                  </section>
                );
              })}
            </div>

            {/* Pagination — chỉ hiện khi kết quả > 15 bảng. State expand
                được giữ theo rowKey nên chuyển trang không mất dấu. */}
            {usePagination && (
              <div className="flex items-center justify-between rounded-md border bg-background px-3 py-1.5 text-xs">
                <span className="text-muted-foreground">
                  {t(
                    'pipelines.wizardV2.step3.paginationRange',
                    '{{from}}–{{to}} / {{total}}',
                    {
                      from: safePage * PAGE_SIZE + 1,
                      to: Math.min(
                        (safePage + 1) * PAGE_SIZE,
                        filteredSelected.length,
                      ),
                      total: filteredSelected.length,
                    },
                  )}
                </span>
                <div className="flex items-center gap-1">
                  <button
                    type="button"
                    disabled={safePage === 0}
                    onClick={() => setPage((p) => Math.max(0, p - 1))}
                    className="inline-flex h-7 items-center gap-1 rounded border bg-background px-2 hover:bg-muted disabled:opacity-40"
                  >
                    <ChevronLeft className="h-3.5 w-3.5" />
                    {t('common.previous', 'Trước')}
                  </button>
                  <span className="px-2 text-muted-foreground">
                    {safePage + 1}/{pageCount}
                  </span>
                  <button
                    type="button"
                    disabled={safePage >= pageCount - 1}
                    onClick={() =>
                      setPage((p) => Math.min(pageCount - 1, p + 1))
                    }
                    className="inline-flex h-7 items-center gap-1 rounded border bg-background px-2 hover:bg-muted disabled:opacity-40"
                  >
                    {t('common.next', 'Sau')}
                    <ChevronRight className="h-3.5 w-3.5" />
                  </button>
                </div>
              </div>
            )}

          </div>
        )}
      </div>
    </TooltipProvider>
  );
}
