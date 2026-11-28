// [2026-06-04 Mức 1] Inline dialog mở khi user click notification SCHEMA_CHANGE
// với event_metadata.kind="schema_columns_changed". Read-only — chỉ trình bày
// diff cấu trúc cột để operator quyết định bước tiếp theo (kiểm tra pipeline,
// alert downstream, v.v.). KHÔNG patch pipeline tự động — vì column change
// thường cần đánh giá impact, không có "1-click fix" an toàn như "add new
// table". Operator click "Mở connection" để vào trang catalog/pipeline thủ công.
//
// UX:
//   • Header — connection + tổng quan (added / removed / modified).
//   • List bảng (scrollable) — mỗi bảng = 1 group cột phân loại theo dấu.
//   • Footer — đóng, hoặc mở Connections page filter theo connection.
//
// Visual hierarchy:
//   removed = đỏ  (rủi ro nhất — drop column = pipeline có thể vỡ)
//   modified = vàng (cần review type/length compat)
//   added = xanh (an toàn nếu pipeline không strict-schema)
import { useMemo } from 'react';
import { useNavigate } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import { ArrowRight, KeyRound, Minus, Pencil, Plus } from 'lucide-react';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Button } from '@/components/ui/button';
import { Badge } from '@/components/ui/badge';
import { ScrollArea } from '@/components/ui/scroll-area';
import {
  useSchemaChangeReviewStore,
  type ColumnSnapshot,
  type ColumnModified,
  type TableSchemaChange,
} from '@/stores/schemaChangeReviewStore';

function ColumnTypePill({ col }: { col: ColumnSnapshot }) {
  return (
    <span className="inline-flex items-center gap-1 font-mono text-[11px]">
      <span>{col.data_type || '—'}</span>
      {col.nullable ? (
        <span className="text-muted-foreground">NULL</span>
      ) : (
        <span className="text-muted-foreground">NOT NULL</span>
      )}
      {col.is_primary_key && (
        <KeyRound
          className="h-3 w-3 text-amber-600 dark:text-amber-400"
          aria-label="PK"
        />
      )}
    </span>
  );
}

function ModifiedRow({ change }: { change: ColumnModified }) {
  const { old: o, new: n } = change;
  const fields: Array<{ label: string; from: string; to: string }> = [];
  if (o.data_type !== n.data_type)
    fields.push({ label: 'type', from: o.data_type, to: n.data_type });
  if (o.nullable !== n.nullable)
    fields.push({
      label: 'nullable',
      from: o.nullable ? 'NULL' : 'NOT NULL',
      to: n.nullable ? 'NULL' : 'NOT NULL',
    });
  if (o.is_primary_key !== n.is_primary_key)
    fields.push({
      label: 'PK',
      from: o.is_primary_key ? 'yes' : 'no',
      to: n.is_primary_key ? 'yes' : 'no',
    });
  return (
    <div className="rounded border border-amber-200 bg-amber-50 px-2 py-1.5 text-xs dark:border-amber-900 dark:bg-amber-950/30">
      <div className="flex items-center gap-1.5 font-medium">
        <Pencil className="h-3 w-3 text-amber-700 dark:text-amber-400" />
        <span className="font-mono">{change.name}</span>
      </div>
      <ul className="ml-5 mt-0.5 space-y-0.5 text-[11px]">
        {fields.map((f) => (
          <li key={f.label} className="flex items-center gap-1.5">
            <span className="text-muted-foreground">{f.label}:</span>
            <span className="font-mono">{f.from}</span>
            <ArrowRight className="h-3 w-3 text-muted-foreground" />
            <span className="font-mono font-semibold">{f.to}</span>
          </li>
        ))}
      </ul>
    </div>
  );
}

function TableChangeBlock({ change }: { change: TableSchemaChange }) {
  const { t } = useTranslation();
  return (
    <div className="space-y-2 rounded-md border bg-card p-3">
      <div className="flex flex-wrap items-center gap-2">
        <span className="font-mono text-sm">
          <span className="text-muted-foreground">{change.schema}.</span>
          <span className="font-semibold">{change.table}</span>
        </span>
        {change.added.length > 0 && (
          <Badge
            variant="outline"
            className="border-green-300 text-green-700 dark:border-green-800 dark:text-green-400"
          >
            +{change.added.length}
          </Badge>
        )}
        {change.removed.length > 0 && (
          <Badge
            variant="outline"
            className="border-red-300 text-red-700 dark:border-red-800 dark:text-red-400"
          >
            −{change.removed.length}
          </Badge>
        )}
        {change.modified.length > 0 && (
          <Badge
            variant="outline"
            className="border-amber-300 text-amber-700 dark:border-amber-800 dark:text-amber-400"
          >
            ~{change.modified.length}
          </Badge>
        )}
      </div>

      {change.removed.length > 0 && (
        <div>
          <p className="mb-1 text-[11px] font-semibold uppercase text-red-700 dark:text-red-400">
            {t('schemaChangeReview.removed', 'Cột bị xóa')}
          </p>
          <ul className="space-y-1">
            {change.removed.map((c) => (
              <li
                key={c.name}
                className="flex items-center gap-2 rounded border border-red-200 bg-red-50 px-2 py-1 text-xs dark:border-red-900 dark:bg-red-950/30"
              >
                <Minus className="h-3 w-3 shrink-0 text-red-700 dark:text-red-400" />
                <span className="font-mono">{c.name}</span>
                <span className="text-muted-foreground">·</span>
                <ColumnTypePill col={c} />
              </li>
            ))}
          </ul>
        </div>
      )}

      {change.modified.length > 0 && (
        <div>
          <p className="mb-1 text-[11px] font-semibold uppercase text-amber-700 dark:text-amber-400">
            {t('schemaChangeReview.modified', 'Cột đổi kiểu / nullable')}
          </p>
          <ul className="space-y-1">
            {change.modified.map((m) => (
              <li key={m.name}>
                <ModifiedRow change={m} />
              </li>
            ))}
          </ul>
        </div>
      )}

      {change.added.length > 0 && (
        <div>
          <p className="mb-1 text-[11px] font-semibold uppercase text-green-700 dark:text-green-400">
            {t('schemaChangeReview.added', 'Cột mới')}
          </p>
          <ul className="space-y-1">
            {change.added.map((c) => (
              <li
                key={c.name}
                className="flex items-center gap-2 rounded border border-green-200 bg-green-50 px-2 py-1 text-xs dark:border-green-900 dark:bg-green-950/30"
              >
                <Plus className="h-3 w-3 shrink-0 text-green-700 dark:text-green-400" />
                <span className="font-mono">{c.name}</span>
                <span className="text-muted-foreground">·</span>
                <ColumnTypePill col={c} />
              </li>
            ))}
          </ul>
        </div>
      )}
    </div>
  );
}

export function SchemaChangeReviewDialog() {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const open = useSchemaChangeReviewStore((s) => s.open);
  const payload = useSchemaChangeReviewStore((s) => s.payload);
  const close = useSchemaChangeReviewStore((s) => s.close);

  // Stable sort: bảng có removed/modified trước (đáng chú ý hơn), rồi added-only.
  const sorted = useMemo<TableSchemaChange[]>(() => {
    if (!payload) return [];
    return [...payload.changes].sort((a, b) => {
      const sevA = a.removed.length * 2 + a.modified.length;
      const sevB = b.removed.length * 2 + b.modified.length;
      if (sevB !== sevA) return sevB - sevA;
      return `${a.schema}.${a.table}`.localeCompare(`${b.schema}.${b.table}`);
    });
  }, [payload]);

  if (!payload) return null;

  const goConnection = () => {
    close();
    // [AUDIT 2026-06-04] ConnectionsPage không handle `?id=` — filter qua
    // `?q=` (search by name) để hiển thị đúng row connection cần xem.
    navigate(`/connections?q=${encodeURIComponent(payload.connectionName)}`);
  };

  return (
    <Dialog open={open} onOpenChange={(v) => (!v ? close() : null)}>
      <DialogContent className="max-w-3xl">
        <DialogHeader>
          <DialogTitle>
            {t('schemaChangeReview.title', 'Thay đổi cấu trúc cột nguồn')}
          </DialogTitle>
          <DialogDescription>
            {t(
              'schemaChangeReview.description',
              'Kết nối "{{name}}": {{count}} bảng có cột thay đổi sau lần quét gần nhất. Kiểm tra các pipeline đang đọc những bảng này để tránh lỗi khi chạy.',
              { name: payload.connectionName, count: payload.changes.length },
            )}
          </DialogDescription>
        </DialogHeader>

        {/* Totals row — quick visual scan */}
        <div className="flex flex-wrap items-center gap-2 rounded-md border bg-muted/30 px-3 py-2 text-xs">
          {payload.totals.added > 0 && (
            <span className="inline-flex items-center gap-1 text-green-700 dark:text-green-400">
              <Plus className="h-3 w-3" />
              {t('schemaChangeReview.totalAdded', '{{n}} cột mới', {
                n: payload.totals.added,
              })}
            </span>
          )}
          {payload.totals.removed > 0 && (
            <span className="inline-flex items-center gap-1 text-red-700 dark:text-red-400">
              <Minus className="h-3 w-3" />
              {t('schemaChangeReview.totalRemoved', '{{n}} cột bị xóa', {
                n: payload.totals.removed,
              })}
            </span>
          )}
          {payload.totals.modified > 0 && (
            <span className="inline-flex items-center gap-1 text-amber-700 dark:text-amber-400">
              <Pencil className="h-3 w-3" />
              {t(
                'schemaChangeReview.totalModified',
                '{{n}} cột đổi kiểu/nullable',
                { n: payload.totals.modified },
              )}
            </span>
          )}
          {payload.crawlRunId && (
            <span className="ml-auto font-mono text-[10px] text-muted-foreground">
              run: {payload.crawlRunId.slice(0, 8)}
            </span>
          )}
        </div>

        <ScrollArea className="max-h-[55vh] pr-3">
          <div className="space-y-2">
            {sorted.map((c) => (
              <TableChangeBlock key={`${c.schema}.${c.table}`} change={c} />
            ))}
          </div>
        </ScrollArea>

        <DialogFooter className="gap-2 sm:gap-2">
          <Button variant="ghost" onClick={close}>
            {t('schemaChangeReview.close', 'Đóng')}
          </Button>
          <div className="flex-1" />
          <Button variant="outline" onClick={goConnection}>
            {t('schemaChangeReview.openConnection', 'Mở connection')}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
