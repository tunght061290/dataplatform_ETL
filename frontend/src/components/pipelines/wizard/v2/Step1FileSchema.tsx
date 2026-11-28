// [081 / 2026-06-10] Step 1 thay thế cho source = file / rest_api.
// File CSV/JSON + REST API KHÔNG có metadata để crawl như RDBMS → user phải
// tự khai báo: (1) tên bảng logic (dùng làm source_table + default sink), và
// (2) danh sách cột {name, type}. Schema này đi vào field_mappings và được
// codegen render vào SeaTunnel `schema.fields`.
// [081 audit] Thêm "Dò schema tự động" (gọi /infer-schema — như Fivetran/Airbyte)
// + validation tên cột (identifier hợp lệ cho Iceberg).
import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Plus, Trash2, FileSpreadsheet, Globe, Wand2, Loader2, Table2 } from 'lucide-react';
import { toast } from 'sonner';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { Button } from '@/components/ui/button';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { cn } from '@/lib/utils';
import { useInferSchema, usePreviewData, type PreviewDataResult } from '@/hooks/useConnections';

export interface FileColumn {
  name: string;
  col_type: string;
}

// SeaTunnel/Iceberg column identifier — chữ/`_` đầu, sau chữ/số/`_`. Match BE
// FieldMapping.sink validator (_validate_ident) để tránh 422 lúc submit.
const COL_NAME_RE = /^[A-Za-z_][A-Za-z0-9_]*$/;
export const isValidColName = (n: string) => COL_NAME_RE.test((n || '').trim());

// SeaTunnel SeaTunnelDataType names — phủ hầu hết case ingest CSV/JSON/API.
export const SEATUNNEL_TYPES = [
  'string',
  'boolean',
  'tinyint',
  'smallint',
  'int',
  'bigint',
  'float',
  'double',
  'decimal(38,10)',
  'decimal(12,2)',
  'date',
  'time',
  'timestamp',
  'bytes',
] as const;

interface Props {
  dbType: string;
  // [081 audit] Connection id để gọi infer-schema. Empty khi chưa chọn nguồn.
  connectionId: string;
  tableName: string;
  setTableName: (v: string) => void;
  columns: FileColumn[];
  setColumns: (cols: FileColumn[]) => void;
}

export default function Step1FileSchema({
  dbType,
  connectionId,
  tableName,
  setTableName,
  columns,
  setColumns,
}: Props) {
  const { t } = useTranslation();
  const isApi = dbType === 'rest_api';
  const infer = useInferSchema();
  const preview = usePreviewData();
  const [previewData, setPreviewData] = useState<PreviewDataResult | null>(null);

  const onPreview = async () => {
    if (!connectionId) return;
    try {
      const res = await preview.mutateAsync(connectionId);
      if (!res.success) {
        toast.error(res.message);
        setPreviewData(null);
        return;
      }
      setPreviewData(res);
    } catch {
      toast.error(t('pipelines.wizardV2.fileSchema.previewFailed'));
    }
  };

  const addColumn = () =>
    setColumns([...columns, { name: '', col_type: 'string' }]);

  const updateColumn = (idx: number, patch: Partial<FileColumn>) => {
    const next = columns.map((c, i) => (i === idx ? { ...c, ...patch } : c));
    setColumns(next);
  };

  const removeColumn = (idx: number) =>
    setColumns(columns.filter((_, i) => i !== idx));

  const onInfer = async () => {
    if (!connectionId) return;
    try {
      const res = await infer.mutateAsync(connectionId);
      if (!res.success) {
        toast.error(res.message);
        return;
      }
      setColumns(res.columns.map((c) => ({ name: c.name, col_type: c.col_type })));
      // Chỉ set tên bảng nếu user chưa nhập (đừng đè giá trị họ gõ).
      if (!tableName.trim() && res.table_name) setTableName(res.table_name);
      toast.success(
        t('pipelines.wizardV2.fileSchema.inferOk', {
          count: res.columns.length,
          rows: res.sample_row_count,
        }),
      );
    } catch {
      toast.error(t('pipelines.wizardV2.fileSchema.inferFailed'));
    }
  };

  return (
    <div className="space-y-5">
      <div className="flex items-start gap-2 rounded-md border bg-muted/30 p-3">
        {isApi ? (
          <Globe className="h-5 w-5 text-purple-500 shrink-0 mt-0.5" />
        ) : (
          <FileSpreadsheet className="h-5 w-5 text-fuchsia-500 shrink-0 mt-0.5" />
        )}
        <div className="text-xs text-muted-foreground">
          {isApi
            ? t('pipelines.wizardV2.fileSchema.apiIntro')
            : t('pipelines.wizardV2.fileSchema.fileIntro')}
        </div>
      </div>

      {/* [081 audit] Auto-detect schema + preview data — đọc sample nguồn. */}
      <div className="flex flex-col items-start justify-between gap-3 rounded-md border border-dashed border-primary/40 bg-primary/5 px-3 py-2 sm:flex-row sm:flex-wrap sm:items-center">
        <div className="text-xs text-muted-foreground">
          {t('pipelines.wizardV2.fileSchema.inferHint')}
        </div>
        <div className="flex max-w-full flex-wrap items-center gap-2">
          <Button
            type="button"
            size="sm"
            variant="outline"
            onClick={onPreview}
            disabled={!connectionId || preview.isPending}
            className="h-7 gap-1 text-xs"
          >
            {preview.isPending ? (
              <Loader2 className="h-3.5 w-3.5 animate-spin" />
            ) : (
              <Table2 className="h-3.5 w-3.5" />
            )}
            {t('pipelines.wizardV2.fileSchema.previewButton')}
          </Button>
          <Button
            type="button"
            size="sm"
            onClick={onInfer}
            disabled={!connectionId || infer.isPending}
            className="h-7 gap-1 text-xs"
          >
            {infer.isPending ? (
              <Loader2 className="h-3.5 w-3.5 animate-spin" />
            ) : (
              <Wand2 className="h-3.5 w-3.5" />
            )}
            {t('pipelines.wizardV2.fileSchema.inferButton')}
          </Button>
        </div>
      </div>

      {/* Preview table — sample rows từ nguồn thật. */}
      {previewData && previewData.columns.length > 0 && (
        <div className="rounded-md border overflow-hidden">
          <div className="bg-muted/40 px-3 py-1.5 text-[11px] font-medium text-muted-foreground flex items-center justify-between">
            <span>{t('pipelines.wizardV2.fileSchema.previewTitle', { count: previewData.rows.length })}</span>
            <button type="button" className="hover:text-foreground" onClick={() => setPreviewData(null)}>✕</button>
          </div>
          <div className="overflow-x-auto max-h-52">
            <table className="text-[11px] w-full">
              <thead className="sticky top-0 bg-background">
                <tr>
                  {previewData.columns.map((c) => (
                    <th key={c} className="text-left font-medium px-2 py-1 border-b whitespace-nowrap">{c}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {previewData.rows.map((row, ri) => (
                  <tr key={ri} className="even:bg-muted/20">
                    {row.map((cell, ci) => (
                      <td key={ci} className="px-2 py-1 border-b whitespace-nowrap max-w-[200px] truncate" title={cell}>{cell}</td>
                    ))}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}

      <div className="space-y-1.5">
        <Label className="text-sm font-medium">
          {t('pipelines.wizardV2.fileSchema.tableName')}
        </Label>
        <Input
          value={tableName}
          onChange={(e) => setTableName(e.target.value)}
          placeholder={isApi ? 'orders_api' : 'customers_csv'}
        />
        <p className="text-[11px] text-muted-foreground">
          {t('pipelines.wizardV2.fileSchema.tableNameHint')}
        </p>
      </div>

      <div className="space-y-2">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <Label className="text-sm font-medium">
            {t('pipelines.wizardV2.fileSchema.columns')} ({columns.length})
          </Label>
          <Button
            type="button"
            size="sm"
            variant="outline"
            onClick={addColumn}
            className="h-7 gap-1 text-xs"
          >
            <Plus className="h-3.5 w-3.5" />
            {t('pipelines.wizardV2.fileSchema.addColumn')}
          </Button>
        </div>

        {columns.length === 0 ? (
          <div className="rounded-md border border-dashed p-4 text-center text-xs text-muted-foreground">
            {t('pipelines.wizardV2.fileSchema.noColumns')}
          </div>
        ) : (
          <div className="space-y-2">
            {/* Header row */}
            <div className="grid grid-cols-[minmax(0,1fr)_minmax(0,1fr)_36px] gap-2 px-1 sm:grid-cols-[minmax(0,1fr)_180px_36px]">
              <span className="text-[11px] font-medium text-muted-foreground uppercase tracking-wide">
                {t('pipelines.wizardV2.fileSchema.colName')}
              </span>
              <span className="text-[11px] font-medium text-muted-foreground uppercase tracking-wide">
                {t('pipelines.wizardV2.fileSchema.colType')}
              </span>
              <span />
            </div>
            {columns.map((col, idx) => {
              const nameInvalid = !!col.name.trim() && !isValidColName(col.name);
              return (
                <div
                  key={idx}
                  className="grid grid-cols-[minmax(0,1fr)_minmax(0,1fr)_36px] items-start gap-2 sm:grid-cols-[minmax(0,1fr)_180px_36px]"
                >
                  <div>
                    <Input
                      value={col.name}
                      onChange={(e) => updateColumn(idx, { name: e.target.value })}
                      placeholder="column_name"
                      className={cn('h-8', nameInvalid && 'border-destructive')}
                    />
                    {nameInvalid && (
                      <p className="text-[10px] text-destructive mt-0.5">
                        {t('pipelines.wizardV2.fileSchema.colNameInvalid')}
                      </p>
                    )}
                  </div>
                  <Select
                    value={col.col_type}
                    onValueChange={(v) => updateColumn(idx, { col_type: v })}
                  >
                    <SelectTrigger className="h-8">
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      {SEATUNNEL_TYPES.map((tp) => (
                        <SelectItem key={tp} value={tp}>
                          {tp}
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                  <Button
                    type="button"
                    size="icon"
                    variant="ghost"
                    onClick={() => removeColumn(idx)}
                    className="h-8 w-8 text-muted-foreground hover:text-destructive"
                    title={t('common.delete', 'Xóa')} aria-label={t('common.delete', 'Xóa')}
                  >
                    <Trash2 className="h-3.5 w-3.5" />
                  </Button>
                </div>
              );
            })}
          </div>
        )}
        <p className="text-[11px] text-muted-foreground">
          {t('pipelines.wizardV2.fileSchema.columnsHint')}
        </p>
      </div>
    </div>
  );
}
