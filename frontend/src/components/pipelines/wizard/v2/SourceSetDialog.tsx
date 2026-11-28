import { useEffect, useMemo, useState } from 'react';
import { AlertTriangle, ChevronDown, ChevronRight, Layers, Loader2 } from 'lucide-react';
import { toast } from 'sonner';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Checkbox } from '@/components/ui/checkbox';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { ScrollArea } from '@/components/ui/scroll-area';
import api from '@/lib/api';
import { extractApiError } from '@/lib/apiError';
import type { PickedTable } from '@/components/catalog/TablePicker';
import type { SourceSetConfig, SourceSetPreview } from '@/types/pipeline';

// [OpenSpec 011] Several source tables into one target: the province copies
// CCS_<X>.DANHBA_DDS_<MMYYYY> of a month, or one table whose name carries the
// month. Three fields cover the usual case; the rest sit under "Nâng cao".

interface Props {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  connectionId: string;
  initial?: PickedTable | null;
  onAdd: (row: PickedTable) => void;
}

const TOKEN_RE = /\{(MMYYYY|YYYYMM)\}/;

function lastMonth(): string {
  const d = new Date();
  d.setDate(1);
  d.setMonth(d.getMonth() - 1);
  return `${d.getFullYear()}${String(d.getMonth() + 1).padStart(2, '0')}`;
}

export function sourceSetLabel(cfg: SourceSetConfig): string {
  const owner = cfg.schema_prefix
    ? `${cfg.schema_prefix}*`
    : (cfg.schemas ?? []).length === 1
      ? cfg.schemas![0]
      : `{${(cfg.schemas ?? []).join(',')}}`;
  return `${owner}.${cfg.table}${cfg.db_link ? `@${cfg.db_link}` : ''}`;
}

export default function SourceSetDialog({ open, onOpenChange, connectionId, initial, onAdd }: Props) {
  const init = initial?.sourceSet;
  const [kind, setKind] = useState<'periodic' | 'snapshot'>(init?.kind ?? 'periodic');
  const [many, setMany] = useState<boolean>(init ? !!init.schema_prefix : true);
  const [schema, setSchema] = useState<string>(init?.schema_prefix ?? init?.schemas?.[0] ?? 'CCS_');
  const [table, setTable] = useState<string>(init?.table ?? '');
  const [sink, setSink] = useState<string>(initial?.sinkTable ?? '');
  const [advanced, setAdvanced] = useState(false);
  const [dbLink, setDbLink] = useState<string>(init?.db_link ?? '');
  const [memberColumn, setMemberColumn] = useState<string>(init?.member_column ?? 'MA_TINH');
  const [periodColumn, setPeriodColumn] = useState<string>(init?.period_column ?? 'MO_KEY');
  const [nullColumns, setNullColumns] = useState<string>((init?.null_columns ?? []).join(', '));
  const [firstPeriod, setFirstPeriod] = useState<string>(init?.first_period ?? '');
  const [period, setPeriod] = useState<string>(lastMonth());
  const [preview, setPreview] = useState<SourceSetPreview | null>(null);
  const [loading, setLoading] = useState(false);
  const [checked, setChecked] = useState<Set<string>>(new Set(init?.include ?? []));
  const [showSql, setShowSql] = useState(false);

  useEffect(() => {
    if (!open) {
      setPreview(null);
      setShowSql(false);
    }
  }, [open]);

  const token = table.match(TOKEN_RE)?.[1] as 'MMYYYY' | 'YYYYMM' | undefined;

  const config = useMemo((): SourceSetConfig => {
    const up = (v: string) => v.trim().toUpperCase();
    // Settings the dialog does not show (trial_of, exclude, readers, window…)
    // stay as saved; the fields it shows are rebuilt from the form.
    const kept: Partial<SourceSetConfig> = { ...(init ?? {}) };
    for (const k of ['schema_prefix', 'schemas', 'include', 'period_column', 'period_format', 'first_period'] as const) {
      delete kept[k];
    }
    const cfg: SourceSetConfig = {
      ...kept,
      kind,
      table: up(table),
      db_link: dbLink.trim() ? up(dbLink) : null,
      member_column: many ? up(memberColumn) || null : null,
      null_columns: nullColumns.split(/[\s,;]+/).map(up).filter(Boolean),
    };
    if (many) cfg.schema_prefix = up(schema);
    else cfg.schemas = [up(schema)];
    if (kind === 'periodic') {
      cfg.period_column = up(periodColumn) || 'MO_KEY';
      cfg.period_format = token ?? 'MMYYYY';
      if (firstPeriod.trim()) cfg.first_period = firstPeriod.trim();
    }
    return cfg;
  }, [init, kind, table, dbLink, many, memberColumn, nullColumns, schema, periodColumn, token, firstPeriod]);

  const runPreview = async () => {
    setLoading(true);
    try {
      const body = {
        connection_id: connectionId,
        source_set: { ...config, include: many ? [] : undefined },
        sink_table: sink.trim().toUpperCase() || null,
        period: kind === 'periodic' ? period : null,
      };
      const { data } = await api.post<SourceSetPreview>('/pipelines/source-set/preview', body);
      setPreview(data);
      // Keep a person's earlier choice; otherwise take every member except
      // ones the configuration already knew to leave out.
      setChecked((prev) => {
        if (prev.size > 0) return new Set(data.members.map((m) => m.code).filter((c) => prev.has(c)));
        return new Set(data.members.map((m) => m.code));
      });
    } catch (e) {
      toast.error(extractApiError(e) ?? 'Không xem trước được');
    } finally {
      setLoading(false);
    }
  };

  const canPreview = !!connectionId && !!table.trim() && !!schema.trim() && (kind === 'snapshot' || !!token);
  const canAdd = !!preview && !preview.blocked && checked.size > 0 && /^[A-Z][A-Z0-9_]{0,63}$/i.test(sink.trim());

  const add = () => {
    if (!preview) return;
    const members = preview.members.filter((m) => checked.has(m.code));
    const cfg: SourceSetConfig = {
      ...config,
      include: many ? [...checked].sort() : undefined,
      // Only members the dictionary counts as empty may load 0 rows; one
      // without statistics must deliver rows or the publish stops.
      expected_empty: members.filter((m) => m.num_rows === 0).map((m) => m.code),
    };
    if (!many) delete cfg.include;
    onAdd({
      schema: '',
      table: sourceSetLabel(cfg),
      sourceSet: cfg,
      sinkTable: sink.trim().toUpperCase(),
      memberCount: members.length,
    });
    onOpenChange(false);
  };

  const fmt = (n: number | null | undefined) => (n ?? 0).toLocaleString('vi-VN');

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-3xl">
        <DialogHeader>
          <DialogTitle className="flex items-center gap-2">
            <Layers className="h-4 w-4" /> Gộp nhiều bảng nguồn vào 1 bảng đích
          </DialogTitle>
          <DialogDescription>
            Ví dụ 64 bảng tỉnh <code>CCS_&lt;TỈNH&gt;.DANHBA_DDS_&lt;MMYYYY&gt;</code> vào một bảng tổng hợp; mã tỉnh và
            kỳ được ghi thêm vào mỗi dòng. Mỗi lần chạy chỉ thay đúng kỳ đó (hoặc cả bảng với dữ liệu hiện trạng).
          </DialogDescription>
        </DialogHeader>

        <div className="space-y-3">
          <div className="flex gap-2">
            {(['periodic', 'snapshot'] as const).map((k) => (
              <Button key={k} type="button" size="sm" variant={kind === k ? 'default' : 'outline'} onClick={() => setKind(k)}>
                {k === 'periodic' ? 'Theo tháng (kỳ trong tên bảng)' : 'Hiện trạng (thay cả bảng)'}
              </Button>
            ))}
          </div>

          <div className="grid gap-3 md:grid-cols-3">
            <div className="space-y-1">
              <Label className="text-xs">Schema nguồn</Label>
              <div className="flex gap-1 text-xs">
                <Button type="button" size="sm" variant={many ? 'secondary' : 'ghost'} className="h-6 px-2" onClick={() => setMany(true)}>
                  Nhiều (tiền tố)
                </Button>
                <Button type="button" size="sm" variant={!many ? 'secondary' : 'ghost'} className="h-6 px-2" onClick={() => setMany(false)}>
                  Một schema
                </Button>
              </div>
              <Input value={schema} onChange={(e) => setSchema(e.target.value)} placeholder={many ? 'CCS_' : 'CCS_COMMON'} className="h-8 font-mono text-xs" />
            </div>
            <div className="space-y-1">
              <Label className="text-xs">Tên bảng nguồn</Label>
              <Input value={table} onChange={(e) => setTable(e.target.value)} placeholder={kind === 'periodic' ? 'DANHBA_DDS_{MMYYYY}' : 'THUEBAO_LDS'} className="h-8 font-mono text-xs mt-7" />
              {kind === 'periodic' && !token && table.trim() && (
                <p className="text-[11px] text-destructive">Thêm {'{MMYYYY}'} hoặc {'{YYYYMM}'} vào vị trí kỳ trong tên bảng.</p>
              )}
            </div>
            <div className="space-y-1">
              <Label className="text-xs">Bảng đích</Label>
              <Input value={sink} onChange={(e) => setSink(e.target.value)} placeholder="BILLING_CCS_ALL_DANHBA_DDS_TONGHOP" className="h-8 font-mono text-xs mt-7" />
            </div>
          </div>

          <button type="button" className="flex items-center gap-1 text-xs text-muted-foreground" onClick={() => setAdvanced((v) => !v)}>
            {advanced ? <ChevronDown className="h-3 w-3" /> : <ChevronRight className="h-3 w-3" />} Nâng cao
          </button>
          {advanced && (
            <div className="grid gap-3 rounded-md border bg-muted/20 p-3 md:grid-cols-3">
              <div className="space-y-1">
                <Label className="text-xs">Đọc qua db link</Label>
                <Input value={dbLink} onChange={(e) => setDbLink(e.target.value)} placeholder="BI_BILLING" className="h-8 font-mono text-xs" />
              </div>
              {many && (
                <div className="space-y-1">
                  <Label className="text-xs">Cột ghi mã thành viên</Label>
                  <Input value={memberColumn} onChange={(e) => setMemberColumn(e.target.value)} className="h-8 font-mono text-xs" />
                </div>
              )}
              {kind === 'periodic' && (
                <>
                  <div className="space-y-1">
                    <Label className="text-xs">Cột kỳ ở đích ({token ?? 'MMYYYY'})</Label>
                    <Input value={periodColumn} onChange={(e) => setPeriodColumn(e.target.value)} className="h-8 font-mono text-xs" />
                  </div>
                  <div className="space-y-1">
                    <Label className="text-xs">Kỳ bắt đầu quản lý (YYYYMM)</Label>
                    <Input value={firstPeriod} onChange={(e) => setFirstPeriod(e.target.value)} placeholder="để trống = tháng trước" className="h-8 font-mono text-xs" />
                  </div>
                </>
              )}
              <div className="space-y-1">
                <Label className="text-xs">Cột luôn để trống</Label>
                <Input value={nullColumns} onChange={(e) => setNullColumns(e.target.value)} placeholder="KHOI" className="h-8 font-mono text-xs" />
              </div>
            </div>
          )}

          <div className="flex items-end gap-2">
            {kind === 'periodic' && (
              <div className="space-y-1">
                <Label className="text-xs">Xem trước kỳ</Label>
                <Input value={period} onChange={(e) => setPeriod(e.target.value)} className="h-8 w-28 font-mono text-xs" />
              </div>
            )}
            <Button type="button" size="sm" variant="secondary" disabled={!canPreview || loading} onClick={runPreview}>
              {loading && <Loader2 className="mr-1 h-3 w-3 animate-spin" />} Xem trước
            </Button>
          </div>

          {preview && (
            <div className="space-y-2 rounded-md border p-3 text-xs">
              <div className="flex flex-wrap gap-2">
                <Badge variant="secondary">{preview.member_count} bảng</Badge>
                <Badge variant="secondary">~{fmt(preview.rows_estimate)} dòng</Badge>
                <Badge variant="secondary">{preview.structures.length} kiểu cấu trúc · {preview.union_columns} cột</Badge>
                <Badge variant={preview.target_exists ? 'secondary' : 'outline'}>
                  {preview.target_exists ? 'Bảng đích đã có' : 'Bảng đích sẽ được tạo'}
                </Badge>
              </div>
              {preview.blocked && (
                <p className="flex gap-1 text-destructive"><AlertTriangle className="h-3.5 w-3.5 shrink-0" /> {preview.blocked}</p>
              )}
              {(preview.contract.added?.length ?? 0) > 0 && (
                <p>Cột mới sẽ thêm vào đích: <span className="font-mono">{preview.contract.added!.join(', ')}</span></p>
              )}
              {(preview.contract.warnings ?? []).map((w) => (
                <p key={w} className="text-amber-600 dark:text-amber-400">• {w}</p>
              ))}
              {preview.new.length > 0 && (
                <p className="text-amber-600 dark:text-amber-400">Schema mới chưa chọn: {preview.new.join(', ')}</p>
              )}
              {preview.missing.length > 0 && (
                <p className="text-destructive">Thiếu bảng của: {preview.missing.join(', ')}</p>
              )}
              {many && (
                <>
                  <div className="flex items-center justify-between">
                    <span className="font-medium">Thành viên được nạp ({checked.size}/{preview.members.length})</span>
                    <span className="space-x-2">
                      <button type="button" className="underline" onClick={() => setChecked(new Set(preview.members.map((m) => m.code)))}>Chọn hết</button>
                      <button type="button" className="underline" onClick={() => setChecked(new Set())}>Bỏ hết</button>
                    </span>
                  </div>
                  <ScrollArea className="h-36 rounded border">
                    <div className="grid grid-cols-2 gap-x-3 gap-y-1 p-2 sm:grid-cols-4">
                      {preview.members.map((m) => (
                        <label key={m.code} className="flex items-center gap-1.5">
                          <Checkbox
                            checked={checked.has(m.code)}
                            onCheckedChange={(v) => setChecked((prev) => {
                              const next = new Set(prev);
                              if (v) next.add(m.code); else next.delete(m.code);
                              return next;
                            })}
                          />
                          <span className="font-mono">{m.code}</span>
                          <span className="text-muted-foreground">{m.num_rows == null ? '?' : m.num_rows === 0 ? 'rỗng' : fmt(m.num_rows)}</span>
                        </label>
                      ))}
                    </div>
                  </ScrollArea>
                </>
              )}
              {preview.contract.sample_sql && (
                <div>
                  <button type="button" className="text-muted-foreground underline" onClick={() => setShowSql((v) => !v)}>
                    {showSql ? 'Ẩn' : 'Xem'} câu đọc mẫu ({preview.contract.sample_member})
                  </button>
                  {showSql && (
                    <pre className="mt-1 max-h-40 overflow-auto whitespace-pre-wrap break-all rounded bg-muted p-2 font-mono text-[10px]">
                      {preview.contract.sample_sql}
                    </pre>
                  )}
                </div>
              )}
            </div>
          )}
        </div>

        <DialogFooter>
          <Button type="button" variant="ghost" onClick={() => onOpenChange(false)}>Hủy</Button>
          <Button type="button" disabled={!canAdd} onClick={add}>
            {initial ? 'Cập nhật' : 'Thêm vào pipeline'}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
