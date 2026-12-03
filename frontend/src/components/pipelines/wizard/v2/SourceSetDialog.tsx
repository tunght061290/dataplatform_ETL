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
import { useConnection } from '@/hooks/useConnections';
import api from '@/lib/api';
import { extractApiError } from '@/lib/apiError';
import type { PickedTable } from '@/components/catalog/TablePicker';
import type { SourceSetConfig, SourceSetPreview } from '@/types/pipeline';

// [OpenSpec 011, generalized 2026-12-03] Several source tables of one shape
// into one target. The tables differ by {member} (in the schema or table
// name) and/or by a period token in the table name; three fields cover the
// usual case, the rest sit under "Nâng cao".

interface Props {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  connectionId: string;
  initial?: PickedTable | null;
  onAdd: (row: PickedTable) => void;
}

const PERIOD_UNIT: Record<string, 'year' | 'month' | 'day'> = {
  YYYY: 'year',
  YYYYMM: 'month',
  MMYYYY: 'month',
  YYYYMMDD: 'day',
};
const PERIOD_TOKENS = ['{YYYYMM}', '{MMYYYY}', '{YYYYMMDD}', '{YYYY}'];
const TOKEN_RE = /\{(YYYYMMDD|YYYYMM|MMYYYY|YYYY)\}/;
const MEMBER = '{member}';
const EVERY_LABEL: Record<NonNullable<SourceSetConfig['snapshot_every']>, string> = {
  run: 'Mỗi lần chạy',
  day: 'Mỗi ngày',
  month: 'Mỗi tháng',
};
// Keys the dialog rebuilds from its fields; any other saved setting
// (exclude, readers, min_age_minutes…) is kept as it was.
const OWN_KEYS = [
  'schema', 'schemas', 'include', 'db_link', 'member_column', 'period_column', 'period_format',
  'first_period', 'null_columns', 'window', 'snapshot_every',
] as const;

export function sourceSetLabel(cfg: SourceSetConfig): string {
  const list = cfg.schemas ?? [];
  const owner = cfg.schema ?? (list.length === 1 ? list[0] : `{${list.join(',')}}`);
  return `${owner}.${cfg.table}${cfg.db_link ? `@${cfg.db_link}` : ''}`;
}

function TokenChips({ tokens, onPick }: { tokens: string[]; onPick: (token: string) => void }) {
  return (
    <div className="flex flex-wrap gap-1">
      {tokens.map((tk) => (
        <button
          key={tk}
          type="button"
          className="rounded border px-1.5 py-0.5 font-mono text-[10px] text-muted-foreground hover:bg-muted"
          onClick={() => onPick(tk)}
        >
          {tk}
        </button>
      ))}
    </div>
  );
}

export default function SourceSetDialog({ open, onOpenChange, connectionId, initial, onAdd }: Props) {
  const dbType = useConnection(connectionId).data?.db_type;
  const oracle = dbType === 'oracle';
  const name = (s: string) => (oracle ? s.toUpperCase() : s.toLowerCase());
  const init = initial?.sourceSet;
  const [kind, setKind] = useState<'periodic' | 'snapshot'>(init?.kind ?? 'periodic');
  const [schema, setSchema] = useState<string>(init?.schema ?? (init?.schemas ?? []).join(', '));
  const [table, setTable] = useState<string>(init?.table ?? '');
  const [sink, setSink] = useState<string>(initial?.sinkTable ?? '');
  const [every, setEvery] = useState<NonNullable<SourceSetConfig['snapshot_every']>>(init?.snapshot_every ?? 'run');
  const [advanced, setAdvanced] = useState(false);
  const [dbLink, setDbLink] = useState<string>(init?.db_link ?? '');
  const [memberColumn, setMemberColumn] = useState<string>(init?.member_column ?? '');
  const [periodColumn, setPeriodColumn] = useState<string>(init?.period_column ?? '');
  const [nullColumns, setNullColumns] = useState<string>((init?.null_columns ?? []).join(', '));
  const [firstPeriod, setFirstPeriod] = useState<string>(init?.first_period ?? '');
  const [runWindow, setRunWindow] = useState<string>(init?.window ?? '');
  const [period, setPeriod] = useState<string>('');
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

  const token = table.match(TOKEN_RE)?.[1];
  const schemaList = schema.split(/[\s,;]+/).filter(Boolean);
  const pattern = schema.includes(MEMBER) || table.includes(MEMBER);
  const many = pattern || schemaList.length > 1;
  const memberCol = memberColumn.trim() || name('member_code');
  const periodCol = periodColumn.trim() || name('period_key');

  const config = useMemo((): SourceSetConfig => {
    const kept: Partial<SourceSetConfig> = { ...(init ?? {}) };
    for (const k of OWN_KEYS) delete kept[k];
    const cfg: SourceSetConfig = {
      ...kept,
      kind,
      table: table.trim(),
      db_link: oracle && dbLink.trim() ? dbLink.trim().toUpperCase() : null,
      member_column: many ? memberCol : null,
      null_columns: nullColumns.split(/[\s,;]+/).filter(Boolean),
      window: runWindow.trim() || null,
    };
    const list = schema.split(/[\s,;]+/).filter(Boolean);
    if (list.length > 1) cfg.schemas = list;
    else cfg.schema = schema.trim();
    if (kind === 'periodic') {
      cfg.period_column = periodCol;
      // A saved column format of the same unit (MMYYYY for a YYYYMM table)
      // stays; another unit falls back to the table's own token.
      const fmt = init?.period_format;
      if (fmt && token && PERIOD_UNIT[fmt] === PERIOD_UNIT[token]) cfg.period_format = fmt;
      if (firstPeriod.trim()) cfg.first_period = firstPeriod.trim();
    } else {
      cfg.snapshot_every = every;
    }
    return cfg;
  }, [init, kind, table, oracle, dbLink, many, memberCol, nullColumns, runWindow, schema, periodCol, token, firstPeriod, every]);

  const runPreview = async () => {
    setLoading(true);
    try {
      const body = {
        connection_id: connectionId,
        source_set: { ...config, include: pattern ? [] : undefined },
        sink_table: sink.trim().toUpperCase() || null,
        period: kind === 'periodic' && period.trim() ? period.trim() : null,
      };
      const { data } = await api.post<SourceSetPreview>('/pipelines/source-set/preview', body);
      setPreview(data);
      // Keep a person's earlier choice; otherwise take every member found.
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

  const tokenError = kind === 'periodic' && table.trim() && !token
    ? 'Thêm ký hiệu kỳ vào tên bảng, ví dụ {YYYYMM}.'
    : kind === 'snapshot' && token
      ? 'Bảng hiện trạng không có ký hiệu kỳ trong tên.'
      : null;
  const canPreview = !!connectionId && !!table.trim() && !!schema.trim() && !tokenError;
  const canAdd = !!preview && !preview.blocked && checked.size > 0 && /^[A-Z][A-Z0-9_]{0,63}$/i.test(sink.trim());

  const add = () => {
    if (!preview) return;
    const members = preview.members.filter((m) => checked.has(m.code));
    const cfg: SourceSetConfig = { ...config };
    if (pattern) cfg.include = [...checked].sort();
    onAdd({
      schema: '',
      table: sourceSetLabel(cfg),
      sourceSet: cfg,
      sinkTable: sink.trim().toUpperCase(),
      memberCount: members.length,
    });
    onOpenChange(false);
  };

  const append = (setter: (fn: (v: string) => string) => void) => (tk: string) => setter((v) => v + tk);
  const fmt = (n: number | null | undefined) => (n ?? 0).toLocaleString('vi-VN');
  const ex = oracle
    ? { schema: 'CCS_{member}', periodic: 'DANHBA_{MMYYYY}', snapshot: 'THUEBAO', sink: 'DANHBA_TONGHOP' }
    : { schema: 'shop_{member}', periodic: 'orders_{YYYYMM}', snapshot: 'sales_{member}', sink: 'ORDERS_ALL' };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-3xl grid-cols-[minmax(0,1fr)]">
        <DialogHeader>
          <DialogTitle className="flex items-center gap-2">
            <Layers className="h-4 w-4" /> Gộp nhiều bảng vào 1 bảng đích
          </DialogTitle>
          <DialogDescription>
            Các bảng cùng cấu trúc, tên khác nhau ở <code>{MEMBER}</code> hoặc ở kỳ, được nạp vào một bảng.
          </DialogDescription>
        </DialogHeader>

        <div className="space-y-3">
          <div className="flex flex-wrap items-center gap-2">
            {(['periodic', 'snapshot'] as const).map((k) => (
              <Button key={k} type="button" size="sm" variant={kind === k ? 'default' : 'outline'} onClick={() => setKind(k)}>
                {k === 'periodic' ? 'Theo kỳ (kỳ trong tên bảng)' : 'Hiện trạng (thay cả bảng)'}
              </Button>
            ))}
            {kind === 'snapshot' && (
              <div className="flex items-center gap-1 text-xs sm:ml-auto">
                <span className="text-muted-foreground">Chụp lại:</span>
                {(Object.keys(EVERY_LABEL) as (keyof typeof EVERY_LABEL)[]).map((k) => (
                  <button
                    key={k}
                    type="button"
                    className={`rounded px-2 py-1 ${every === k ? 'bg-secondary font-medium' : 'text-muted-foreground hover:bg-muted'}`}
                    onClick={() => setEvery(k)}
                  >
                    {EVERY_LABEL[k]}
                  </button>
                ))}
              </div>
            )}
          </div>

          <div className="grid grid-cols-[minmax(0,1fr)] gap-3 md:grid-cols-3">
            <div className="space-y-1">
              <Label className="text-xs">Schema nguồn</Label>
              <Input value={schema} onChange={(e) => setSchema(e.target.value)} placeholder={ex.schema} className="h-8 py-1 font-mono text-xs" />
              <TokenChips tokens={[MEMBER]} onPick={append(setSchema)} />
            </div>
            <div className="space-y-1">
              <Label className="text-xs">Tên bảng nguồn</Label>
              <Input
                value={table}
                onChange={(e) => setTable(e.target.value)}
                placeholder={kind === 'periodic' ? ex.periodic : ex.snapshot}
                className="h-8 py-1 font-mono text-xs"
              />
              <TokenChips tokens={kind === 'periodic' ? [MEMBER, ...PERIOD_TOKENS] : [MEMBER]} onPick={append(setTable)} />
              {tokenError && <p className="text-[11px] text-destructive">{tokenError}</p>}
            </div>
            <div className="space-y-1">
              <Label className="text-xs">Bảng đích</Label>
              <Input value={sink} onChange={(e) => setSink(e.target.value)} placeholder={ex.sink} className="h-8 py-1 font-mono text-xs" />
            </div>
          </div>

          <button type="button" className="flex items-center gap-1 text-xs text-muted-foreground" onClick={() => setAdvanced((v) => !v)}>
            {advanced ? <ChevronDown className="h-3 w-3" /> : <ChevronRight className="h-3 w-3" />} Nâng cao
          </button>
          {advanced && (
            <div className="grid grid-cols-[minmax(0,1fr)] gap-3 rounded-md border bg-muted/20 p-3 md:grid-cols-3">
              {many && (
                <div className="space-y-1">
                  <Label className="text-xs">Cột ghi mã thành viên</Label>
                  <Input value={memberColumn} onChange={(e) => setMemberColumn(e.target.value)} placeholder={name('member_code')} className="h-8 py-1 font-mono text-xs" />
                </div>
              )}
              {kind === 'periodic' && (
                <>
                  <div className="space-y-1">
                    <Label className="text-xs">Cột ghi kỳ</Label>
                    <Input value={periodColumn} onChange={(e) => setPeriodColumn(e.target.value)} placeholder={name('period_key')} className="h-8 py-1 font-mono text-xs" />
                  </div>
                  <div className="space-y-1">
                    <Label className="text-xs">Kỳ bắt đầu</Label>
                    <Input value={firstPeriod} onChange={(e) => setFirstPeriod(e.target.value)} placeholder="trống = kỳ gần nhất" className="h-8 py-1 font-mono text-xs" />
                  </div>
                </>
              )}
              <div className="space-y-1">
                <Label className="text-xs">Cột luôn để trống</Label>
                <Input value={nullColumns} onChange={(e) => setNullColumns(e.target.value)} className="h-8 py-1 font-mono text-xs" />
              </div>
              <div className="space-y-1">
                <Label className="text-xs">Khung giờ chạy tự động</Label>
                <Input value={runWindow} onChange={(e) => setRunWindow(e.target.value)} placeholder="trống = mọi lúc" className="h-8 py-1 font-mono text-xs" />
              </div>
              {oracle && (
                <div className="space-y-1">
                  <Label className="text-xs">Đọc qua db link</Label>
                  <Input value={dbLink} onChange={(e) => setDbLink(e.target.value)} className="h-8 py-1 font-mono text-xs" />
                </div>
              )}
            </div>
          )}

          <div className="flex items-end gap-2">
            {kind === 'periodic' && (
              <div className="space-y-1">
                <Label className="text-xs">Xem trước kỳ</Label>
                <Input value={period} onChange={(e) => setPeriod(e.target.value)} placeholder="gần nhất" className="h-8 w-32 py-1 font-mono text-xs" />
              </div>
            )}
            <Button type="button" size="sm" variant="secondary" disabled={!canPreview || loading} onClick={runPreview}>
              {loading && <Loader2 className="mr-1 h-3 w-3 animate-spin" />} Xem trước
            </Button>
          </div>

          {preview && (
            <div className="space-y-2 rounded-md border p-3 text-xs">
              <div className="flex flex-wrap gap-2">
                <Badge variant="secondary">{preview.member_count} bảng{preview.period ? ` · kỳ ${preview.period}` : ''}</Badge>
                <Badge variant="secondary">~{fmt(preview.rows_estimate)} dòng</Badge>
                <Badge variant="secondary">{preview.structures.length} kiểu cấu trúc · {preview.union_columns} cột</Badge>
                <Badge variant={preview.target_exists ? 'secondary' : 'outline'}>
                  {preview.target_exists ? 'Bảng đích đã có' : 'Bảng đích sẽ được tạo'}
                </Badge>
              </div>
              {preview.blocked && (
                <p className="flex gap-1 text-destructive"><AlertTriangle className="h-3.5 w-3.5 shrink-0" /> {preview.blocked}</p>
              )}
              {(preview.contract.added?.length ?? 0) > 0 && preview.target_exists && (
                <p>Cột mới sẽ thêm vào đích: <span className="font-mono">{preview.contract.added!.join(', ')}</span></p>
              )}
              {(preview.contract.warnings ?? []).map((w) => (
                <p key={w} className="text-amber-600 dark:text-amber-400">• {w}</p>
              ))}
              {preview.new.length > 0 && (
                <p className="text-amber-600 dark:text-amber-400">Thành viên chưa chọn: {preview.new.join(', ')}</p>
              )}
              {preview.missing.length > 0 && (
                <p className="text-destructive">Không thấy bảng của: {preview.missing.join(', ')}</p>
              )}
              {pattern && (
                <>
                  <div className="flex items-center justify-between">
                    <span className="font-medium">Thành viên được nạp ({checked.size}/{preview.members.length})</span>
                    <span className="space-x-2">
                      <button type="button" className="underline" onClick={() => setChecked(new Set(preview.members.map((m) => m.code)))}>Chọn hết</button>
                      <button type="button" className="underline" onClick={() => setChecked(new Set())}>Bỏ hết</button>
                    </span>
                  </div>
                  <ScrollArea className={`rounded border ${preview.members.length > 12 ? 'h-36' : ''}`}>
                    <div className="grid grid-cols-2 gap-x-3 gap-y-1 p-2 sm:grid-cols-4">
                      {preview.members.map((m) => (
                        <label key={m.code} className="flex min-w-0 items-center gap-1.5" title={`${m.owner}.${m.table}`}>
                          <Checkbox
                            checked={checked.has(m.code)}
                            onCheckedChange={(v) => setChecked((prev) => {
                              const next = new Set(prev);
                              if (v) next.add(m.code); else next.delete(m.code);
                              return next;
                            })}
                          />
                          <span className="truncate font-mono">{m.code}</span>
                          <span className="shrink-0 text-muted-foreground">{m.num_rows == null ? '?' : m.num_rows === 0 ? 'rỗng' : fmt(m.num_rows)}</span>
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
