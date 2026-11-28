// Per-table reconciliation rules UI (migration 061).
//
// Operator workflow:
// 1. Toggle "Per-table rules" ON in ReconciliationTab → this component renders.
// 2. Each pipeline_tables row gets a card. Operator clicks "Enable rule" →
//    creates a 'auto' rule (SQL derived from sync_mode + watermark_column).
// 3. Auto preview shown read-only so operator can sanity-check the derived
//    SELECT/WHERE before scheduling. If incorrect → flip to 'custom' and edit.
// 4. Per-rule "Test now" button hits POST /recon-rules/{id}/test → renders
//    counts + status inline without writing to reconciliation_log.
// 5. Tolerance override (CDC only): NULL → falls back to pipeline default.
//
// Why one file: rules list + row card + edit dialog + test result are
// tightly coupled (state flows down 1-2 levels). Splitting would just
// shuffle props around without helping readability. Keep cohesion.
import { useEffect, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { toast } from 'sonner';
import {
  AlertCircle,
  CheckCircle2,
  Loader2,
  Pencil,
  Plus,
  Trash2,
  XCircle,
  Zap,
} from 'lucide-react';

import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent } from '@/components/ui/card';
import { ConfirmDialog } from '@/components/ui/confirm-dialog';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Switch } from '@/components/ui/switch';
import { Textarea } from '@/components/ui/textarea';
import {
  useCreateReconRule,
  useDeleteReconRule,
  useReconRules,
  useTestReconRule,
  useUpdateReconRule,
} from '@/hooks/useReconRules';
import { useAppConfig } from '@/hooks/useAppConfig';
import { cn, safeClipboardWrite } from '@/lib/utils';
import { toastApiError } from '@/lib/apiError';
import type {
  Pipeline,
  PipelineTable,
  ReconComparisonMode,
  ReconRule,
  ReconRuleTestResult,
} from '@/types/pipeline';
import { APP_TIMEZONE } from '@/lib/formatters';

interface Props {
  pipe: Pipeline;
  tables: PipelineTable[];
}

function fmtNum(n: number | null): string {
  if (n == null) return '—';
  return n.toLocaleString('vi-VN');
}

function fmtClockTime(d: Date): string {
  return d.toLocaleTimeString('vi-VN', {
    timeZone: APP_TIMEZONE, hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false,
  });
}

// Reverse-lookup: pipeline_table_id → rule. Faster than nested .find() per
// table when there are many tables (multi-table CDC pipelines easily hit 20+).
function indexByTable(rules: ReconRule[]): Map<string, ReconRule> {
  const m = new Map<string, ReconRule>();
  for (const r of rules) m.set(r.pipeline_table_id, r);
  return m;
}

// ─── SQL preview formatting ──────────────────────────────────────────────
//
// BE trả về SQL "raw":
//   - Source (incremental): `/* AUTO:incremental:oracle */ SELECT COUNT(*) FROM T WHERE X >= :ngay ...`
//   - Source (full_load):   `/* AUTO:full_load */ SELECT COUNT(*) FROM T`
//   - Dest condition:       `X >= :ngay AND X < ...`  hoặc  `1=1`
//
// Đây là dạng có ích cho executor (giữ bind param). Nhưng đọc thì rối:
//   - Marker `/* AUTO:… */` là chi tiết nội bộ
//   - `:ngay` là placeholder, user thấy giá trị thật thì trực quan hơn
//   - Dest chỉ trả WHERE fragment → phải render thành full SELECT
//   - Với full_load, `1=1` là no-op → nên bỏ hẳn WHERE thay vì hiện `WHERE 1=1`
//
// Các helper dưới đây làm đúng những việc đó — thuần view, không đụng BE.
function stripAutoComment(sql: string): string {
  return sql.replace(/^\/\*\s*AUTO:[^*]*\*\/\s*/i, '');
}
function substituteNgay(sql: string, isoDate: string): string {
  return sql.replace(/:ngay/g, `'${isoDate}'`);
}
function formatSourcePreview(raw: string | null, isoDate: string | null): string {
  if (!raw) return '—';
  let sql = stripAutoComment(raw);
  // full_load thỉnh thoảng có `WHERE 1=1` do predicates rỗng — bỏ hẳn.
  sql = sql.replace(/\s+WHERE\s+1\s*=\s*1\s*$/i, '');
  if (isoDate) sql = substituteNgay(sql, isoDate);
  return sql;
}
function formatDestPreview(
  condition: string | null,
  sinkDb: string | null | undefined,
  sinkTable: string | null | undefined,
  isoDate: string | null,
): string {
  if (!sinkTable) return '—';
  const fqn = sinkDb ? `${sinkDb}.${sinkTable}` : sinkTable;
  const cond = (condition ?? '').trim();
  if (!cond || cond === '1=1') {
    return `SELECT COUNT(*) FROM ${fqn}`;
  }
  const bound = isoDate ? substituteNgay(cond, isoDate) : cond;
  return `SELECT COUNT(*) FROM ${fqn}\nWHERE ${bound}`;
}
function todayIso(): string {
  // The business day in the app timezone. A viewer whose machine runs on UTC
  // got yesterday's date between midnight and 07:00 Vietnam time.
  return new Intl.DateTimeFormat('en-CA', { timeZone: APP_TIMEZONE }).format(new Date());
}

// Captured test result + the timestamp it landed locally. Server-side
// duration_ms tells you how long the test took; this tells operators
// when they last pressed the button (banking audits care about that).
interface CapturedTest {
  result: ReconRuleTestResult;
  capturedAt: Date;
}

export default function PerTableReconRules({ pipe, tables }: Props) {
  const { t } = useTranslation();
  const { data, isLoading, error } = useReconRules(pipe.id, pipe.reconciliation_enabled);
  const createMu = useCreateReconRule(pipe.id);

  const rules = data?.items ?? [];
  const ruleByTable = indexByTable(rules);

  // Per-row local state (which row's edit dialog is open, last test result).
  const [editingRule, setEditingRule] = useState<ReconRule | null>(null);
  const [testResults, setTestResults] = useState<Record<string, CapturedTest>>(
    {},
  );

  const onQuickEnable = async (table: PipelineTable) => {
    try {
      await createMu.mutateAsync({
        pipeline_table_id: table.id,
        // Always default 'auto' — operator can flip later. This matches the
        // user-facing promise that "Bật" creates a sensible-default rule
        // without forcing SQL authoring up front.
        mode: 'auto',
        enabled: true,
      });
      toast.success(t('pipelines.detail.recon.ruleEnabledToast'));
    } catch (e: unknown) {
      toastApiError(e, t('pipelines.detail.recon.createFailed', 'Tạo recon rule thất bại'));
    }
  };

  // Bulk-enable: fan out one create call per table that doesn't already
  // have a rule. Promise.allSettled so a single failure doesn't abort the
  // whole batch — partial success is still useful (operator can retry the
  // failed rows individually).
  const tablesWithoutRule = tables.filter((tbl) => !ruleByTable.has(tbl.id));
  // One request at a time with the button locked for the whole batch:
  // N parallel POSTs left the button clickable between them (a second click
  // fanned out again) and hammered the API on wide pipelines.
  const [bulkProgress, setBulkProgress] = useState<{ done: number; total: number } | null>(null);
  const onBulkEnable = async () => {
    if (tablesWithoutRule.length === 0 || bulkProgress) return;
    const targets = [...tablesWithoutRule];
    const results: PromiseSettledResult<unknown>[] = [];
    setBulkProgress({ done: 0, total: targets.length });
    for (const tbl of targets) {
      try {
        results.push({ status: 'fulfilled', value: await createMu.mutateAsync({
          pipeline_table_id: tbl.id,
          mode: 'auto',
          enabled: true,
        }) });
      } catch (reason) {
        results.push({ status: 'rejected', reason });
      }
      setBulkProgress({ done: results.length, total: targets.length });
    }
    setBulkProgress(null);
    const ok = results.filter((r) => r.status === 'fulfilled').length;
    const fail = results.length - ok;
    if (fail === 0) {
      toast.success(
        t('pipelines.detail.recon.bulkEnabledToast', { count: ok }),
      );
    } else {
      toast.warning(
        t('pipelines.detail.recon.bulkPartialToast', { ok, fail }),
      );
    }
  };

  if (!pipe.reconciliation_enabled) {
    return null;
  }
  if (isLoading) {
    return (
      <p className="text-sm text-muted-foreground">
        <Loader2 className="inline h-3 w-3 mr-1 animate-spin" />
        {t('common.loading')}
      </p>
    );
  }
  if (error) {
    return (
      <p className="text-sm text-red-600">
        {t('pipelines.detail.recon.rulesLoadError')}
      </p>
    );
  }

  if (tables.length === 0) {
    return (
      <p className="text-sm text-muted-foreground">
        {t('pipelines.detail.recon.noTablesHint')}
      </p>
    );
  }

  return (
    <div className="space-y-3">
      <div className="flex items-center justify-between gap-3 flex-wrap">
        <p className="text-xs text-muted-foreground">
          {t('pipelines.detail.recon.perTableHint')}
        </p>
        {tablesWithoutRule.length > 0 && (
          <Button
            size="sm"
            variant="outline"
            onClick={() => void onBulkEnable()}
            disabled={createMu.isPending || bulkProgress !== null}
          >
            {bulkProgress && (
              <span className="mr-1 tabular-nums">{bulkProgress.done}/{bulkProgress.total}</span>
            )}
            {createMu.isPending || bulkProgress ? (
              <Loader2 className="h-3.5 w-3.5 mr-1 animate-spin" />
            ) : (
              <Zap className="h-3.5 w-3.5 mr-1" />
            )}
            {t('pipelines.detail.recon.bulkEnableAll', {
              count: tablesWithoutRule.length,
            })}
          </Button>
        )}
      </div>

      {tables.map((tbl) => {
        const rule = ruleByTable.get(tbl.id) ?? null;
        const captured = rule ? testResults[rule.id] : undefined;
        return (
          <RuleRowCard
            key={tbl.id}
            pipe={pipe}
            table={tbl}
            rule={rule}
            captured={captured}
            onCreate={() => onQuickEnable(tbl)}
            onEdit={() => rule && setEditingRule(rule)}
            onTestResult={(r) =>
              setTestResults((prev) => ({
                ...prev,
                [r.rule_id]: { result: r, capturedAt: new Date() },
              }))
            }
            createPending={createMu.isPending}
          />
        );
      })}

      {editingRule && (
        <RuleEditDialog
          pipelineId={pipe.id}
          rule={editingRule}
          onClose={() => setEditingRule(null)}
        />
      )}
    </div>
  );
}

// ─── Per-table row card ──────────────────────────────────────────────────

interface RowProps {
  pipe: Pipeline;
  table: PipelineTable;
  rule: ReconRule | null;
  captured: CapturedTest | undefined;
  onCreate: () => void;
  onEdit: () => void;
  onTestResult: (r: ReconRuleTestResult) => void;
  createPending: boolean;
}

function RuleRowCard({
  pipe,
  table,
  rule,
  captured,
  onCreate,
  onEdit,
  onTestResult,
  createPending,
}: RowProps) {
  const { t } = useTranslation();
  const testMu = useTestReconRule(pipe.id);
  const deleteMu = useDeleteReconRule(pipe.id);
  const updateMu = useUpdateReconRule(pipe.id);
  const appConfig = useAppConfig();

  // Controlled <details> so mode flips actually reopen the SQL preview.
  // Auto rules collapse by default (preview is implicit); custom expands.
  const [previewOpen, setPreviewOpen] = useState(rule?.mode === 'custom');
  useEffect(() => {
    setPreviewOpen(rule?.mode === 'custom');
  }, [rule?.mode]);
  // SQL preview luôn hiển thị dạng bound (`:ngay` → hôm nay) để user copy
  // chạy được ngay. Toggle "dạng tham số" đã bỏ (2026-08-13 audit — user
  // phản hồi toggle là nhiễu).
  const isoDate = todayIso();

  const sinkDb =
    appConfig.data?.lakehouse_database ?? pipe.sink_database ?? null;
  const rawSourceSql =
    rule?.mode === 'auto' ? rule.resolved_source_sql : rule?.count_source_sql;
  const rawCondition =
    rule?.mode === 'auto' ? rule.resolved_condition : rule?.count_condition;
  const sourcePreview = formatSourcePreview(rawSourceSql ?? null, isoDate);
  const destPreview = formatDestPreview(
    rawCondition ?? null,
    sinkDb,
    table.sink_table,
    isoDate,
  );

  // ConfirmDialog state. Open is local because the dialog is dismissable
  // and doesn't need to survive parent re-render.
  const [confirmingDelete, setConfirmingDelete] = useState(false);

  const onTest = async () => {
    if (!rule) return;
    try {
      const result = await testMu.mutateAsync({ ruleId: rule.id });
      onTestResult(result);
    } catch (e: unknown) {
      toastApiError(e, t('pipelines.detail.recon.testFailed', 'Chạy recon test thất bại'));
    }
  };

  const onToggleEnabled = async () => {
    if (!rule) return;
    try {
      await updateMu.mutateAsync({
        ruleId: rule.id,
        payload: { enabled: !rule.enabled },
      });
    } catch (e: unknown) {
      toastApiError(e, t('pipelines.detail.recon.toggleFailed', 'Đổi trạng thái recon rule thất bại'));
    }
  };

  const doDelete = async () => {
    if (!rule) return;
    try {
      await deleteMu.mutateAsync(rule.id);
      toast.success(t('pipelines.detail.recon.deletedToast'));
    } catch (e: unknown) {
      toastApiError(e, t('pipelines.detail.recon.deleteFailed', 'Xóa recon rule thất bại'));
    }
  };

  return (
    <Card className={cn(rule && !rule.enabled && 'opacity-60')}>
      <CardContent className="p-4 space-y-3">
        {/* Header: table identity + status chips + actions */}
        <div className="flex items-start justify-between gap-3">
          <div className="min-w-0">
            <div className="flex items-center gap-2 flex-wrap">
              <span className="font-mono text-sm truncate">
                {table.source_schema
                  ? `${table.source_schema}.${table.source_table}`
                  : table.source_table}
              </span>
              <span className="text-muted-foreground">→</span>
              <span className="font-mono text-sm truncate">
                {table.sink_table}
              </span>
            </div>
            <div className="flex items-center gap-1.5 mt-1.5 flex-wrap">
              <Badge
                variant="outline"
                className="text-[10px] font-normal"
                title={table.sync_mode}
              >
                {t(`pipelines.syncMode.${table.sync_mode}`, table.sync_mode)}
              </Badge>
              {table.watermark_column && (
                <Badge variant="outline" className="text-[10px] font-normal">
                  wm: {table.watermark_column}
                </Badge>
              )}
              {rule && (
                <Badge
                  variant={rule.mode === 'auto' ? 'secondary' : 'default'}
                  className="text-[10px]"
                >
                  {rule.mode === 'auto'
                    ? t('pipelines.detail.recon.modeAuto')
                    : t('pipelines.detail.recon.modeCustom')}
                </Badge>
              )}
              {rule && rule.comparison_mode !== 'count' && (
                <Badge variant="outline" className="text-[10px] font-normal">
                  {rule.comparison_mode === 'checksum'
                    ? t('pipelines.detail.recon.cmpChecksum')
                    : t('pipelines.detail.recon.cmpSampledChecksum', {
                        pct: rule.sample_percent ?? '—',
                      })}
                </Badge>
              )}
            </div>
          </div>

          <div className="flex items-center gap-1 shrink-0">
            {rule ? (
              <>
                <Switch
                  checked={rule.enabled}
                  onCheckedChange={onToggleEnabled}
                  disabled={updateMu.isPending}
                  aria-label={t('pipelines.detail.recon.ruleToggleLabel', {
                    table: `${table.source_schema}.${table.source_table}`,
                  })}
                />
                <Button
                  size="sm"
                  variant="outline"
                  onClick={onTest}
                  disabled={testMu.isPending}
                >
                  {testMu.isPending && (
                    <Loader2 className="h-3 w-3 mr-1 animate-spin" />
                  )}
                  {t('pipelines.detail.recon.testNow')}
                </Button>
                <Button
                  size="icon"
                  variant="ghost"
                  onClick={onEdit}
                  aria-label={t('pipelines.detail.recon.editRuleLabel', {
                    table: `${table.source_schema}.${table.source_table}`,
                  })}
                >
                  <Pencil className="h-3.5 w-3.5" />
                </Button>
                <Button
                  size="icon"
                  variant="ghost"
                  onClick={() => setConfirmingDelete(true)}
                  disabled={deleteMu.isPending}
                  aria-label={t('pipelines.detail.recon.deleteRuleLabel', {
                    table: `${table.source_schema}.${table.source_table}`,
                  })}
                >
                  <Trash2 className="h-3.5 w-3.5" />
                </Button>
              </>
            ) : (
              <Button
                size="sm"
                onClick={onCreate}
                disabled={createPending}
              >
                {createPending && (
                  <Loader2 className="h-3 w-3 mr-1 animate-spin" />
                )}
                <Plus className="h-3.5 w-3.5 mr-1" />
                {t('pipelines.detail.recon.enableRule')}
              </Button>
            )}
          </div>
        </div>

        {/* SQL preview — hai câu SELECT COUNT(*) đầy đủ (nguồn + đích).
            Đã bỏ marker AUTO, thay `:ngay` bằng ngày hôm nay (mặc định), có
            toggle về dạng tham số nếu user muốn copy chạy client SQL. Full-
            load bỏ WHERE 1=1. Đích render `SELECT COUNT(*) FROM sink_db.tbl
            [WHERE …]` thay vì chỉ WHERE fragment như trước. */}
        {rule && (
          <details
            className="text-[11px] text-muted-foreground"
            open={previewOpen}
            onToggle={(e) => setPreviewOpen((e.target as HTMLDetailsElement).open)}
          >
            <summary className="cursor-pointer select-none hover:text-foreground">
              {t('pipelines.detail.recon.viewSql')}
            </summary>
            <div className="mt-2 space-y-3">
              <div>
                <div className="flex items-center justify-between gap-2 mb-1">
                  <Label className="text-[10px] uppercase tracking-wide">
                    {t(
                      'pipelines.detail.recon.sourceSqlLabelV2',
                      'Câu đếm trên NGUỒN',
                    )}
                    <span className="ml-2 text-muted-foreground/70 normal-case tracking-normal">
                      {t(
                        'pipelines.detail.recon.previewNote',
                        '(mẫu cho hôm nay {{date}})',
                        { date: isoDate },
                      )}
                    </span>
                  </Label>
                  <button
                    type="button"
                    onClick={async () => {
                      if (await safeClipboardWrite(sourcePreview)) toast.success(t('common.copied', 'Đã sao chép'));
                      else toast.error(t('common.copyFailed', 'Không sao chép được'));
                    }}
                    className="text-[10px] text-muted-foreground hover:text-foreground"
                  >
                    {t('common.copy', 'Copy')}
                  </button>
                </div>
                <pre className="mt-1 rounded bg-muted/40 p-2 font-mono text-[11px] overflow-x-auto whitespace-pre-wrap break-all">
                  {sourcePreview}
                </pre>
              </div>
              <div>
                <div className="flex items-center justify-between gap-2 mb-1">
                  <Label className="text-[10px] uppercase tracking-wide">
                    {t(
                      'pipelines.detail.recon.destSqlLabelV2',
                      'Câu đếm trên ĐÍCH',
                    )}
                  </Label>
                  <button
                    type="button"
                    onClick={async () => {
                      if (await safeClipboardWrite(destPreview)) toast.success(t('common.copied', 'Đã sao chép'));
                      else toast.error(t('common.copyFailed', 'Không sao chép được'));
                    }}
                    className="text-[10px] text-muted-foreground hover:text-foreground"
                  >
                    {t('common.copy', 'Copy')}
                  </button>
                </div>
                <pre className="mt-1 rounded bg-muted/40 p-2 font-mono text-[11px] overflow-x-auto whitespace-pre-wrap break-all">
                  {destPreview}
                </pre>
              </div>
              {rule.tolerance_seconds != null && (
                <p className="text-[10px]">
                  {t('pipelines.detail.recon.toleranceOverride', {
                    seconds: rule.tolerance_seconds,
                  })}
                </p>
              )}
            </div>
          </details>
        )}

        {/* Inline test result. Stays visible until next test or page reload. */}
        {captured && <TestResultBlock captured={captured} />}
      </CardContent>

      {/* shadcn ConfirmDialog — matches the banking-grade tone everywhere
          else in the app (audit memory feedback_destructive_type_to_confirm:
          delete is recoverable via re-enable, so no type-to-confirm needed). */}
      <ConfirmDialog
        open={confirmingDelete}
        onOpenChange={setConfirmingDelete}
        title={t('pipelines.detail.recon.deleteTitle')}
        description={t('pipelines.detail.recon.deleteConfirm')}
        confirmLabel={t('common.delete')}
        tone="danger"
        onConfirm={doDelete}
      />
    </Card>
  );
}

// ─── Inline test result panel ────────────────────────────────────────────

function TestResultBlock({ captured }: { captured: CapturedTest }) {
  const { t } = useTranslation();
  const { result, capturedAt } = captured;
  const StatusIcon =
    result.status === 'MATCH'
      ? CheckCircle2
      : result.status === 'UNMATCH'
        ? AlertCircle
        : XCircle;
  const tone =
    result.status === 'MATCH'
      ? 'text-emerald-600 bg-emerald-50 border-emerald-200 dark:bg-emerald-950 dark:text-emerald-300 dark:border-emerald-800'
      : result.status === 'UNMATCH'
        ? 'text-amber-700 bg-amber-50 border-amber-200 dark:bg-amber-950 dark:text-amber-300 dark:border-amber-800'
        : 'text-red-700 bg-red-50 border-red-200 dark:bg-red-950 dark:text-red-300 dark:border-red-800';

  const showChecksum = result.comparison_mode !== 'count';

  return (
    <div className={cn('rounded border p-2 text-xs flex items-start gap-2', tone)}>
      <StatusIcon className="h-4 w-4 mt-0.5 shrink-0" />
      <div className="flex-1 min-w-0">
        <div className="font-medium">
          <span title={result.status}>
            {result.status === 'MATCH'
              ? t('pipelines.detail.recon.statusMatch', 'Khớp')
              : result.status === 'UNMATCH'
                ? t('pipelines.detail.recon.statusUnmatch', 'Lệch')
                : t('pipelines.detail.recon.statusError', 'Lỗi')}
          </span>
          {' · '}
          {t('pipelines.detail.recon.colSource')}={fmtNum(result.count_source)} ·{' '}
          {t('pipelines.detail.recon.colDest')}={fmtNum(result.count_dest)} ·{' '}
          {t('pipelines.detail.recon.colDiff')}={fmtNum(result.diff_count)} · {result.duration_ms}ms
        </div>
        {showChecksum && (
          <div className="text-[10px] mt-1 font-mono break-all">
            <span className="opacity-70">
              {t('pipelines.detail.recon.checksumLabel')}:{' '}
            </span>
            {result.source_checksum ?? '—'} / {result.dest_checksum ?? '—'}
            {result.checksum_match != null && (
              <span className="ml-2 font-sans not-italic">
                {result.checksum_match
                  ? t('pipelines.detail.recon.checksumMatch')
                  : t('pipelines.detail.recon.checksumMismatch')}
              </span>
            )}
            {result.comparison_mode === 'sampled_checksum' && result.sample_percent_used != null && (
              <span className="ml-2 font-sans not-italic opacity-70">
                ({t('pipelines.detail.recon.sampleUsed', { pct: result.sample_percent_used })})
              </span>
            )}
          </div>
        )}
        <div className="text-[10px] mt-0.5 opacity-80 flex items-center gap-2">
          <span>
            {t('pipelines.detail.recon.testNgay', { ngay: result.ngay })}
          </span>
          <span aria-hidden>·</span>
          <span>
            {t('pipelines.detail.recon.lastTestedAt', {
              time: fmtClockTime(capturedAt),
            })}
          </span>
        </div>
        {result.error_message && (
          <div className="text-[10px] mt-1 font-mono">{result.error_message}</div>
        )}
      </div>
    </div>
  );
}

// ─── Edit dialog (mode + SQL + tolerance) ────────────────────────────────

interface EditProps {
  pipelineId: string;
  rule: ReconRule;
  onClose: () => void;
}

function RuleEditDialog({ pipelineId, rule, onClose }: EditProps) {
  const { t } = useTranslation();
  const updateMu = useUpdateReconRule(pipelineId);

  // Local form state seeded from rule. We don't sync after open — operator
  // can hit Cancel to discard. Re-opening pulls fresh rule from props.
  const [mode, setMode] = useState<'auto' | 'custom'>(rule.mode);
  const [sourceSql, setSourceSql] = useState(rule.count_source_sql ?? '');
  const [condition, setCondition] = useState(rule.count_condition ?? '');
  const [tolerance, setTolerance] = useState<string>(
    rule.tolerance_seconds != null ? String(rule.tolerance_seconds) : '',
  );
  // Mig 063 — comparison axis: count / checksum / sampled_checksum.
  const [comparisonMode, setComparisonMode] = useState<ReconComparisonMode>(
    rule.comparison_mode,
  );
  const [samplePercent, setSamplePercent] = useState<string>(
    rule.sample_percent != null ? String(rule.sample_percent) : '10',
  );
  // Comma-separated input for checksum columns. Kept as raw string so users
  // can type freely; we split + trim on save. Empty list = backend defaults
  // to pt.field_mappings[*].source_column.
  const [checksumColsRaw, setChecksumColsRaw] = useState<string>(
    (rule.checksum_columns ?? []).join(', '),
  );

  // checksum/sampled_checksum is only meaningful for mode='auto' (custom mode
  // already has the operator's hand-rolled SQL — they should write their own
  // checksum SQL if they need it). Force back to count if user flips to custom.
  useEffect(() => {
    if (mode === 'custom' && comparisonMode !== 'count') {
      setComparisonMode('count');
    }
  }, [mode, comparisonMode]);

  const onSave = async () => {
    if (mode === 'custom' && (!sourceSql.trim() || !condition.trim())) {
      toast.error(t('pipelines.detail.recon.errMissingSql'));
      return;
    }
    const tolNum = tolerance.trim() === '' ? null : Number(tolerance);
    if (
      tolNum != null &&
      (Number.isNaN(tolNum) || tolNum < 0 || tolNum > 86400 || !Number.isInteger(tolNum))
    ) {
      toast.error(t('pipelines.detail.recon.errInvalidTolerance'));
      return;
    }
    // Validate sample_percent only when sampled mode is active.
    let sampleNum: number | null = null;
    if (comparisonMode === 'sampled_checksum') {
      const parsed = Number(samplePercent);
      if (Number.isNaN(parsed) || parsed < 0.01 || parsed > 100) {
        toast.error(t('pipelines.detail.recon.errInvalidSample'));
        return;
      }
      sampleNum = parsed;
    }
    const cols =
      comparisonMode === 'count'
        ? null
        : checksumColsRaw
            .split(',')
            .map((s) => s.trim())
            .filter(Boolean);
    try {
      await updateMu.mutateAsync({
        ruleId: rule.id,
        payload: {
          mode,
          comparison_mode: comparisonMode,
          sample_percent: sampleNum,
          checksum_columns: cols && cols.length > 0 ? cols : null,
          count_source_sql: mode === 'custom' ? sourceSql.trim() : null,
          count_condition: mode === 'custom' ? condition.trim() : null,
          tolerance_seconds: tolNum,
        },
      });
      toast.success(t('pipelines.detail.recon.savedToast'));
      onClose();
    } catch (e: unknown) {
      toastApiError(e, t('pipelines.detail.recon.saveFailed', 'Lưu recon rule thất bại'));
    }
  };

  return (
    <Dialog open onOpenChange={(open) => !open && onClose()}>
      <DialogContent dismissOnOutsideClick={false} className="max-h-[90dvh] max-w-2xl overflow-y-auto">
        <DialogHeader>
          <DialogTitle>
            {t('pipelines.detail.recon.editTitle', { table: rule.sink_table })}
          </DialogTitle>
          <DialogDescription>
            {t('pipelines.detail.recon.editHint')}
          </DialogDescription>
        </DialogHeader>

        <div className="space-y-4">
          <div className="flex items-center gap-3 rounded-md border p-3">
            <div className="flex-1">
              <Label className="text-sm">
                {t('pipelines.detail.recon.modeLabel')}
              </Label>
              <p className="text-xs text-muted-foreground mt-1">
                {mode === 'auto'
                  ? t('pipelines.detail.recon.modeAutoHint')
                  : t('pipelines.detail.recon.modeCustomHint')}
              </p>
            </div>
            <Switch
              checked={mode === 'custom'}
              onCheckedChange={(v) => setMode(v ? 'custom' : 'auto')}
            />
            <span className="text-xs font-medium w-14">
              {mode === 'custom'
                ? t('pipelines.detail.recon.modeCustom')
                : t('pipelines.detail.recon.modeAuto')}
            </span>
          </div>

          {mode === 'custom' && (
            <>
              <div className="space-y-2">
                <Label className="text-sm">
                  {t('pipelines.detail.recon.sourceSqlLabel')}
                </Label>
                <Textarea
                  value={sourceSql}
                  onChange={(e) => setSourceSql(e.target.value)}
                  placeholder="SELECT count(*) FROM core.tbl_loan WHERE date_partition = :ngay"
                  rows={3}
                  className="font-mono text-xs"
                />
                <p className="text-[11px] text-muted-foreground">
                  {t('pipelines.detail.recon.sourceSqlHint')}
                </p>
              </div>
              <div className="space-y-2">
                <Label className="text-sm">
                  {t('pipelines.detail.recon.conditionLabel')}
                </Label>
                <Textarea
                  value={condition}
                  onChange={(e) => setCondition(e.target.value)}
                  placeholder="date_partition = :ngay"
                  rows={2}
                  className="font-mono text-xs"
                />
                <p className="text-[11px] text-muted-foreground">
                  {t('pipelines.detail.recon.conditionHint')}
                </p>
              </div>
            </>
          )}

          {mode === 'auto' && (
            <div className="space-y-2 rounded-md border bg-muted/30 p-3">
              <Label className="text-[10px] uppercase tracking-wide">
                {t('pipelines.detail.recon.autoPreviewLabel')}
              </Label>
              <pre className="mt-1 rounded bg-background p-2 font-mono text-[11px] whitespace-pre-wrap break-all">
                {rule.resolved_source_sql || '—'}
              </pre>
              <pre className="mt-1 rounded bg-background p-2 font-mono text-[11px] whitespace-pre-wrap break-all">
                {rule.resolved_condition || '—'}
              </pre>
            </div>
          )}

          {mode === 'auto' && (
            <div className="space-y-2 rounded-md border p-3">
              <Label className="text-sm">
                {t('pipelines.detail.recon.cmpModeLabel')}
              </Label>
              <Select
                value={comparisonMode}
                onValueChange={(v) => setComparisonMode(v as ReconComparisonMode)}
              >
                <SelectTrigger className="w-full">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="count">
                    {t('pipelines.detail.recon.cmpCount')}
                  </SelectItem>
                  <SelectItem value="checksum">
                    {t('pipelines.detail.recon.cmpChecksum')}
                  </SelectItem>
                  <SelectItem value="sampled_checksum">
                    {t('pipelines.detail.recon.cmpSampled')}
                  </SelectItem>
                </SelectContent>
              </Select>
              <p className="text-[11px] text-muted-foreground">
                {comparisonMode === 'count'
                  ? t('pipelines.detail.recon.cmpCountHint')
                  : comparisonMode === 'checksum'
                    ? t('pipelines.detail.recon.cmpChecksumHint')
                    : t('pipelines.detail.recon.cmpSampledHint')}
              </p>

              {comparisonMode === 'sampled_checksum' && (
                <div className="space-y-1 pt-2">
                  <Label className="text-xs">
                    {t('pipelines.detail.recon.samplePercentLabel')}
                  </Label>
                  <Input
                    type="number"
                    min={0.01}
                    max={100}
                    step={0.1}
                    value={samplePercent}
                    onChange={(e) => setSamplePercent(e.target.value)}
                    className="font-mono text-xs"
                  />
                  <p className="text-[11px] text-muted-foreground">
                    {t('pipelines.detail.recon.samplePercentHint')}
                  </p>
                </div>
              )}

              {comparisonMode !== 'count' && (
                <div className="space-y-1 pt-2">
                  <Label className="text-xs">
                    {t('pipelines.detail.recon.checksumColsLabel')}
                  </Label>
                  <Input
                    value={checksumColsRaw}
                    onChange={(e) => setChecksumColsRaw(e.target.value)}
                    placeholder="id, amount, status"
                    className="font-mono text-xs"
                  />
                  <p className="text-[11px] text-muted-foreground">
                    {t('pipelines.detail.recon.checksumColsHint')}
                  </p>
                </div>
              )}
            </div>
          )}

          <div className="space-y-2">
            <Label className="text-sm">
              {t('pipelines.detail.recon.toleranceOverrideLabel')}
            </Label>
            <Input
              type="number"
              min={0}
              max={86400}
              value={tolerance}
              onChange={(e) => setTolerance(e.target.value)}
              placeholder={t('pipelines.detail.recon.toleranceOverridePlaceholder')}
              className="font-mono text-xs"
            />
            <p className="text-[11px] text-muted-foreground">
              {t('pipelines.detail.recon.toleranceOverrideHint')}
            </p>
          </div>
        </div>

        <DialogFooter>
          <Button variant="outline" onClick={onClose}>
            {t('common.cancel')}
          </Button>
          <Button onClick={onSave} disabled={updateMu.isPending}>
            {updateMu.isPending && (
              <Loader2 className="h-3 w-3 mr-1 animate-spin" />
            )}
            {t('common.save')}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
