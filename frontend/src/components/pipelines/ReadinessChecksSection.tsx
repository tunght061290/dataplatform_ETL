// Phase M1a Source Readiness — "Điều kiện bắt đầu" section.
//
// RC-4: chỉ batch pipeline; CDC ẩn hoàn toàn. Component nhận `pipelineId` +
// `pipelineType` từ caller (PipelineDetailPage) và tự fetch danh sách check.
// Render trong card collapsible (state local — không persist sang server).
import { useEffect, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { toast } from 'sonner';
import { toastApiError } from '@/lib/apiError';
import { ChevronDown, ChevronRight, Hourglass, Pencil, Plus, Trash2 } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { Card } from '@/components/ui/card';
import {
  Dialog,
  DialogContent,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import { NumericInput } from '@/components/ui/numeric-input';
import { Label } from '@/components/ui/label';
import { Switch } from '@/components/ui/switch';
import { Textarea } from '@/components/ui/textarea';
import { ConfirmDialog } from '@/components/ui/confirm-dialog';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { useConnections } from '@/hooks/useConnections';
import {
  useCreateReadinessCheck,
  useDeleteReadinessCheck,
  useReadinessChecks,
  useUpdateReadinessCheck,
  useValidateReadinessSql,
} from '@/hooks/useReadinessChecks';
import type {
  PipelineTable,
  PipelineType,
  ReadinessCheck,
  ReadinessCheckCreate,
} from '@/types/pipeline';

interface Props {
  pipelineId: string;
  pipelineType: PipelineType;
  tables?: PipelineTable[];
}

interface FormState {
  name: string;
  pipeline_table_id: string | null;
  connection_id: string;
  check_sql: string;
  poll_interval_seconds: number;
  timeout_seconds: number;
  enabled: boolean;
}

const emptyForm: FormState = {
  name: '',
  pipeline_table_id: null,
  connection_id: '',
  check_sql: '',
  poll_interval_seconds: 60,
  timeout_seconds: 7200,
  enabled: true,
};

// BI completion flag (DB61 C##DATADMIN.PARTB_ETL_DEF_FLAG → SQL_CONTENT names
// the processor). ETL_ENDTIME: a started job is not a finished one.
const BI_FLAG_SQL = `SELECT 1 FROM ocdm_stage.stg_etl_log
WHERE etl_processor_name = '<TÊN_THỦ_TỤC>'
  AND data_process_day = <DAY>
  AND etl_endtime IS NOT NULL`;
const PROCESSOR_PLACEHOLDER = '<TÊN_THỦ_TỤC>';

// Days relative to the run (readiness_template.py): T-1 = 20261030, M-1 =
// 202609 on 31/10/2026. The number after T/M can be changed freely.
const DAY_TOKENS = [
  { token: '{{ T-1 }}', label: 'T-1', hint: 'dayT1' },
  { token: '{{ M-1 }}', label: 'M-1', hint: 'dayM1' },
  { token: '{{ last_day(M-1) }}', label: 'last_day(M-1)', hint: 'dayLastDay' },
] as const;
const SLICE_TOKEN = '{{ slice_to }}';

// The bound table's slice is known before the run only for an incremental
// table whose start watermark follows the run date (T − n / M − n).
function sliceOf(table: PipelineTable | undefined): 'day' | 'month' | null {
  const expression = table?.watermark_initial ?? '';
  if (table?.sync_mode !== 'incremental' || !expression.includes('{{')) return null;
  return /to_yyyymm\(/.test(expression) ? 'month' : 'day';
}

type Preview = { ok: true; sql: string | null } | { ok: false; msg: string };

export default function ReadinessChecksSection({
  pipelineId,
  pipelineType,
  tables = [],
}: Props) {
  const { t } = useTranslation();
  const [open, setOpen] = useState(false);
  const [dlgOpen, setDlgOpen] = useState(false);
  const [editing, setEditing] = useState<ReadinessCheck | null>(null);
  const [form, setForm] = useState<FormState>(emptyForm);
  const [preview, setPreview] = useState<Preview | null>(null);
  const [confirmDelete, setConfirmDelete] = useState<ReadinessCheck | null>(null);

  // RC-4: hide for CDC. Return null AFTER hook calls to keep hook order
  // consistent across renders (linter rule).
  const checksQ = useReadinessChecks(pipelineId, pipelineType === 'batch');
  const connsQ = useConnections({ role: 'source', page_size: 100 });
  const createMu = useCreateReadinessCheck(pipelineId);
  const updateMu = useUpdateReadinessCheck(pipelineId);
  const deleteMu = useDeleteReadinessCheck(pipelineId);
  const { mutateAsync: validateSql, isPending: previewPending } =
    useValidateReadinessSql(pipelineId);
  const sqlRef = useRef<HTMLTextAreaElement>(null);

  // Show the SQL a run started now would send, as the user types.
  useEffect(() => {
    if (!dlgOpen || !form.check_sql.trim()) {
      setPreview(null);
      return;
    }
    let stale = false;
    const timer = window.setTimeout(async () => {
      try {
        const r = await validateSql({
          sql: form.check_sql,
          pipeline_table_id: form.pipeline_table_id,
        });
        if (stale) return;
        setPreview(
          r.ok ? { ok: true, sql: r.rendered ?? null } : { ok: false, msg: r.error ?? t('common.error') },
        );
      } catch {
        if (!stale) setPreview({ ok: false, msg: t('common.error') });
      }
    }, 500);
    return () => {
      stale = true;
      window.clearTimeout(timer);
    };
  }, [dlgOpen, form.check_sql, form.pipeline_table_id, validateSql, t]);

  if (pipelineType === 'cdc') return null;

  const checks = checksQ.data ?? [];
  const tableById = new Map(tables.map((t) => [t.id, t]));
  const tableLabel = (tableId: string | null | undefined) => {
    if (!tableId) return t('pipelines.readiness.scopeGlobal');
    const tb = tableById.get(tableId);
    if (!tb) return t('pipelines.readiness.scopeUnknown');
    return `${tb.source_schema ? `${tb.source_schema}.` : ''}${tb.source_table}`;
  };
  const selectedTable = form.pipeline_table_id
    ? tableById.get(form.pipeline_table_id)
    : undefined;
  const slice = sliceOf(selectedTable);

  function startAdd() {
    setEditing(null);
    setForm(emptyForm);
    setDlgOpen(true);
  }

  function startEdit(c: ReadinessCheck) {
    setEditing(c);
    setForm({
      name: c.name,
      pipeline_table_id: c.pipeline_table_id,
      connection_id: c.connection_id,
      check_sql: c.check_sql,
      poll_interval_seconds: c.poll_interval_seconds,
      timeout_seconds: c.timeout_seconds,
      enabled: c.enabled,
    });
    setDlgOpen(true);
  }

  function setSql(check_sql: string) {
    setForm((f) => ({ ...f, check_sql }));
  }

  function insertAtCursor(text: string) {
    const el = sqlRef.current;
    const sql = form.check_sql;
    const start = el?.selectionStart ?? sql.length;
    const end = el?.selectionEnd ?? sql.length;
    setSql(sql.slice(0, start) + text + sql.slice(end));
    requestAnimationFrame(() => {
      el?.focus();
      el?.setSelectionRange(start + text.length, start + text.length);
    });
  }

  function applyBiFlag() {
    const day = slice === 'month'
      ? '{{ last_day(slice_to) }}'
      : slice === 'day'
        ? SLICE_TOKEN
        : '{{ T-1 }}';
    setSql(BI_FLAG_SQL.replace('<DAY>', day));
  }

  async function save() {
    if (!form.name.trim() || !form.connection_id || !form.check_sql.trim()) {
      toast.error(t('pipelines.readiness.requiredFields'));
      return;
    }
    const payload: ReadinessCheckCreate = {
      name: form.name.trim(),
      pipeline_table_id: form.pipeline_table_id,
      connection_id: form.connection_id,
      check_sql: form.check_sql,
      poll_interval_seconds: form.poll_interval_seconds,
      timeout_seconds: form.timeout_seconds,
      enabled: form.enabled,
    };
    try {
      if (editing) {
        await updateMu.mutateAsync({ checkId: editing.id, payload });
        toast.success(t('common.updated'));
      } else {
        await createMu.mutateAsync(payload);
        toast.success(t('common.created'));
      }
      setDlgOpen(false);
    } catch (e: unknown) {
      toastApiError(
        e,
        editing
          ? t('readiness.updateFailed', 'Cập nhật readiness check thất bại')
          : t('readiness.createFailed', 'Tạo readiness check thất bại'),
      );
    }
  }

  function remove(c: ReadinessCheck) {
    setConfirmDelete(c);
  }

  async function doRemove(c: ReadinessCheck) {
    try {
      await deleteMu.mutateAsync(c.id);
      toast.success(t('common.deleted'));
    } catch (e: unknown) {
      toastApiError(e, t('readiness.deleteFailed', 'Xóa readiness check thất bại'));
    }
  }

  return (
    <Card className="p-3">
      <button
        type="button"
        onClick={() => setOpen((v) => !v)}
        className="flex w-full items-center gap-2 text-left text-sm font-medium"
      >
        {open ? <ChevronDown className="h-4 w-4" /> : <ChevronRight className="h-4 w-4" />}
        <Hourglass className="h-4 w-4 text-warning" />
        <span>{t('pipelines.readiness.sectionTitle')}</span>
        <span className="ml-auto text-xs text-muted-foreground">
          {checks.length > 0
            ? t('pipelines.readiness.count', { n: checks.length })
            : t('pipelines.readiness.emptyHint')}
        </span>
      </button>

      {open && (
        <div className="mt-3 space-y-2">
          {checks.map((c) => (
            <div
              key={c.id}
              className="flex items-center gap-3 rounded border bg-muted/30 px-3 py-2 text-sm"
            >
              <div className="flex-1 min-w-0">
                <div className="font-medium truncate">{c.name}</div>
                <div className="text-xs text-muted-foreground">
                  {tableLabel(c.pipeline_table_id)}
                  {' · '}
                  {t('pipelines.readiness.metaInline', {
                    interval: c.poll_interval_seconds,
                    timeout: Math.round(c.timeout_seconds / 60),
                  })}
                  {!c.enabled && ' · ' + t('pipelines.readiness.disabled')}
                </div>
              </div>
              <Button variant="ghost" size="sm" onClick={() => startEdit(c)}>
                <Pencil className="h-3.5 w-3.5" />
              </Button>
              <Button variant="ghost" size="sm" onClick={() => remove(c)}>
                <Trash2 className="h-3.5 w-3.5 text-destructive" />
              </Button>
            </div>
          ))}
          <Button variant="outline" size="sm" onClick={startAdd}>
            <Plus className="mr-1 h-3.5 w-3.5" />
            {t('pipelines.readiness.addBtn')}
          </Button>
        </div>
      )}

      <Dialog open={dlgOpen} onOpenChange={setDlgOpen}>
        <DialogContent dismissOnOutsideClick={false} className="flex max-h-[90dvh] flex-col sm:max-w-2xl">
          <DialogHeader>
            <DialogTitle>
              {editing
                ? t('pipelines.readiness.editTitle')
                : t('pipelines.readiness.addTitle')}
            </DialogTitle>
          </DialogHeader>
          <div className="-mx-6 min-h-0 flex-1 space-y-3 overflow-y-auto px-6 py-1">
            <div>
              <Label>{t('pipelines.readiness.fieldName')}</Label>
              <Input
                value={form.name}
                onChange={(e) => setForm({ ...form, name: e.target.value })}
                placeholder={t('pipelines.readiness.namePlaceholder') as string}
              />
            </div>
            <div className="grid gap-3 sm:grid-cols-2">
              <div className="min-w-0">
                <Label>{t('pipelines.readiness.fieldScope')}</Label>
                <Select
                  value={form.pipeline_table_id ?? '__global__'}
                  onValueChange={(v) =>
                    setForm({
                      ...form,
                      pipeline_table_id: v === '__global__' ? null : v,
                    })
                  }
                >
                  <SelectTrigger>
                    <SelectValue placeholder={t('pipelines.readiness.scopePlaceholder')} />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="__global__">
                      {t('pipelines.readiness.scopeGlobal')}
                    </SelectItem>
                    {tables.map((tb) => (
                      <SelectItem key={tb.id} value={tb.id}>
                        {tb.source_schema ? `${tb.source_schema}.` : ''}
                        {tb.source_table}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </div>
              <div className="min-w-0">
                <Label>{t('pipelines.readiness.fieldConn')}</Label>
                <Select
                  value={form.connection_id}
                  onValueChange={(v) => setForm({ ...form, connection_id: v })}
                >
                  <SelectTrigger>
                    <SelectValue placeholder={t('pipelines.readiness.connPlaceholder')} />
                  </SelectTrigger>
                  <SelectContent>
                    {(connsQ.data?.items ?? []).map((c) => (
                      <SelectItem key={c.id} value={c.id}>
                        {c.name} <span className="text-muted-foreground">({c.db_type})</span>
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </div>
            </div>
            <div>
              <div className="mb-1 flex min-h-[1.75rem] items-center justify-between gap-2">
                <Label className="!mb-0">{t('pipelines.readiness.fieldSql')}</Label>
                {/* Only into an empty box: the template must not wipe a written check. */}
                {!form.check_sql.trim() && (
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    className="h-7 px-2 text-xs"
                    onClick={applyBiFlag}
                  >
                    {t('pipelines.readiness.presetBiFlag')}
                  </Button>
                )}
              </div>
              <Textarea
                ref={sqlRef}
                value={form.check_sql}
                onChange={(e) => setSql(e.target.value)}
                rows={7}
                spellCheck={false}
                className="resize-y font-mono text-xs"
                placeholder="SELECT 1 FROM ocdm_stage.stg_etl_log WHERE ... = {{ T-1 }}"
              />
              <p className="mt-1 text-xs text-muted-foreground">
                {t('pipelines.readiness.sqlHint')}
              </p>
              {form.check_sql.includes(PROCESSOR_PLACEHOLDER) && (
                <p className="mt-1 text-xs text-warning">
                  {t('pipelines.readiness.presetBiFlagHint')}
                </p>
              )}
              <div className="mt-2 flex flex-wrap items-center gap-1.5 text-xs">
                <span className="text-muted-foreground">{t('pipelines.readiness.insertDay')}</span>
                {DAY_TOKENS.map((d) => (
                  <Button
                    key={d.token}
                    type="button"
                    variant="outline"
                    size="sm"
                    className="h-6 gap-1 px-2 text-xs"
                    onClick={() => insertAtCursor(d.token)}
                  >
                    <code className="font-mono">{d.label}</code>
                    <span className="text-muted-foreground">{t(`pipelines.readiness.${d.hint}`)}</span>
                  </Button>
                ))}
                {slice && (
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    className="h-6 gap-1 px-2 text-xs"
                    title={t('pipelines.readiness.daySliceTitle') as string}
                    onClick={() => insertAtCursor(SLICE_TOKEN)}
                  >
                    <code className="font-mono">slice_to</code>
                    <span className="text-muted-foreground">{t('pipelines.readiness.daySlice')}</span>
                  </Button>
                )}
                <span className="text-muted-foreground">{t('pipelines.readiness.dayNumberHint')}</span>
              </div>
              {preview && (
                <div
                  className={`mt-2 rounded-md border p-2 text-xs ${
                    preview.ok ? 'bg-muted/40' : 'border-destructive/40 bg-destructive/5 text-destructive'
                  } ${previewPending ? 'opacity-60' : ''}`}
                >
                  {!preview.ok ? (
                    <span className="whitespace-pre-wrap break-words">{preview.msg}</span>
                  ) : preview.sql ? (
                    <>
                      <div className="mb-1 text-muted-foreground">{t('pipelines.readiness.previewTitle')}</div>
                      <pre className="max-h-40 overflow-auto whitespace-pre-wrap break-words font-mono">
                        {preview.sql}
                      </pre>
                    </>
                  ) : (
                    <span className="text-success">{t('pipelines.readiness.sqlOk')}</span>
                  )}
                </div>
              )}
            </div>
            <div className="grid grid-cols-2 items-end gap-3 sm:grid-cols-3">
              <div>
                <Label>{t('pipelines.readiness.fieldInterval')}</Label>
                <NumericInput
                  integer
                  min={5}
                  max={3600}
                  emptyValue={60}
                  value={form.poll_interval_seconds}
                  onValueChange={(v) =>
                    setForm((f) => ({ ...f, poll_interval_seconds: v ?? f.poll_interval_seconds }))
                  }
                />
              </div>
              <div>
                <Label>{t('pipelines.readiness.fieldTimeout')}</Label>
                <NumericInput
                  integer
                  min={30}
                  max={86400}
                  emptyValue={3600}
                  value={form.timeout_seconds}
                  onValueChange={(v) =>
                    setForm((f) => ({ ...f, timeout_seconds: v ?? f.timeout_seconds }))
                  }
                />
              </div>
              <div className="flex h-10 items-center gap-2">
                <Switch
                  checked={form.enabled}
                  onCheckedChange={(v) => setForm({ ...form, enabled: v })}
                />
                <Label className="!mb-0">{t('pipelines.readiness.fieldEnabled')}</Label>
              </div>
            </div>
          </div>
          <DialogFooter>
            <Button variant="ghost" onClick={() => setDlgOpen(false)}>
              {t('common.cancel')}
            </Button>
            <Button onClick={save} disabled={createMu.isPending || updateMu.isPending}>
              {t('common.save')}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <ConfirmDialog
        open={confirmDelete !== null}
        onOpenChange={(o) => !o && setConfirmDelete(null)}
        title={t('pipelines.readiness.confirmDeleteTitle', 'Xóa cấu hình kiểm thử')}
        description={
          confirmDelete
            ? t('pipelines.readiness.confirmDelete', { name: confirmDelete.name })
            : ''
        }
        confirmLabel={t('common.delete', { defaultValue: 'Xóa' }) as string}
        tone="danger"
        onConfirm={async () => {
          if (confirmDelete) {
            await doRemove(confirmDelete);
            setConfirmDelete(null);
          }
        }}
      />
    </Card>
  );
}
