// I2 Ingest Reconciliation v1.1 — per-pipeline Camp B verify config tab.
// Toggle enable + per-table rules + (CDC-only) tolerance.
// Save is a single PATCH carrying only the I2 fields; pipeline_service
// still preserves legacy count_source_sql / count_condition when present,
// but the pipeline-wide SQL editor is intentionally hidden from operators.
import { useEffect, useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { toast } from 'sonner';
import { toastApiError } from '@/lib/apiError';
import { Loader2, ShieldCheck, History, PlayCircle } from 'lucide-react';

import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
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
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import PerTableReconRules from '@/components/pipelines/detail/PerTableReconRules';
import {
  usePipelineReconciliationLogs,
  useRunPipelineReconciliation,
  useUpdatePipeline,
} from '@/hooks/usePipelines';
import type {
  Pipeline,
  ReconciliationLogItem,
  ReconciliationStatus,
} from '@/types/pipeline';
import { cn } from '@/lib/utils';
import { formatAppDateTime } from '@/lib/formatters';

interface Props {
  pipe: Pipeline;
}

// CDC default tolerance per roadmap I2 — 5 min (300s). Only surfaced on
// pipeline_type='cdc'; batch pipelines never see this field (Batch is
// strict-equality per I4).
const CDC_DEFAULT_TOLERANCE = 300;

export default function ReconciliationTab({ pipe }: Props) {
  const { t } = useTranslation();
  const updateMu = useUpdatePipeline();

  // Local form state — hydrate from `pipe` on mount and whenever the upstream
  // record changes (e.g. after a successful PATCH the parent re-fetches and
  // we want to drop the dirty flag).
  const [enabled, setEnabled] = useState(pipe.reconciliation_enabled);
  const [cron, setCron] = useState(pipe.reconciliation_cron ?? '');
  const [tolerance, setTolerance] = useState<string>(
    pipe.cdc_tolerance_seconds != null
      ? String(pipe.cdc_tolerance_seconds)
      : '',
  );
  const hasTables = (pipe.tables?.length ?? 0) > 0;
  const sourceSql = pipe.count_source_sql ?? '';
  const condition = pipe.count_condition ?? '';

  useEffect(() => {
    setEnabled(pipe.reconciliation_enabled);
    setCron(pipe.reconciliation_cron ?? '');
    setTolerance(
      pipe.cdc_tolerance_seconds != null
        ? String(pipe.cdc_tolerance_seconds)
        : '',
    );
  }, [pipe]);

  const isCdc = pipe.pipeline_type === 'cdc';

  // Surface dirty state so the Save button only lights up when something
  // changed — avoids accidental no-op PATCHes that still bump pipeline.version.
  const dirty = useMemo(() => {
    if (enabled !== pipe.reconciliation_enabled) return true;
    if (cron !== (pipe.reconciliation_cron ?? '')) return true;
    const tolNum = tolerance === '' ? null : Number(tolerance);
    if (tolNum !== (pipe.cdc_tolerance_seconds ?? null)) return true;
    return false;
  }, [enabled, cron, tolerance, pipe]);

  const onSave = async () => {
    // BE only demands legacy SQL when the pipeline has NO tables to fan out
    // into per-table rules (see pipeline_service._fan_out_recon_rules — if
    // tables_orm is truthy, BE auto-derives per-table rules from
    // pipeline_tables metadata and the legacy fields can stay NULL). The old
    // unconditional gate created a chicken-and-egg: per-table rules card is
    // hidden until enabled=true, but you couldn't enable=true without legacy
    // SQL. Mirror the BE rule here. [bug fix 2026-05-26]
    if (enabled && !hasTables && (!sourceSql.trim() || !condition.trim())) {
      toast.error(t('pipelines.detail.recon.errMissingSql'));
      return;
    }
    const tolNum = tolerance.trim() === '' ? null : Number(tolerance);
    // [M4-C2 audit round 3] Also check upper bound (86400s = 1 day).
    if (tolNum != null && (Number.isNaN(tolNum) || tolNum < 0 || tolNum > 86400 || !Number.isInteger(tolNum))) {
      toast.error(t('pipelines.detail.recon.errInvalidTolerance'));
      return;
    }
    try {
      await updateMu.mutateAsync({
        id: pipe.id,
        payload: {
          reconciliation_enabled: enabled,
          count_source_sql: sourceSql.trim() || null,
          count_condition: condition.trim() || null,
          reconciliation_cron: cron.trim() || null,
          cdc_tolerance_seconds: isCdc ? tolNum : null,
        },
      });
      toast.success(t('pipelines.detail.recon.savedToast'));
    } catch (e: unknown) {
      // Pipeline service raises ValidationException → 400 with VI message
      // (e.g. "count_source_sql phải là SELECT (rejected: DELETE statement)").
      toastApiError(e, t('pipelines.detail.recon.saveFailed', 'Lưu cấu hình recon thất bại'));
    }
  };

  return (
    <div className="space-y-4">
      <Card>
        <CardHeader className="pb-3">
          <CardTitle className="text-base flex items-center gap-2">
            <ShieldCheck className="h-4 w-4 text-muted-foreground" />
            {t('pipelines.detail.recon.title')}
          </CardTitle>
        </CardHeader>
        <CardContent className="space-y-5">
          {/* Top toggle. When OFF, downstream fields are not enforced — but
              we keep them visible & editable so users can prepare config
              before enabling. */}
          <div className="flex items-center justify-between gap-3 rounded-md border p-3">
            <div>
              <Label htmlFor="reconciliation-enabled" className="text-sm">
                {t('pipelines.detail.recon.enableLabel')}
              </Label>
              <p className="text-xs text-muted-foreground mt-1">
                {t('pipelines.detail.recon.enableHint')}
              </p>
            </div>
            <Switch
              id="reconciliation-enabled"
              checked={enabled}
              onCheckedChange={setEnabled}
            />
          </div>

          {/* [2026-06-16] BỎ ô Cron override — học theo Fivetran/Airbyte/DMS:
              cadence ở mức platform/connector, KHÔNG per-pipeline. Per-pipeline
              schedule tạo ops nightmare (N pipeline × N cron khác nhau = load
              spike không dự đoán).
                - Batch: event-driven 5p sau pipeline_run thành công (đủ tốt).
                - CDC: 1 cadence GLOBAL `settings.CDC_RECON_CADENCE_MINUTES`
                  (default 15p). Quản trị viên đổi qua .env + restart sensor.
              Chỉ giữ ô Tolerance (per-CDC pipeline) vì write-rate khác nhau. */}
          <div className="rounded-md border bg-muted/30 px-3 py-2 text-[12px] text-muted-foreground flex items-start gap-2">
            <ShieldCheck className="h-4 w-4 mt-0.5 shrink-0 text-muted-foreground" />
            <span>
              {isCdc
                ? t('pipelines.detail.recon.scheduleInfoCdc', {
                    defaultValue:
                      'Đối soát CDC chạy tự động ở mức nền tảng (mặc định mỗi 15 phút) cho mọi pipeline CDC. Liên hệ quản trị viên để đổi tần suất chung (CDC_RECON_CADENCE_MINUTES).',
                  })
                : t('pipelines.detail.recon.scheduleInfoBatch', {
                    defaultValue:
                      'Đối soát chạy tự động 5 phút sau mỗi lần pipeline ingest thành công (event-driven).',
                  })}
            </span>
          </div>

          {/* Tolerance only meaningful for CDC pipelines (I4 — Batch is
              strict-equality with no tolerance). Hide entirely for batch
              to avoid confusing operators. */}
          {isCdc && (
            <div className="space-y-2 max-w-md">
              <Label htmlFor="reconciliation-tolerance" className="text-sm">
                {t('pipelines.detail.recon.toleranceLabel')}
              </Label>
              <Input
                id="reconciliation-tolerance"
                type="number"
                min={0}
                max={86400}
                value={tolerance}
                onChange={(e) => setTolerance(e.target.value)}
                placeholder={String(CDC_DEFAULT_TOLERANCE)}
                className="font-mono text-xs"
              />
              <p className="text-[11px] text-muted-foreground">
                {t('pipelines.detail.recon.toleranceHint', {
                  default: CDC_DEFAULT_TOLERANCE,
                })}
              </p>
            </div>
          )}

          <div className="flex justify-end pt-2">
            <Button
              size="sm"
              disabled={!dirty || updateMu.isPending}
              onClick={onSave}
            >
              {updateMu.isPending && (
                <Loader2 className="h-3 w-3 mr-1 animate-spin" />
              )}
              {t('common.save')}
            </Button>
          </div>
        </CardContent>
      </Card>

      {/* Migration 061 — per-table reconciliation rules. Operator-friendly
          card with one row per pipeline_table. Hidden when reconciliation is
          disabled (the rules concept only makes sense as a refinement of the
          enabled state). The legacy single-SQL form above stays as a
          fallback for pipelines that haven't migrated yet. */}
      {enabled && (
        <Card>
          <CardHeader className="pb-3">
            <CardTitle className="text-base flex items-center gap-2">
              <ShieldCheck className="h-4 w-4 text-muted-foreground" />
              {t('pipelines.detail.recon.perTableTitle')}
            </CardTitle>
          </CardHeader>
          <CardContent>
            <PerTableReconRules pipe={pipe} tables={pipe.tables ?? []} />
          </CardContent>
        </Card>
      )}

      {/* I3 v1.1 — 30-day reconciliation grid. Only fetched once recon is
          enabled (no point hammering the empty-state for pipelines that
          haven't opted in). Grid is read-only — manual "Run now" is post-tag. */}
      <ReconciliationHistoryCard pipe={pipe} enabled={enabled} />
    </div>
  );
}


// ─── I3 30-day history grid ──────────────────────────────────────────────

interface HistoryProps {
  pipe: Pipeline;
  enabled: boolean;
}

const STATUS_BADGE: Record<ReconciliationStatus, string> = {
  OBSERVED: 'bg-blue-50 text-blue-700 border-blue-200',
  MATCH:
    'bg-emerald-50 text-emerald-700 border-emerald-200 dark:bg-emerald-950 dark:text-emerald-300 dark:border-emerald-800',
  UNMATCH:
    'bg-amber-50 text-amber-700 border-amber-200 dark:bg-amber-950 dark:text-amber-300 dark:border-amber-800',
  ERROR:
    'bg-red-50 text-red-700 border-red-200 dark:bg-red-950 dark:text-red-300 dark:border-red-800',
};

function toFiniteNumber(value: unknown): number | null {
  if (value == null) return null;
  if (typeof value === 'number') return Number.isFinite(value) ? value : null;
  if (typeof value === 'string') {
    const normalized = value.trim().replace(/,/g, '');
    if (!normalized) return null;
    const n = Number(normalized);
    return Number.isFinite(n) ? n : null;
  }
  if (Array.isArray(value) && value.length === 1) {
    return toFiniteNumber(value[0]);
  }
  if (typeof value === 'object') {
    const record = value as Record<string, unknown>;
    for (const key of ['value', 'data', 'number', 'count']) {
      if (key in record) return toFiniteNumber(record[key]);
    }
    const values = Object.values(record);
    if (values.length === 1) return toFiniteNumber(values[0]);
  }
  return null;
}

function fmtNum(n: unknown): string {
  const value = toFiniteNumber(n);
  if (value == null) return '—';
  return value.toLocaleString('vi-VN');
}

function fmtSignedDiff(n: unknown): string {
  const value = toFiniteNumber(n);
  if (value == null) return '—';
  if (value < 0) return `${fmtNum(value)} \u2193`;
  if (value > 0) return `+${fmtNum(value)} \u2191`;
  return fmtNum(value);
}

function fmtDurationMs(n: unknown): string {
  const value = toFiniteNumber(n);
  if (value == null) return '—';
  return `${value}ms`;
}

function fmtDateTime(iso: string): string {
  // Rendered in the app timezone, not the viewer's machine timezone: the
  // browser-local hours this used made the same log read seven hours apart
  // on two desktops, which is exactly what auditors compare.
  return formatAppDateTime(iso);
}

function ReconciliationHistoryCard({ pipe, enabled }: HistoryProps) {
  const { t } = useTranslation();
  const runMu = useRunPipelineReconciliation();
  // Always fetched. The toggle controls the *daily schedule*, not whether
  // results exist: on-demand runs write the same log, and on the CDC canary
  // 162 content-reconciliation results sat here invisible because the
  // schedule was off.
  const { data, isLoading, error } = usePipelineReconciliationLogs(
    pipe.id,
    30,
    true,
  );

  // [Hook-order fix 2026-05-22] TẤT CẢ hooks PHẢI gọi trước mọi early return
  // — nếu không, khi user toggle enable=false → true, số lượng hook tăng từ
  // 2 lên 5 → React crash "Rendered more hooks than during the previous
  // render" → RouteErrorBoundary nuốt → "Something went wrong".
  const allItems = useMemo(() => data?.items ?? [], [data?.items]);

  // Distinct table names from the history payload. Per-table rules
  // (migration 061) now produce N×30 rows for multi-table pipelines — the
  // filter lets auditors zero in on a single table without leaving the page.
  const tableOptions = useMemo(() => {
    const seen = new Set<string>();
    for (const r of allItems) {
      if (r.table_name) seen.add(r.table_name);
    }
    return Array.from(seen).sort();
  }, [allItems]);

  // 'all' = show every row. Keep filter state local — it's just a view
  // concern, no need to persist across reloads.
  const [tableFilter, setTableFilter] = useState<string>('all');

  // Reset to 'all' if the previously-selected table disappears (e.g.
  // operator deleted that pipeline_table while the page was open).
  useEffect(() => {
    if (tableFilter !== 'all' && !tableOptions.includes(tableFilter)) {
      setTableFilter('all');
    }
  }, [tableOptions, tableFilter]);

  const onRunNow = async () => {
    try {
      const rows = await runMu.mutateAsync({ id: pipe.id });
      const matched = rows.filter((row) => row.status === 'MATCH').length;
      const failed = rows.length - matched;
      if (failed === 0) {
        toast.success(
          t('pipelines.detail.recon.runSuccess', {
            count: matched,
            defaultValue: `Đối soát hoàn tất: ${matched}/${rows.length} bảng khớp.`,
          }),
        );
      } else {
        toast.warning(
          t('pipelines.detail.recon.runWarning', {
            matched,
            total: rows.length,
            defaultValue: `Đối soát hoàn tất: ${matched}/${rows.length} bảng khớp. Hãy xem chi tiết bên dưới.`,
          }),
        );
      }
    } catch (e: unknown) {
      toastApiError(
        e,
        t(
          'pipelines.detail.recon.runFailed',
          'Không thể chạy đối soát ngay.',
        ),
      );
    }
  };


  const items =
    tableFilter === 'all'
      ? allItems
      : allItems.filter((r) => r.table_name === tableFilter);

  return (
    <Card>
      <CardHeader className="pb-3">
        <div className="flex items-start justify-between gap-3 flex-wrap">
          <CardTitle className="text-base flex items-center gap-2">
            <History className="h-4 w-4 text-muted-foreground" />
            {t('pipelines.detail.recon.historyTitle')}
            {data && (
              <span className="text-xs font-normal text-muted-foreground">
                {t('pipelines.detail.recon.historyCount', {
                  count: items.length,
                  days: data.days,
                })}
              </span>
            )}
          </CardTitle>
          <div className="flex items-center gap-2 flex-wrap">
            {tableOptions.length > 1 && (
              <Select value={tableFilter} onValueChange={setTableFilter}>
                <SelectTrigger className="h-8 w-[220px] text-xs">
                  <SelectValue
                    placeholder={t('pipelines.detail.recon.historyFilterAll')}
                  />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="all">
                    {t('pipelines.detail.recon.historyFilterAll')}
                  </SelectItem>
                  {tableOptions.map((name) => (
                    <SelectItem key={name} value={name}>
                      {name}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            )}
            <Button
              size="sm"
              variant="outline"
              onClick={onRunNow}
              disabled={runMu.isPending || !enabled}
              title={
                enabled
                  ? t('pipelines.detail.recon.runNowHint')
                  : t('pipelines.detail.recon.runNowNeedsEnable', 'Bật đối soát và Lưu ở trên để tạo quy tắc theo bảng, sau đó mới chạy ngay được.')
              }
            >
              {runMu.isPending ? (
                <Loader2 className="mr-1 h-3.5 w-3.5 animate-spin" />
              ) : (
                <PlayCircle className="mr-1 h-3.5 w-3.5" />
              )}
              {runMu.isPending
                ? t('pipelines.detail.recon.runningNow')
                : t('pipelines.detail.recon.runNow')}
            </Button>
          </div>
        </div>
      </CardHeader>
      <CardContent>
        {!enabled && (
          <p className="mb-2 text-xs text-muted-foreground">
            {t('pipelines.detail.recon.scheduleOff', 'Lịch đối soát hằng ngày đang tắt. Kết quả dưới đây (nếu có) là các lần chạy trước đó.')}
          </p>
        )}
        {isLoading && (
          <p className="text-sm text-muted-foreground">
            <Loader2 className="inline h-3 w-3 mr-1 animate-spin" />
            {t('common.loading')}
          </p>
        )}
        {error && (
          <p className="text-sm text-red-600">{t('common.error')}</p>
        )}
        {!isLoading && !error && items.length === 0 && (
          <p className="text-sm text-muted-foreground">
            {t('pipelines.detail.recon.historyEmpty')}
          </p>
        )}
        {items.length > 0 && (
          <div className="rounded-md border overflow-x-auto">
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead className="w-[140px]">
                    {t('pipelines.detail.recon.colLogTime')}
                  </TableHead>
                  <TableHead className="w-[100px]">
                    {t('pipelines.detail.recon.colStatus')}
                  </TableHead>
                  <TableHead className="w-[110px]">
                    <span
                      className="inline-flex items-center gap-1"
                      title={t('pipelines.detail.recon.modeColHint', {
                        defaultValue:
                          'CÁCH ĐO ĐỐI SOÁT (không phải sync mode). Có 3 cách:\n· Theo job — đọc bộ đếm SeaTunnel runtime, không query DB\n· Theo offset — so vị trí đọc/ghi CDC\n· Đếm lại DB — SELECT COUNT(*) trên cả 2 DB, chậm nhất nhưng chính xác nhất\nKhông liên quan tới chế độ Đầy đủ / Nạp bù ở pipeline.',
                      })}
                    >
                      {t('pipelines.detail.recon.modeColV2', {
                        defaultValue: 'Cách đo',
                      })}
                      <span className="text-muted-foreground/60">ⓘ</span>
                    </span>
                  </TableHead>
                  <TableHead className="text-right">
                    {t('pipelines.detail.recon.colSource')}
                  </TableHead>
                  <TableHead className="text-right">
                    {t('pipelines.detail.recon.colDest')}
                  </TableHead>
                  <TableHead className="text-right">
                    {t('pipelines.detail.recon.colDiff')}
                  </TableHead>
                  <TableHead className="text-right w-[90px]">
                    {t('pipelines.detail.recon.colDuration')}
                  </TableHead>
                  <TableHead>
                    {t('pipelines.detail.recon.colDetail')}
                  </TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {items.map((row) => {
                  const diff = toFiniteNumber(row.diff_count);
                  return (
                    <TableRow key={row.id}>
                      <TableCell className="font-mono text-xs">
                        {fmtDateTime(row.log_time)}
                      </TableCell>
                      <TableCell>
                        {/* Status badge — dịch sang tiếng Việt sát nghĩa
                            nghiệp vụ: MATCH=Khớp (nguồn=đích), UNMATCH=Lệch
                            (chênh số bản ghi), ERROR=Lỗi (không đo được).
                            Giữ chữ tiếng Anh nhỏ bên cạnh để đối soát với
                            log/audit trail. */}
                        <span
                          className={cn(
                            'inline-flex items-center gap-1 rounded border px-2 py-0.5 text-[11px] font-medium',
                            STATUS_BADGE[row.status] ?? '',
                          )}
                          title={row.error_message ? `${row.status} — ${row.error_message}` : row.status}
                        >
                          {row.status === 'OBSERVED' ? t('pipelines.detail.recon.statusObserved', 'Chưa kết luận') : row.status === 'MATCH'
                            ? t('pipelines.detail.recon.statusMatch', 'Khớp')
                            : row.status === 'UNMATCH'
                              ? t('pipelines.detail.recon.statusUnmatch', 'Lệch')
                              : t('pipelines.detail.recon.statusError', 'Lỗi')}
                        </span>
                      </TableCell>
                      <TableCell>
                        {/* Comparison mode — dịch cụ thể theo cơ chế:
                            - light_offset: so vị trí đọc/ghi CDC, nhanh nhất
                            - transport_count: đọc bộ đếm SeaTunnel đã ghi
                              lúc chạy, không query lại DB
                            - count (mặc định): SELECT COUNT(*) trên cả 2 DB */}
                        {row.comparison_mode === 'light_offset' ? (
                          <span
                            className="inline-flex items-center rounded border border-blue-200 bg-blue-50 px-2 py-0.5 text-[11px] text-blue-700"
                            title={t('pipelines.detail.recon.modeCaptureObservationHint', {
                              defaultValue: 'Chỉ quan sát capture và vị trí đọc. Chưa đối chiếu dữ liệu nguồn với đích; không chứng minh dữ liệu khớp.',
                            })}
                          >
                            {t('pipelines.detail.recon.modeLightV2', { defaultValue: 'Theo offset' })}
                          </span>
                        ) : row.comparison_mode === 'cdc_content_count' ? (
                          <span className="inline-flex flex-col items-start gap-0.5">
                            <span
                              className="inline-flex items-center rounded border border-emerald-200 bg-emerald-50 px-2 py-0.5 text-[11px] text-emerald-800 dark:border-emerald-800 dark:bg-emerald-950/40 dark:text-emerald-200"
                              title={t('pipelines.detail.recon.modeContentHint', {
                                defaultValue:
                                  'Đếm nguồn 2 lần và đích 2 lần lúc hàng đợi rỗng, xác nhận capture đã đọc tới mốc đếm, rồi so từng giá trị của các dòng mẫu ở hai đầu khóa.',
                              })}
                            >
                              {t('pipelines.detail.recon.modeContent', { defaultValue: 'Đối soát nội dung' })}
                            </span>
                            <ContentEvidence row={row} />
                          </span>
                        ) : row.comparison_mode === 'transport_count' ? (
                          <span
                            className="inline-flex items-center rounded border border-cyan-200 bg-cyan-50 px-2 py-0.5 text-[11px] text-cyan-700"
                            title={t('pipelines.detail.recon.modeTransportHintV2', {
                              defaultValue: 'Đọc số bản ghi nguồn/đích do SeaTunnel đếm được trong lúc chạy job — không mở kết nối query lại DB nguồn.',
                            })}
                          >
                            {t('pipelines.detail.recon.modeTransportV2', { defaultValue: 'Theo job' })}
                          </span>
                        ) : (
                          <span
                            className="inline-flex items-center rounded border border-violet-200 bg-violet-50 px-2 py-0.5 text-[11px] text-violet-700"
                            title={t('pipelines.detail.recon.modeFullHint', {
                              defaultValue: 'Chạy SELECT COUNT(*) trên cả DB nguồn và bảng đích để đối chiếu chuẩn nhất. Chậm hơn nhưng phát hiện được drift mà bộ đếm SeaTunnel không nhìn thấy.',
                            })}
                          >
                            {t('pipelines.detail.recon.modeFullV2', { defaultValue: 'Đếm lại DB' })}
                          </span>
                        )}
                      </TableCell>
                      <TableCell className="text-right font-mono text-xs">
                        {fmtNum(row.count_source)}
                      </TableCell>
                      <TableCell className="text-right font-mono text-xs">
                        {fmtNum(row.count_dest)}
                      </TableCell>
                      {/* [M4-M2 audit round 3] Conditional color: red+arrow for
                          negative diff (data loss), green for positive, neutral for zero */}
                      <TableCell
                        className={cn(
                          'text-right font-mono text-xs',
                          diff != null && diff < 0 && 'text-destructive',
                          diff != null && diff > 0 && 'text-success',
                        )}
                      >
                        {fmtSignedDiff(diff)}
                      </TableCell>
                      <TableCell className="text-right font-mono text-xs text-muted-foreground">
                        {fmtDurationMs(row.duration_ms)}
                      </TableCell>
                      <TableCell
                        className="text-xs min-w-[260px]"
                        title={
                          row.error_message ??
                          (row.sink_table
                            ? `${row.table_name} → ${row.sink_table}`
                            : row.table_name)
                        }
                      >
                        {row.error_message ? (
                          <span className="text-destructive whitespace-pre-line break-words block">
                            {row.error_message}
                          </span>
                        ) : (
                          <div className="font-mono text-[11px] leading-tight space-y-0.5">
                            <div className="text-muted-foreground break-all">
                              {row.table_name}
                            </div>
                            {row.sink_table && (
                              <div className="text-foreground/80 break-all">
                                <span className="text-muted-foreground/60">↳ </span>
                                {row.sink_table}
                              </div>
                            )}
                          </div>
                        )}
                      </TableCell>
                    </TableRow>
                  );
                })}
              </TableBody>
            </Table>
          </div>
        )}
      </CardContent>
    </Card>
  );
}


/** What a content reconciliation actually measured: sample coverage and
 * whether the capture had read up to the moment of the count. A MATCH over
 * 200 rows of a large table is a narrower claim than the badge alone says. */
function ContentEvidence({ row }: { row: ReconciliationLogItem }) {
  const { t } = useTranslation();
  const ev = row.evidence;
  if (!ev) return null;
  const sample = ev.sample ?? {};
  const capture = ev.capture;
  const parts: string[] = [];
  if (sample.reason === 'empty') {
    parts.push(t('pipelines.detail.recon.evidence.empty', { defaultValue: 'bảng rỗng cả hai đầu' }));
  } else if (sample.checked) {
    parts.push(
      t('pipelines.detail.recon.evidence.sample', {
        defaultValue: 'mẫu {{checked}} dòng ≈ {{coverage}}%',
        checked: sample.checked,
        coverage:
          ev.coverage_percent == null
            ? '?'
            : Number(ev.coverage_percent).toLocaleString('vi-VN', { maximumSignificantDigits: 3 }),
      }),
    );
  }
  if (capture?.caught_up === true) {
    parts.push(t('pipelines.detail.recon.evidence.captureOk', { defaultValue: 'capture đã đọc tới mốc đếm' }));
  } else if (capture) {
    parts.push(t('pipelines.detail.recon.evidence.captureUnknown', { defaultValue: 'chưa xác nhận vị trí capture' }));
  }
  if (!parts.length) return null;
  return (
    <span
      className="text-[10px] leading-tight text-muted-foreground"
      title={capture?.reason ?? undefined}
    >
      {parts.join(' · ')}
    </span>
  );
}
