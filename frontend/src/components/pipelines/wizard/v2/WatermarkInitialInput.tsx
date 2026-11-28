import { useEffect, useMemo, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';

import type { ProbeWatermarkResult } from '@/types/pipeline';

// react-i18next types không export TFunction trực tiếp ở version này → mượn
// kiểu return của useTranslation() để gõ prop `t` của sub-component.
type TFn = ReturnType<typeof useTranslation>['t'];
import {
  AlertCircle,
  CheckCircle2,
  Loader2,
} from 'lucide-react';
import { cn } from '@/lib/utils';
import { useWatermarkPreview } from '@/hooks/useWatermarkPreview';
import {
  fixedPointExpression,
  fixedPointLiteral,
  inferKindFromColumnMetadata,
  inferKindFromExpression,
  isDateKind,
  isLiteralValid,
  kindFormatExample,
  parseRelativeSlice,
  relativeSliceExpression,
  sliceToken,
  sliceUnitFor,
  supportsScheduledValue,
  supportsStartValue,
  type RelativeSlice,
  type SliceUnit,
  type WatermarkValueKind,
} from './watermarkSemantics';
import { useWatermarkEvidence } from './watermarkFormat';

// [2026-06-23] Input cho watermark_initial — hỗ trợ LITERAL, DYNAMIC Jinja
// point (`{{ run_date }}`) và DYNAMIC RANGE (`{{...}}..{{...}}` — rolling
// window 2026-06-24).
//
// Mode pivot:
//   - none  : "" — không floor (nạp full lần đầu).
//   - fixed : literal cố định (vd 20240101, 202605) — ≥ ở lần đầu rồi theo mốc.
//   - point : theo ngày chạy — hai ô số "T − n" và "số ngày lấy mỗi lần"
//             (2026-10-29). Lưu thành Jinja point (1 ngày) hoặc range `lo..hi`
//             (nhiều ngày); lúc chạy cả hai cùng một đường xóa-nạp, point chỉ
//             là range có hai đầu trùng nhau. Không còn danh sách mẫu, ô
//             "Biểu thức tùy chỉnh" hay chế độ "Cửa sổ (cấu hình cũ)" riêng.
//   - exact : một giá trị cố định (=), lưu `{{ '20250801' }}`.

export type { WatermarkValueKind } from './watermarkSemantics';

type Mode = 'none' | 'fixed' | 'point' | 'exact';

function detectMode(value: string): Mode {
  const v = (value || '').trim();
  if (!v) return 'none';
  if (fixedPointLiteral(v) !== null) return 'exact';
  if (v.includes('{{') || v.includes('{%')) return 'point';
  return 'fixed';
}

// Heuristic: đoán value_kind từ tên cột watermark (cho wizard CREATE — chưa
// có data thật để BE detect). Match cùng quy tắc backend
// (starrocks_watermark.detect_value_kind).
export function inferKindFromColumnName(name: string | null | undefined): WatermarkValueKind {
  return inferKindFromColumnMetadata(name);
}

function namedToken(unit: SliceUnit, n: number, t: TFn): string {
  if (n === 0) {
    return unit === 'day'
      ? t('pipelines.wizardV2.step3.sliceTokenToday', 'Hôm nay (T)')
      : t('pipelines.wizardV2.step3.sliceTokenThisMonth', 'Tháng này (M)');
  }
  if (n === 1) {
    return unit === 'day'
      ? t('pipelines.wizardV2.step3.sliceTokenYesterday', 'Hôm qua (T-1)')
      : t('pipelines.wizardV2.step3.sliceTokenLastMonth', 'Tháng trước (M-1)');
  }
  return sliceToken(unit, n);
}

/**
 * One line for a table header or the review card: what each run of a table
 * with a dynamic value loads. The header used to name a preset by substring,
 * so `run_date_offset(days=-2)` read as "Hôm nay (T)" on a table loading T-2.
 */
export function describeScheduledValue(column: string, value: string, t: TFn): string {
  const fixed = fixedPointLiteral(value);
  if (fixed !== null) {
    return t(
      'pipelines.wizardV2.step3.pointSummaryFixed',
      '{{column}} = {{value}} (cố định)',
      { column, value: fixed },
    );
  }
  const slice = parseRelativeSlice(value);
  if (!slice) {
    return t(
      'pipelines.wizardV2.step3.sliceSummarySpecial',
      '{{column}}: cấu hình đặc biệt',
      { column },
    );
  }
  if (slice.count === 1 && slice.whole) {
    const token = sliceToken(slice.unit, slice.lag);
    return slice.unit === 'day'
      ? t('pipelines.wizardV2.step3.sliceSummaryWholeDay', '{{column}}: cả ngày {{token}}', { column, token })
      : t('pipelines.wizardV2.step3.sliceSummaryWholeMonth', '{{column}}: cả tháng {{token}}', { column, token });
  }
  if (slice.count === 1) {
    return t(
      'pipelines.wizardV2.step3.sliceSummaryOne',
      '{{column}} = {{token}}',
      { column, token: namedToken(slice.unit, slice.lag, t) },
    );
  }
  const range = {
    column,
    from: sliceToken(slice.unit, slice.lag + slice.count - 1),
    to: sliceToken(slice.unit, slice.lag),
    count: slice.count,
  };
  return slice.unit === 'day'
    ? t('pipelines.wizardV2.step3.sliceSummaryDays', '{{column}}: {{from}} → {{to}} ({{count}} ngày)', range)
    : t('pipelines.wizardV2.step3.sliceSummaryMonths', '{{column}}: {{from}} → {{to}} ({{count}} tháng)', range);
}

interface Props {
  value: string;
  onChange: (v: string | null) => void;
  // Tên cột watermark — để hiện đúng tên trong câu giải thích.
  watermarkColumn?: string | null;
  // BE đã detect value_kind từ data thật (edit mode) — ưu tiên hơn heuristic
  // theo tên cột (create mode).
  valueKind?: WatermarkValueKind;
  dataType?: string | null;
  // Where the column lives, so a new slice follows the period grain its
  // values show (same query as WatermarkFormatFacts, deduplicated).
  probeWorthwhile?: boolean;
  cachedProfile?: ProbeWatermarkResult | null;
  connectionId?: string | null;
  sourceSchema?: string | null;
  sourceTable?: string | null;
  className?: string;
}

const DATETIME_RE = /^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}(:\d{2})?$/;

function toDateTimeLocal(value: string | null | undefined): string {
  const v = (value ?? '').trim();
  return DATETIME_RE.test(v) ? v.replace(' ', 'T').slice(0, 19) : '';
}

function fromDateTimeLocal(value: string): string {
  if (!value) return '';
  const v = value.replace('T', ' ');
  return v.length === 16 ? `${v}:00` : v;
}

export function WatermarkInitialInput({
  value,
  onChange,
  watermarkColumn,
  valueKind,
  dataType,
  probeWorthwhile = false,
  cachedProfile,
  connectionId,
  sourceSchema,
  sourceTable,
  className,
}: Props) {
  const { t } = useTranslation();
  const initialMode = useMemo(() => detectMode(value), [value]);
  const [mode, setMode] = useState<Mode>(initialMode);
  // What this component last sent up. Mode follows `value` only when it changes
  // from outside (a draft loaded, a format switch). Following our own
  // keystrokes flipped the mode mid-typing, and the box being typed into
  // disappeared.
  const emitted = useRef<string | null>(null);
  const emit = (next: string | null) => {
    emitted.current = next ?? '';
    onChange(next);
  };
  useEffect(() => {
    if ((value || '') === emitted.current) return;
    emitted.current = null;
    const m = detectMode(value);
    if (m !== mode) setMode(m);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [value]);

  const expressionKind = inferKindFromExpression(value || '');
  const kind = expressionKind ?? valueKind ?? inferKindFromColumnMetadata(watermarkColumn, dataType);
  // A period's GRAIN is separate from its encoding: KY_CUOC = 20260701 is
  // yyyymmdd-encoded but monthly, so a new slice counts months, not days.
  const { evidence } = useWatermarkEvidence({
    connectionId, sourceSchema, sourceTable, column: watermarkColumn, cachedProfile, probeWorthwhile,
  });
  const grain = evidence?.grain === 'month' || evidence?.grain === 'day' ? evidence.grain : null;
  const column = watermarkColumn || 'watermark';
  const isRange = (value || '').includes('..');
  // A DATE/TIMESTAMP column counts whole days: the run reads a bare-date bound
  // up to 00:00 of the next day, so one value is all of that day.
  const dateColumn = isDateKind(kind);
  const slice = mode === 'point' ? parseRelativeSlice(value) : null;
  // A slice the column can hold is edited with two numbers; anything else
  // (a fixed range, a hand-written expression) is shown as it is and still runs.
  const editableSlice = slice && slice.whole === dateColumn && relativeSliceExpression(slice, kind) !== null
    ? slice
    : null;
  const startUnit = sliceUnitFor(kind, grain);
  const startSlice = startUnit
    ? relativeSliceExpression({ unit: startUnit, lag: 1, count: 1 }, kind)
    : null;
  const fixedLiteral = fixedPointLiteral(value) ?? '';
  const fixedValid = fixedLiteral !== '' && isLiteralValid(fixedLiteral, kind);
  const { preview, isLoading } = useWatermarkPreview(mode === 'point' ? value || '' : '');

  // A cursor with no start-value control must not keep one. Switching the
  // watermark from a period column to a code column would otherwise leave the
  // old `20260101` behind, invisible in the UI but still sent on deploy and
  // still applied as `MA_TT_NEO >= '20260101'` at the source. Legacy window
  // configs are left alone so an operator can still see and convert them.
  useEffect(() => {
    if (supportsStartValue(kind)) return;
    if (isRange) return;
    if (mode !== 'none') setMode('none');
    if ((value || '').trim()) emit(null);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [kind, mode, value]);

  // Khi user chuyển mode → set default value tương ứng để tránh state lệch.
  const switchMode = (m: Mode) => {
    if ((m === 'point' || m === 'exact') && !supportsScheduledValue(kind)) return;
    setMode(m);
    const v = (value || '').trim();
    if (m === 'none') {
      emit(null);
    } else if (m === 'fixed') {
      // "= 20250801" → "từ 20250801 trở đi" keeps the operator's value.
      if (fixedLiteral) emit(fixedLiteral);
      else if (v.includes('{{') || v.includes('{%') || v.includes('..')) emit('');
    } else if (m === 'point') {
      if (startSlice) emit(startSlice);
    } else if (m === 'exact' && fixedPointLiteral(v) === null) {
      // ...and "từ 20250801 trở đi" → "= 20250801" the same way back.
      const literal = mode === 'fixed' && v && isLiteralValid(v, kind) ? v : '';
      emit(fixedPointExpression(literal));
    }
  };

  const literalPlaceholder = {
    yyyymmdd: '20240101',
    yyyymm: '202401',
    iso_date: '2024-01-01',
    iso_datetime: '2024-01-01 00:00:00',
    integer: '0',
    number: '0',
    date_key: '',
    unknown: '',
  }[kind];
  const literalValid = isLiteralValid(value || '', kind);
  // The stored datetime is "YYYY-MM-DD HH:MM:SS"; <input type="datetime-local">
  // only accepts "YYYY-MM-DDTHH:MM[:SS]" and rendered blank for the space form.
  // Expressions ({{ … }}) stay in a plain text box.
  const useDateTimePicker =
    kind === 'iso_datetime' && (!value || DATETIME_RE.test(value.trim()));


  return (
    <div className={cn('space-y-1.5', className)}>
      {(supportsStartValue(kind) || isRange) && (
        <div className="text-xs font-medium">
          {t('pipelines.wizardV2.step3.loadRangeLabel', 'Cách xác định dữ liệu cần lấy')}
        </div>
      )}
      {/* Non-date cursor behaviour is already summarized in the table header. */}
      {(supportsStartValue(kind) || isRange) && (
      <select
        value={mode}
        onChange={(event) => switchMode(event.target.value as Mode)}
        aria-label={t(
          'pipelines.wizardV2.step3.loadRangeLabel',
          'Phạm vi dữ liệu cần đồng bộ',
        )}
        className="h-9 w-full rounded-md border bg-background px-3 text-sm"
      >
        <option value="none">
          {t(
            'pipelines.wizardV2.step3.wmModeNoneFriendly',
            'Lần đầu toàn bộ, sau đó chỉ giá trị mới (>)',
          )}
        </option>
        <option value="fixed">
          {t(
            'pipelines.wizardV2.step3.wmModeFixedFriendly',
            'Từ một mốc trở đi (≥ ở lần đầu)',
          )}
        </option>
        {(supportsScheduledValue(kind) || mode === 'point') && (
          <option value="point">
            {t(
              'pipelines.wizardV2.step3.wmModePointFriendly',
              'Theo ngày/kỳ của lần chạy',
            )}
          </option>
        )}
        {(supportsScheduledValue(kind) || mode === 'exact') && (
          <option value="exact">
            {t(
              'pipelines.wizardV2.step3.wmModeExactFriendly',
              'Một ngày/kỳ cố định (=)',
            )}
          </option>
        )}
      </select>
      )}

      {/* Per-mode controls for configurable date cursors. */}
      {mode === 'none' && supportsStartValue(kind) && (
        <div className="flex items-start gap-1.5 text-xs text-amber-700 dark:text-amber-300">
          <AlertCircle className="mt-0.5 h-3.5 w-3.5 shrink-0" />
          {t(
            'pipelines.wizardV2.step3.wmNoneHintFriendly',
            'Lần đầu đọc toàn bộ. Từ lần sau chỉ đọc {{column}} > giá trị lớn nhất đã nạp; không đọc lại kỳ cũ.',
            { column },
          )}
        </div>
      )}

      {mode === 'fixed' && (
        <div className="space-y-1.5">
          <label className="block space-y-1">
            <span className="text-xs text-muted-foreground">
              {t('pipelines.wizardV2.step3.fixedStartLabel', 'Bắt đầu từ')}
            </span>
            <input
              type={kind === 'iso_date' ? 'date' : useDateTimePicker ? 'datetime-local' : 'text'}
              inputMode={kind === 'integer' || kind === 'number' || kind === 'yyyymm' || kind === 'yyyymmdd' ? 'numeric' : undefined}
              value={useDateTimePicker ? toDateTimeLocal(value) : value}
              onChange={(e) =>
                emit(
                  (useDateTimePicker ? fromDateTimeLocal(e.target.value) : e.target.value) || null,
                )
              }
              placeholder={literalPlaceholder}
              aria-invalid={!literalValid}
              className={cn(
                'h-9 w-full rounded-md border bg-background px-3 font-mono text-sm',
                !literalValid && 'border-red-500 focus-visible:ring-red-500',
              )}
            />
          </label>
          {!literalValid && (
            <div className="flex items-start gap-1 text-xs text-red-600 dark:text-red-400">
              <AlertCircle className="mt-0.5 h-3.5 w-3.5 shrink-0" />
              {t(
                'pipelines.wizardV2.step3.invalidWatermarkValueFormat',
                'Giá trị chưa đúng định dạng: {{format}}.',
                { format: kindFormatExample(kind) },
              )}
            </div>
          )}
          <div className="text-xs text-muted-foreground">
            {t(
              'pipelines.wizardV2.step3.wmFixedHint',
              'Lần đầu lấy {{column}} ≥ mốc đã nhập. Từ lần sau chỉ lấy {{column}} > mốc lớn nhất đã lưu.',
              { column },
            )}
          </div>
        </div>
      )}

      {mode === 'point' && (editableSlice ? (
        <RelativeSliceFields
          slice={editableSlice}
          onChange={(next) => {
            const expression = relativeSliceExpression(next, kind);
            if (expression) emit(expression);
          }}
          t={t}
        />
      ) : (value || '').trim() ? (
        <div
          className="space-y-1.5 rounded-md border border-amber-200 bg-amber-50 px-2.5 py-2 text-xs text-amber-900 dark:border-amber-800 dark:bg-amber-950/20 dark:text-amber-200"
          data-testid="watermark-special-expression"
        >
          <div>
            {t(
              'pipelines.wizardV2.step3.sliceSpecialNote',
              'Bảng này được cấu hình bằng biểu thức không đổi được thành ô số. Để nguyên thì vẫn chạy như hiện tại.',
            )}
          </div>
          <code className="block break-all font-mono text-[11px] text-muted-foreground">{value}</code>
          {startSlice && (
            <button
              type="button"
              onClick={() => emit(startSlice)}
              className="rounded border border-amber-300 bg-background px-2 py-1 font-medium text-foreground hover:bg-muted dark:border-amber-700"
            >
              {t('pipelines.wizardV2.step3.sliceSpecialConvert', 'Chuyển sang chọn bằng ô số')}
            </button>
          )}
        </div>
      ) : null)}

      {mode === 'exact' && (
        <div className="space-y-1">
          <label className="flex items-center gap-2">
            <span className="shrink-0 font-mono text-xs text-muted-foreground">
              {column} =
            </span>
            <input
              type={dateColumn ? 'date' : 'text'}
              inputMode={kind === 'yyyymm' || kind === 'yyyymmdd' ? 'numeric' : undefined}
              value={fixedLiteral}
              onChange={(e) => emit(fixedPointExpression(e.target.value))}
              placeholder={literalPlaceholder}
              aria-invalid={fixedLiteral !== '' && !fixedValid}
              data-testid="watermark-fixed-value"
              className={cn(
                'h-9 min-w-0 flex-1 rounded-md border bg-background px-3 font-mono text-sm',
                fixedLiteral !== '' && !fixedValid && 'border-red-500 focus-visible:ring-red-500',
              )}
            />
          </label>
          {fixedLiteral !== '' && !fixedValid && (
            <div className="flex items-start gap-1 text-xs text-red-600 dark:text-red-400">
              <AlertCircle className="mt-0.5 h-3.5 w-3.5 shrink-0" />
              {t(
                'pipelines.wizardV2.step3.invalidWatermarkValueFormat',
                'Giá trị chưa đúng định dạng: {{format}}.',
                { format: kindFormatExample(kind) },
              )}
            </div>
          )}
          <div className="text-xs text-muted-foreground">
            {dateColumn
              ? t(
                  'pipelines.wizardV2.step3.wmExactHintDay',
                  'Lần chạy nào cũng lấy lại trọn ngày này và thay phần đó ở bảng đích.',
                )
              : t(
                  'pipelines.wizardV2.step3.wmExactHint',
                  'Lần chạy nào cũng lấy lại đúng giá trị này và thay phần đó ở bảng đích.',
                )}
          </div>
        </div>
      )}

      {(mode === 'none' || mode === 'fixed')
        && ['yyyymmdd', 'yyyymm', 'iso_date', 'date_key'].includes(kind) && (
          <div className="flex items-start gap-1.5 rounded-md border border-amber-200 bg-amber-50 px-2.5 py-2 text-xs text-amber-800 dark:border-amber-800 dark:bg-amber-950/20 dark:text-amber-300">
            <AlertCircle className="mt-0.5 h-3.5 w-3.5 shrink-0" />
            {t(
              'pipelines.wizardV2.step3.periodCursorLateDataWarning',
              'Mốc ngày/kỳ chỉ lấy giá trị lớn hơn kỳ đã lưu. Dòng đến muộn trong cùng kỳ sẽ không được lấy; nếu nguồn có cập nhật trong kỳ, hãy dùng “Theo ngày/kỳ của lần chạy” hoặc chọn cột thời gian cập nhật.',
            )}
          </div>
        )}
      {(mode === 'none' || mode === 'fixed') && ['integer', 'number'].includes(kind) && (
        <div className="flex items-start gap-1.5 text-xs text-muted-foreground">
          <AlertCircle className="mt-0.5 h-3.5 w-3.5 shrink-0" />
          {t(
            'pipelines.wizardV2.step3.numericCursorAppendOnlyWarning',
            'Cột số chỉ an toàn với dữ liệu append-only và giá trị luôn tăng. Thay đổi trên dòng cũ sẽ không được phát hiện.',
          )}
        </div>
      )}
      {/* The riskiest cursor of all used to be the only one with no caveat:
          a text column orders alphabetically, so `MA_TT_NEO > 'B9'` silently
          skips 'B10'. AWS Glue words the same requirement as "values reused
          throughout your dataset do not meet this criteria". */}
      {(mode === 'none' || mode === 'fixed') && kind === 'unknown' && (
        <div className="flex items-start gap-1.5 text-xs text-muted-foreground">
          <AlertCircle className="mt-0.5 h-3.5 w-3.5 shrink-0" />
          {t(
            'pipelines.wizardV2.step3.textCursorOrderingWarning',
            'Cột chữ so sánh theo thứ tự bảng chữ cái, không phải thời gian. Chỉ đúng khi giá trị mới luôn xếp sau giá trị cũ — mã cố định hay mã trạng thái thì không đạt.',
          )}
        </div>
      )}

      {/* What today's run would load — resolved by the server, which knows the
          app timezone. Replaces the separate "= giá trị được chọn" info box. */}
      {mode === 'point' && (
        <div className="text-xs leading-tight" data-testid="watermark-slice-preview">
          {isLoading ? (
            <span className="inline-flex items-center gap-1 text-muted-foreground">
              <Loader2 className="h-3 w-3 animate-spin" />
              {t('pipelines.wizardV2.step3.watermarkPreviewLoading', 'Đang tính…')}
            </span>
          ) : preview?.error ? (
            <span className="inline-flex items-center gap-1 text-red-600 dark:text-red-400">
              <AlertCircle className="h-3 w-3 shrink-0" />
              {preview.error}
            </span>
          ) : preview?.resolved ? (
            <span className="inline-flex items-start gap-1 text-emerald-700 dark:text-emerald-400">
              <CheckCircle2 className="mt-px h-3 w-3 shrink-0" />
              {editableSlice?.whole && preview.resolved.includes('..')
                ? t(
                    'pipelines.wizardV2.step3.sliceRunPreviewWhole',
                    'Chạy hôm nay sẽ lấy {{column}} từ đầu ngày {{lo}} đến hết ngày {{hi}} và thay phần này ở bảng đích.',
                    {
                      column,
                      lo: preview.resolved.split('..')[0],
                      hi: preview.resolved.split('..')[1],
                    },
                  )
                : editableSlice?.whole
                ? t(
                    'pipelines.wizardV2.step3.sliceRunPreviewWholeOne',
                    'Chạy hôm nay sẽ lấy {{column}} trọn ngày {{val}} và thay phần này ở bảng đích.',
                    { column, val: preview.resolved },
                  )
                : preview.resolved.includes('..')
                ? t(
                    'pipelines.wizardV2.step3.sliceRunPreviewRange',
                    'Chạy hôm nay sẽ lấy {{column}} từ {{lo}} đến {{hi}} và thay phần này ở bảng đích.',
                    {
                      column,
                      lo: preview.resolved.split('..')[0],
                      hi: preview.resolved.split('..')[1],
                    },
                  )
                : t(
                    'pipelines.wizardV2.step3.sliceRunPreviewOne',
                    'Chạy hôm nay sẽ lấy {{column}} = {{val}} và thay phần này ở bảng đích.',
                    { column, val: preview.resolved },
                  )}
            </span>
          ) : null}
        </div>
      )}
    </div>
  );
}

// ─────────────────────────────────────────────────────────────────────────
// Sub-components

function RelativeSliceFields({
  slice,
  onChange,
  t,
}: {
  slice: RelativeSlice;
  onChange: (next: RelativeSlice) => void;
  t: TFn;
}) {
  const day = slice.unit === 'day';
  const max = day ? 366 : 120;
  return (
    <div className="space-y-1.5">
      <div className="grid gap-2 sm:grid-cols-2">
        <label className="block space-y-1">
          <span className="block text-xs text-muted-foreground">
            {day
              ? t('pipelines.wizardV2.step3.sliceNewestDay', 'Ngày mới nhất cần lấy')
              : t('pipelines.wizardV2.step3.sliceNewestMonth', 'Tháng mới nhất cần lấy')}
          </span>
          <span className="flex items-center gap-1.5">
            <span className="font-mono text-sm">{day ? 'T' : 'M'} −</span>
            <WholeNumberInput
              value={slice.lag}
              min={0}
              max={max}
              onCommit={(lag) => onChange({ ...slice, lag })}
              testId="watermark-slice-lag"
            />
          </span>
        </label>
        <label className="block space-y-1">
          <span className="block text-xs text-muted-foreground">
            {day
              ? t('pipelines.wizardV2.step3.sliceCountDays', 'Số ngày lấy mỗi lần')
              : t('pipelines.wizardV2.step3.sliceCountMonths', 'Số tháng lấy mỗi lần')}
          </span>
          <span className="flex items-center gap-1.5">
            <WholeNumberInput
              value={slice.count}
              min={1}
              max={max}
              onCommit={(count) => onChange({ ...slice, count })}
              testId="watermark-slice-count"
            />
            <span className="text-sm text-muted-foreground">
              {day
                ? t('pipelines.wizardV2.step3.sliceUnitDays', 'ngày')
                : t('pipelines.wizardV2.step3.sliceUnitMonths', 'tháng')}
            </span>
          </span>
        </label>
      </div>
      <div className="text-xs text-muted-foreground">
        {day
          ? t(
              'pipelines.wizardV2.step3.sliceCountHintDays',
              'Tăng số ngày khi nguồn còn sửa dữ liệu của những ngày trước.',
            )
          : t(
              'pipelines.wizardV2.step3.sliceCountHintMonths',
              'Tăng số tháng khi nguồn còn sửa dữ liệu của những tháng trước.',
            )}
      </div>
    </div>
  );
}

// A small whole-number box: commits only valid values, and an emptied or
// out-of-range box returns to the saved number when it loses focus.
function WholeNumberInput({
  value,
  min,
  max,
  onCommit,
  testId,
}: {
  value: number;
  min: number;
  max: number;
  onCommit: (next: number) => void;
  testId: string;
}) {
  const [draft, setDraft] = useState(String(value));
  useEffect(() => setDraft(String(value)), [value]);
  const accept = (text: string) => {
    const n = Number(text);
    return text.trim() !== '' && Number.isInteger(n) && n >= min && n <= max ? n : null;
  };
  const valid = accept(draft) !== null;
  return (
    <input
      type="number"
      inputMode="numeric"
      min={min}
      max={max}
      step={1}
      value={draft}
      onChange={(e) => {
        setDraft(e.target.value);
        const next = accept(e.target.value);
        if (next !== null && next !== value) onCommit(next);
      }}
      onBlur={() => setDraft(String(value))}
      aria-invalid={!valid}
      data-testid={testId}
      className={cn(
        'h-9 w-20 rounded-md border bg-background px-2 font-mono text-sm',
        !valid && 'border-red-500 focus-visible:ring-red-500',
      )}
    />
  );
}
