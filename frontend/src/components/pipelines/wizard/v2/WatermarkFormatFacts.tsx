import { useEffect, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { AlertTriangle, CheckCircle2, Info, Loader2 } from 'lucide-react';

import type { ProbeWatermarkResult, WatermarkValueKind } from '@/types/pipeline';

import {
  DATE_KINDS,
  resolveWatermarkFormat,
  useWatermarkEvidence,
  type FormatBasis,
  type ResolvedFormat,
} from './watermarkFormat';
import { dataTypeFamily } from './watermarkSemantics';

type TFn = ReturnType<typeof useTranslation>['t'];

const k = (key: string) => `pipelines.wizardV2.step3.wmFormat.${key}`;

const EXAMPLE: Partial<Record<WatermarkValueKind, string>> = {
  yyyymmdd: '20260701',
  yyyymm: '202607',
  iso_date: '2026-07-01',
  iso_datetime: '2026-07-01 08:30:00',
};

function shapeLabel(t: TFn, kind: WatermarkValueKind, evidence: ProbeWatermarkResult | null): string {
  if (kind === 'yyyymmdd' && evidence?.grain === 'month') {
    return evidence.anchor === 'period_end'
      ? t(k('monthAsLastDay'), 'Kỳ tháng, ghi bằng ngày cuối tháng')
      : t(k('monthAsFirstDay'), 'Kỳ tháng, ghi bằng ngày 01 (YYYYMM01)');
  }
  switch (kind) {
    case 'yyyymmdd': return t(k('yyyymmdd'), 'Ngày dạng YYYYMMDD');
    case 'yyyymm': return t(k('yyyymm'), 'Tháng dạng YYYYMM');
    case 'iso_date': return t(k('isoDate'), 'Ngày dạng YYYY-MM-DD');
    case 'iso_datetime': return t(k('isoDatetime'), 'Ngày giờ');
    case 'integer':
    case 'number': return t(k('notDate'), 'Không phải ngày/kỳ — số tăng dần');
    default: return t(k('open'), 'Chưa xác định');
  }
}

function choiceLabel(t: TFn, kind: WatermarkValueKind, evidence: ProbeWatermarkResult | null): string {
  const example = EXAMPLE[kind];
  const label = shapeLabel(t, kind, evidence);
  return example ? `${label} — ${example}` : label;
}

function basisText(
  t: TFn,
  basis: FormatBasis,
  evidence: ProbeWatermarkResult | null,
  column: string,
  dataType: string | null | undefined,
): string {
  switch (basis) {
    case 'type':
      return evidence?.low && evidence?.high
        ? t(k('basisTypeRange'), 'Theo kiểu {{type}} của cột · dữ liệu {{low}} → {{high}}', {
            type: dataType || '—', low: evidence.low, high: evidence.high,
          })
        : t(k('basisType'), 'Theo kiểu {{type}} của cột', { type: dataType || '—' });
    case 'width': return t(k('basisWidth'), 'Theo độ rộng khai báo {{type}}', { type: dataType || '—' });
    case 'name': return t(k('basisName'), 'Suy từ tên cột {{column}}', { column });
    case 'operator': return t(k('basisOperator'), 'Bạn đã chọn');
    case 'data':
      if (evidence?.source === 'sample') {
        return t(k('basisSample'), 'Đọc thử {{n}} dòng ở nguồn', { n: evidence.sampled.toLocaleString() });
      }
      return evidence?.low && evidence?.high
        ? t(k('basisStats'), 'Theo thống kê của nguồn: {{low}} → {{high}}', { low: evidence.low, high: evidence.high })
        : t(k('basisStatsPlain'), 'Theo thống kê của nguồn');
  }
}

interface Props {
  connectionId?: string | null;
  sourceSchema?: string | null;
  sourceTable?: string | null;
  column: string | null;
  dataType?: string | null;
  sourceDbType?: string | null;
  /** Classified statistics the crawler cached for this column. */
  cachedProfile?: ProbeWatermarkResult | null;
  probeWorthwhile: boolean;
  /** The name or type marks this column as a date/period candidate. */
  dateCandidate: boolean;
  storedKind: WatermarkValueKind | null | undefined;
  autoKind: WatermarkValueKind | null | undefined;
  /** `written` is true when the shape is written through from the facts, not chosen. */
  onKindChange: (kind: WatermarkValueKind, grain: 'day' | 'month' | null, written?: boolean) => void;
}

/** What the chosen column holds: its value shape, the basis for it, and caveats. */
export function WatermarkFormatFacts({
  connectionId, sourceSchema, sourceTable, column, dataType, sourceDbType,
  cachedProfile, probeWorthwhile, dateCandidate, storedKind, autoKind, onKindChange,
}: Props) {
  const { t } = useTranslation();
  const [overriding, setOverriding] = useState(false);
  const { evidence, probing, probeFailed, retry } = useWatermarkEvidence({
    connectionId, sourceSchema, sourceTable, column, cachedProfile, probeWorthwhile,
  });
  const resolved = resolveWatermarkFormat({
    column, dataType, sourceDbType, storedKind, autoKind, evidence,
  });
  const grain = evidence?.grain === 'month' || evidence?.grain === 'day' ? evidence.grain : null;
  const choose = (kind: WatermarkValueKind) => onKindChange(kind, grain);

  // Settled facts are written through, so the load, the start-value input and
  // the run-date presets all use the shape shown here.
  useEffect(() => {
    if (!column || !resolved.basis || resolved.basis === 'operator') return;
    if (resolved.kind !== storedKind) onKindChange(resolved.kind, grain, true);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [column, resolved.kind, resolved.basis, storedKind]);

  useEffect(() => setOverriding(false), [column]);

  if (!column) return null;

  const family = dataTypeFamily(dataType);
  const showsFormat = dateCandidate
    || family === 'date' || family === 'datetime'
    || DATE_KINDS.includes(resolved.kind)
    || (resolved.dataKind != null && DATE_KINDS.includes(resolved.dataKind));

  const warnings = warningsFor(t, resolved, evidence, choose);
  // Only where the values could still change the answer.
  const dataCouldDecide = !showsFormat
    || resolved.basis === null || resolved.basis === 'name' || resolved.basis === 'width';
  const probeStatus = !dataCouldDecide ? null : probing ? (
    <span className="inline-flex items-center gap-1">
      <Loader2 className="h-3 w-3 animate-spin" />
      {t(k('probing'), 'đang kiểm tra ở nguồn…')}
    </span>
  ) : probeFailed ? (
    <span>
      {t(k('probeFailed'), 'chưa kiểm tra được ở nguồn')}{' '}
      <button type="button" onClick={retry} className="text-primary hover:underline">
        {t(k('retry'), 'Thử lại')}
      </button>
    </span>
  ) : null;

  if (!showsFormat) {
    if (!evidence && !probeStatus) return null;
    return (
      <div className="space-y-1 text-[11px] text-muted-foreground">
        {evidence?.low && evidence?.high && (
          <div>{t(k('numberRange'), 'Giá trị ở nguồn: {{low}} → {{high}}', { low: evidence.low, high: evidence.high })}</div>
        )}
        {probeStatus && <div>{probeStatus}</div>}
        {warnings}
      </div>
    );
  }

  const canOverride = resolved.choices.length > 1;
  const asking = resolved.basis === null || overriding;

  return (
    <div className="space-y-1.5" data-testid="watermark-format-facts">
      {asking ? (
        <label className="block space-y-1">
          <span className="text-xs font-medium">
            {t(k('question'), '{{column}} lưu giá trị theo dạng nào?', { column })}
          </span>
          <select
            value={resolved.basis === null ? '' : resolved.kind}
            onChange={(event) => {
              if (!event.target.value) return;
              choose(event.target.value as WatermarkValueKind);
              setOverriding(false);
            }}
            data-testid="watermark-value-kind"
            className="h-9 w-full rounded-md border bg-background px-3 text-sm"
          >
            {resolved.basis === null && (
              <option value="">{t(k('choose'), 'Chọn dạng giá trị…')}</option>
            )}
            {resolved.choices.map((kind) => (
              <option key={kind} value={kind}>{choiceLabel(t, kind, evidence)}</option>
            ))}
          </select>
          <span className="block text-[11px] text-muted-foreground">
            {overriding ? (
              <button type="button" onClick={() => setOverriding(false)} className="text-primary hover:underline">
                {t(k('cancel'), 'Giữ như cũ')}
              </button>
            ) : (
              <>
                {t(
                  k('openHint'),
                  'Chỉ cần khi đặt mốc bắt đầu hoặc chạy theo ngày/kỳ. Bỏ qua vẫn nạp đúng: lần đầu lấy toàn bộ, sau đó chỉ lấy giá trị lớn hơn mốc đã lưu.',
                )}
                {probeStatus && <> · {probeStatus}</>}
              </>
            )}
          </span>
        </label>
      ) : (
        <div className="flex items-start gap-1.5 text-xs">
          {resolved.basis === 'name' ? (
            <Info className="mt-0.5 h-3.5 w-3.5 shrink-0 text-muted-foreground" />
          ) : (
            <CheckCircle2 className="mt-0.5 h-3.5 w-3.5 shrink-0 text-emerald-600" />
          )}
          <div className="min-w-0 flex-1">
            <div>
              <span className="font-medium">{shapeLabel(t, resolved.kind, evidence)}</span>
              {EXAMPLE[resolved.kind] && evidence?.source !== 'stats' && (
                <span className="text-muted-foreground"> · vd {evidence?.examples[0] ?? EXAMPLE[resolved.kind]}</span>
              )}
            </div>
            <div className="break-words text-[11px] text-muted-foreground" title={evidence?.analyzed_at ?? undefined}>
              {basisText(t, resolved.basis!, evidence, column, dataType)}
              {probeStatus && <> · {probeStatus}</>}
            </div>
          </div>
          {canOverride && (
            <button
              type="button"
              onClick={() => setOverriding(true)}
              className="shrink-0 text-[11px] text-primary hover:underline"
              data-testid="watermark-format-override"
            >
              {t(k('override'), 'Không đúng?')}
            </button>
          )}
        </div>
      )}
      {warnings}
    </div>
  );
}

function warningsFor(
  t: TFn,
  resolved: ResolvedFormat,
  evidence: ProbeWatermarkResult | null,
  onKindChange: (kind: WatermarkValueKind) => void,
) {
  const lines: React.ReactNode[] = [];
  if (resolved.basis === 'operator' && resolved.dataKind) {
    const dataKind = resolved.dataKind;
    lines.push(
      <span key="vs-data">
        {t(k('warnOperatorVsData'), 'Dữ liệu nguồn cho thấy: {{shape}}.', {
          shape: choiceLabel(t, dataKind, evidence),
        })}{' '}
        <button type="button" onClick={() => onKindChange(dataKind)} className="underline">
          {t(k('useData'), 'Dùng theo dữ liệu')}
        </button>
      </span>,
    );
  }
  if (resolved.kind === 'yyyymmdd' && evidence?.grain === 'month') {
    lines.push(
      <span key="month">
        {t(k('warnMonthAsDate'), 'Mỗi giá trị là một THÁNG — chạy theo tháng (M-1), đừng chạy theo ngày.')}
      </span>,
    );
  }
  if (evidence?.monotonic_hint === 'low_cardinality') {
    lines.push(
      <span key="card">
        {t(k('warnLowCardinality'), 'Chỉ có {{d}} giá trị khác nhau — giá trị bị dùng lại thì mốc sẽ bỏ sót dòng.', {
          d: evidence.distinct,
        })}
      </span>,
    );
  }
  if ((evidence?.null_in_sample ?? 0) > 0) {
    lines.push(
      <span key="nulls">
        {t('pipelines.wizardV2.step3.probeNulls', 'Có dòng để trống cột này ở nguồn — dòng trống sẽ không bao giờ được nạp.')}
      </span>,
    );
  }
  return lines.map((line, index) => (
    <div
      key={index}
      className="flex items-start gap-1.5 text-[11px] leading-relaxed text-amber-700 dark:text-amber-400"
    >
      <AlertTriangle className="mt-0.5 h-3.5 w-3.5 shrink-0" />
      <span className="min-w-0">{line}</span>
    </div>
  ));
}
