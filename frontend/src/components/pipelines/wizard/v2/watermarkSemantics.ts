import type { DetectIncrementalCandidate, WatermarkValueKind } from '@/types/pipeline';

export type { WatermarkValueKind } from '@/types/pipeline';

export type WatermarkDataFamily =
  | 'date'
  | 'datetime'
  | 'integer'
  | 'number'
  | 'string'
  | 'boolean'
  | 'unsupported'
  | 'unknown';

export interface WatermarkColumnCapability {
  valueKind: WatermarkValueKind;
  dataFamily: WatermarkDataFamily;
  /** Values can be put in order at all — the only bar for being selectable. */
  eligible: boolean;
  /** Type or naming establishes ordering. Ranks and warns; never blocks. */
  proven: boolean;
  hint: string;
  /**
   * Enough signal — an encoded-date name, or a text column named like a
   * timestamp — that the values are likely dates written in a shape the
   * wizard would otherwise have to guess. Shows the format panel, which
   * only ever informs: filtering new rows works from `>` alone, so nothing
   * here gates the step.
   */
  encodedDateCandidate: boolean;
  /**
   * Worth touching the source to sample this column. False when the type or
   * name make an encoded date obviously impossible (a plain varchar code like
   * `MA_TT`, an id-like integer) — reading a 2000-row sample there costs the
   * operator up to 15 seconds and returns nothing the wizard can use.
   */
  probeWorthwhile: boolean;
}

const VALUE_KINDS = new Set<WatermarkValueKind>([
  'yyyymmdd',
  'yyyymm',
  'iso_date',
  'iso_datetime',
  'integer',
  'number',
  'date_key',
  'unknown',
]);

const PERIOD_TOKENS = new Set(['ky', 'period', 'cycle', 'billing', 'invoice', 'bill']);
const DAY_TOKENS = new Set(['day', 'date', 'ngay']);
const MONTH_TOKENS = new Set(['month', 'monthly', 'thang']);
const MONOTONIC_KEY_NAMES = new Set(['id', 'pk', 'row_id', 'rowid', 'seq', 'sequence_id']);
const DAY_EXACT = new Set([
  'business_date',
  'biz_date',
  'txn_date',
  'trans_date',
  'trade_date',
  'value_date',
  'as_of_date',
  'asof_date',
  'process_date',
  'report_date',
  'posting_date',
  'effective_date',
  'data_date',
  'snapshot_date',
  'day_key',
  'date_key',
]);

function normalizeName(name: string | null | undefined): string {
  return (name || '')
    .normalize('NFD')
    .replace(/[\u0300-\u036f]/g, '')
    .trim()
    .toLowerCase();
}

function nameTokens(name: string): Set<string> {
  return new Set(name.split(/[^a-z0-9]+/).filter(Boolean));
}

function hasAny(tokens: Set<string>, expected: Set<string>): boolean {
  for (const token of expected) if (tokens.has(token)) return true;
  return false;
}

export function dataTypeFamily(dataType: string | null | undefined): WatermarkDataFamily {
  if (!dataType?.trim()) return 'unknown';
  const dt = dataType.trim().toLowerCase().replace(/\s+/g, ' ');
  if (dt.includes('timestamp') || dt.includes('datetime')) return 'datetime';
  if (dt === 'date' || dt.startsWith('date(')) return 'date';
  if (/^(bigint|integer|int|smallint|serial|bigserial|int4|int8)(\b|$)/.test(dt)) {
    return 'integer';
  }
  if (/^(number|numeric|decimal)(\s*\(\s*\d+\s*(,\s*0\s*)?\))?$/.test(dt)) {
    return 'integer';
  }
  if (/^(number|numeric|decimal|float|double|real)/.test(dt)) return 'number';
  if (/(char|varchar|nvarchar|text|string)/.test(dt)) return 'string';
  if (/(^|\b)(bool|boolean|tinyint)(\b|$)/.test(dt)) return 'boolean';
  return 'unsupported';
}

export function inferEncodedDateNameKind(
  columnName: string | null | undefined,
): WatermarkValueKind | null {
  const name = normalizeName(columnName);
  const tokens = nameTokens(name);
  if (name.includes('yyyymmdd')) return 'yyyymmdd';
  if (name.includes('yyyymm')) return 'yyyymm';
  if (
    name === 'mo_key'
    || name === 'month_key'
    || name.endsWith('mo_key')
    || name.endsWith('month_key')
    || name.includes('monthkey')
    || hasAny(tokens, MONTH_TOKENS)
  ) return 'yyyymm';
  if (name === 'wk_key' || name === 'week_key' || name.endsWith('week_key')) {
    return 'date_key';
  }
  if (
    DAY_EXACT.has(name)
    || name.endsWith('day_key')
    || name.endsWith('date_key')
    || name.includes('daykey')
    || name.includes('datekey')
    || hasAny(tokens, DAY_TOKENS)
  ) return 'yyyymmdd';
  if (
    hasAny(tokens, PERIOD_TOKENS)
    || name.startsWith('ky')
    || ['period', 'cycle', 'billing', 'invoice'].some((marker) => name.includes(marker))
  ) return 'date_key';
  return null;
}

export function inferKindFromColumnMetadata(
  columnName: string | null | undefined,
  dataType?: string | null,
): WatermarkValueKind {
  const family = dataTypeFamily(dataType);
  if (family === 'datetime') return 'iso_datetime';
  if (family === 'date') return 'iso_date';
  const encoded = inferEncodedDateNameKind(columnName);
  if (encoded && ['integer', 'number', 'string', 'unknown'].includes(family)) return encoded;

  const name = normalizeName(columnName);
  if (
    (family === 'string' || family === 'unknown')
    && (name.endsWith('_at') || name.includes('timestamp') || name.includes('datetime') || name.endsWith('_time'))
  ) return 'iso_datetime';
  if (family === 'integer') return 'integer';
  if (family === 'number') return 'number';
  return 'unknown';
}

export function assessWatermarkColumn(
  column: Pick<DetectIncrementalCandidate, 'column' | 'data_type'>
    & Partial<DetectIncrementalCandidate>,
  sourceDbType?: string | null,
): WatermarkColumnCapability {
  const family = dataTypeFamily(column.data_type);
  const localKind = inferKindFromColumnMetadata(column.column, column.data_type);
  const apiKind = column.value_kind && VALUE_KINDS.has(column.value_kind)
    ? column.value_kind
    : null;
  // Oracle DATE stores both calendar date and time-of-day. Treating it as an
  // ANSI date would make `column = today` match midnight only and silently
  // miss the rest of the day.
  const oracleDate = sourceDbType?.toLowerCase() === 'oracle' && family === 'date';
  const valueKind = oracleDate ? 'iso_datetime' : (apiKind ?? localKind);
  const normalizedName = normalizeName(column.column);
  const encodedNameKind = inferEncodedDateNameKind(column.column);
  // Comparable is not the same as monotonic. A generic NUMBER such as
  // PHANVUNG_ID may contain a small, repeating domain and must not become a
  // cursor merely because MAX/greater-than can be evaluated.
  // [2026-09-05] Selectable is a question about the TYPE — can these values be
  // put in order at all — and nothing else. It used to also require the name
  // to match a dictionary, which made a numeric period column the dictionary
  // did not know (PRD_ID, or any non-English naming at another customer)
  // impossible to choose even when the operator knew it was right. No other
  // platform gates this; AWS Glue states the requirement and lets you set it,
  // Databricks answers a wrong choice with INVALID_CURSOR_COLUMNS at run time.
  // The name dictionary now only feeds `proven` below, which ranks and warns.
  // `unknown` means the crawl cached no type, where the operator knows more
  // than we do. Only a two-valued flag or an unorderable blob stays out.
  // [2026-09-05] Eligibility is a question about the TYPE. Ordered types are
  // in; a two-valued flag and an unorderable blob are out; and plain text is
  // out too — `>` on it sorts alphabetically, so `TEN_TT > 'Đang hoạt động'`
  // skips every row before it and 'B10' never follows 'B9'. It loses rows
  // without failing. Confluent's JDBC Source connector accepts only a numeric
  // (`incrementing`) or timestamp (`timestamp`) cursor and validates the type;
  // Airbyte, Fivetran, Sling and Glue document the same requirement.
  //
  // Text that demonstrably holds a date still qualifies — the name says so and
  // `valueKind` reflects it — because a zero-padded date in a VARCHAR does
  // order correctly. Filtering on true text is what the source filter is for.
  const textWithoutDateEvidence = family === 'string' && valueKind === 'unknown';
  const localEligible = !['boolean', 'unsupported'].includes(family)
    && !textWithoutDateEvidence;
  const localProven = ['date', 'datetime'].includes(family)
    || (['integer', 'number', 'string'].includes(family) && encodedNameKind !== null)
    || (family === 'integer' && MONOTONIC_KEY_NAMES.has(normalizedName))
  const numericWithoutMonotonicSignal = ['integer', 'number'].includes(family)
    && encodedNameKind === null
    && !MONOTONIC_KEY_NAMES.has(normalizedName);
  // Format panel is only worth showing when the values are dates AND the
  // encoding is not already obvious from the type. A NUMBER named KY_CUOC
  // could be YYYYMM or YYYYMMDD; a NUMBER named DAY_KEY is already YYYYMMDD
  // by convention; a real DATE/TIMESTAMP column has no format ambiguity at
  // all. A plain integer counter or a text business code (`MA_TT`, `PRD_ID`)
  // holds no date, so the question has no answer.
  const localCandidate = (['integer', 'number', 'string'].includes(family) && encodedNameKind !== null)
    || (family === 'string' && ['iso_date', 'iso_datetime'].includes(valueKind));
  // The sample is worth running whenever ordering is likely — a DATE column
  // benefits from "vd 2026-08-15" beside the picker even though its format is
  // never in question. What we skip is a probe on a column that cannot carry
  // a date at all: 15 s wasted for `text` or `integer`.
  const localProbeWorthwhile = ['date', 'datetime'].includes(family)
    || localCandidate
    || (family === 'integer' && MONOTONIC_KEY_NAMES.has(normalizedName));
  return {
    valueKind,
    dataFamily: family,
    proven: column.watermark_confidence
      ? column.watermark_confidence === 'proven'
      : localProven,
    eligible: typeof column.eligible_as_watermark === 'boolean'
      ? column.eligible_as_watermark
      : localEligible,
    hint: column.eligibility_hint?.trim()
      || (!localEligible
        ? (family === 'boolean'
          ? 'Cột cờ đúng/sai chỉ có hai giá trị nên không thể làm mốc tăng dần.'
          : textWithoutDateEvidence
            ? 'Cột chữ so sánh theo bảng chữ cái nên không làm mốc tăng dần được (\'B9\' đứng sau \'B10\'), dễ bỏ sót dòng mà không báo lỗi. Cần lọc theo cột này thì dùng “Lọc thêm” ở phần nâng cao.'
            : 'Kiểu dữ liệu này không so sánh theo thứ tự được nên không làm mốc được.')
        : localProven
          ? 'Chỉ dùng khi giá trị phản ánh dữ liệu mới và không quay lại mốc cũ.'
          : numericWithoutMonotonicSignal
            ? 'Kiểu số không tự chứng minh cột luôn tăng. Chỉ chọn nếu bạn biết giá trị không bị dùng lại — mã trạng thái hay số hiệu bản sửa đổi thì không đạt.'
            : 'Chưa xác minh được cột này luôn tăng. Chọn nếu bạn biết chắc dữ liệu mới luôn có giá trị lớn hơn.'),
    encodedDateCandidate: localCandidate,
    probeWorthwhile: localProbeWorthwhile,
  };
}

export function inferKindFromExpression(expression: string): WatermarkValueKind | null {
  const compact = (expression || '').replace(/\s+/g, '').toLowerCase();
  if (!compact.includes('{{') && !compact.includes('{%')) return null;
  if (compact.includes('to_yyyymmdd(')) return 'yyyymmdd';
  if (compact.includes('to_yyyymm(')) return 'yyyymm';
  return null;
}

// A fixed value in "= the run's value" mode is stored as an expression that
// always renders the same literal: it keeps that mode's semantics (replace
// exactly this slice on every run), where a bare literal means "≥ on the first
// run, then follow the cursor". The operator only ever types the literal.
const FIXED_POINT_RE = /^\{\{\s*(?:'([^'{}]*)'|(\d+))\s*\}\}$/;

/** The literal of a fixed "= value" expression, '' while still empty, else null. */
export function fixedPointLiteral(expression: string | null | undefined): string | null {
  const match = FIXED_POINT_RE.exec((expression || '').trim());
  if (!match) return null;
  return (match[1] ?? match[2] ?? '').trim();
}

export function fixedPointExpression(literal: string): string {
  return `{{ '${literal.replace(/['{}]/g, '').trim()}' }}`;
}

export function supportsScheduledValue(kind: WatermarkValueKind): boolean {
  // DATE / TIMESTAMP take whole days or months (parseRelativeSlice).
  return kind === 'yyyymmdd' || kind === 'yyyymm' || kind === 'iso_date' || kind === 'iso_datetime';
}

// [2026-10-29] A slice that follows the run date, set with two numbers: the
// newest day (or month) sits `lag` units before the run, and each run reloads
// `count` units ending there. T-2 is {day, 2, 1}; "7 days up to yesterday" is
// {day, 1, 7}. The operator used to pick from three presets or hand-write
// `{{ to_yyyymmdd(run_date_offset(days=-2)) }}`, and a multi-day window could
// not be created at all. Power BI ("refresh N days before refresh date"), dbt
// (`lookback`) and Airbyte ("Lookback Window" in days) all ask for numbers.
// The stored value stays the expression the runtime already renders, and a
// point is just a range whose ends meet, so nothing downstream changes.
//
// A DATE/TIMESTAMP column counts whole days with both ends included, like a
// YYYYMMDD key: the run reads a bare-date bound up to 00:00 of the next day
// (`day_after`, watermark_template.py), so `T-1` is all of yesterday whatever
// time its rows carry. A month of such a column runs from its first day to
// its last.
export type SliceUnit = 'day' | 'month';

export interface RelativeSlice {
  unit: SliceUnit;
  lag: number;
  count: number;
}

/** A slice read back from a stored expression; `whole` = days of a DATE/TIMESTAMP column. */
export interface ParsedSlice extends RelativeSlice {
  whole: boolean;
}

export function isDateKind(kind: WatermarkValueKind): boolean {
  return kind === 'iso_date' || kind === 'iso_datetime';
}

const SLICE_END_RE =
  /^\{\{(to_yyyymmdd\(|to_yyyymm\()?(first_day_of_month\(|last_day_of_month\()?(?:run_date|run_date_offset\((days|months)=(-?\d+)\))(\)*)\}\}$/;

interface SliceEnd {
  /** null for a bare run date, which fits either unit. */
  unit: SliceUnit | null;
  /** Units back from the run date. */
  n: number;
  encoding: string;
  edge: 'first' | 'last' | null;
}

function parseSliceEnd(text: string): SliceEnd | null {
  const match = SLICE_END_RE.exec(text.replace(/\s+/g, ''));
  if (!match) return null;
  const [, wrap, edgeOf, offsetUnit, offset, closers] = match;
  if (closers.length !== Number(!!wrap) + Number(!!edgeOf)) return null;
  const edge = edgeOf ? (edgeOf.startsWith('first') ? 'first' : 'last') : null;
  // A YYYYMMDD month is written as its first day.
  if (wrap === 'to_yyyymmdd(' && edge === 'last') return null;
  const monthShaped = !!edge || wrap === 'to_yyyymm(';
  let unit: SliceUnit | null = monthShaped ? 'month' : null;
  if (offsetUnit === 'days') {
    if (monthShaped) return null;
    unit = 'day';
  } else if (offsetUnit === 'months') {
    // The same day a month back is not a period anyone loads.
    if (!monthShaped) return null;
  }
  return { unit, n: offset ? -Number(offset) || 0 : 0, encoding: wrap ?? '', edge };
}

/** The numbers behind a run-relative expression, or null if it is anything else. */
export function parseRelativeSlice(expression: string | null | undefined): ParsedSlice | null {
  const v = (expression || '').trim();
  if (!v || fixedPointLiteral(v) !== null) return null;
  const sep = v.indexOf('..');
  const lo = parseSliceEnd(sep < 0 ? v : v.slice(0, sep));
  const hi = sep < 0 ? lo : parseSliceEnd(v.slice(sep + 2));
  if (!lo || !hi || lo.encoding !== hi.encoding) return null;
  const unit = lo.unit ?? hi.unit ?? 'day';
  if ((lo.unit && lo.unit !== unit) || (hi.unit && hi.unit !== unit)) return null;
  const whole = lo.encoding === '';
  if (whole && unit === 'month' && (lo.edge !== 'first' || hi.edge !== 'last')) return null;
  if (hi.n < 0 || lo.n < hi.n) return null;
  return { unit, lag: hi.n, count: lo.n - hi.n + 1, whole };
}

/** The unit a column's values come in, when the run date can pick them. */
export function sliceUnitFor(
  kind: WatermarkValueKind,
  grain?: 'day' | 'month' | null,
): SliceUnit | null {
  if (kind === 'yyyymm') return 'month';
  if (kind === 'yyyymmdd' || isDateKind(kind)) return grain === 'month' ? 'month' : 'day';
  return null;
}

/** The expression the runtime renders for `slice`, or null if `kind` cannot hold it. */
export function relativeSliceExpression(
  slice: RelativeSlice,
  kind: WatermarkValueKind,
): string | null {
  if (!supportsScheduledValue(kind) || slice.lag < 0 || slice.count < 1) return null;
  const whole = isDateKind(kind);
  const units = slice.unit === 'day' ? 'days' : 'months';
  const end = (back: number, edge: 'first' | 'last'): string | null => {
    const date = back === 0 ? 'run_date' : `run_date_offset(${units}=${-back})`;
    if (slice.unit === 'day') {
      if (kind === 'yyyymmdd') return `{{ to_yyyymmdd(${date}) }}`;
      return whole ? `{{ ${date} }}` : null;
    }
    if (kind === 'yyyymmdd') return `{{ to_yyyymmdd(first_day_of_month(${date})) }}`;
    if (kind === 'yyyymm') return `{{ to_yyyymm(${date}) }}`;
    return whole ? `{{ ${edge}_day_of_month(${date}) }}` : null;
  };
  const oldest = end(slice.lag + slice.count - 1, 'first');
  const newest = end(slice.lag, 'last');
  if (!oldest || !newest) return null;
  // A month of days always spans first..last; anything else of one unit is a point.
  const point = slice.count === 1 && !(whole && slice.unit === 'month');
  return point ? newest : `${oldest}..${newest}`;
}

/** "T", "T-2", "M-1" — how operators here name a day or month relative to the run. */
export function sliceToken(unit: SliceUnit, n: number): string {
  const letter = unit === 'day' ? 'T' : 'M';
  return n === 0 ? letter : `${letter}-${n}`;
}

/**
 * Whether "start loading from <value>" is a question worth asking.
 *
 * Only for cursors that carry a date. "Chỉ lấy từ 2024 trở đi" is a business
 * decision an operator makes on purpose — how much history do I want. "Lấy từ
 * MA_TT_NEO ≥ 'ABC123' trở đi" is not a decision anyone can reason about, and
 * for a surrogate id it is an implementation detail, not an intent.
 *
 * This is what every platform does. Fivetran exposes "Sync data from",
 * Stitch and the Singer SDK a `start_date`, AWS DMS a "CDC start time" — all
 * of them typed as a date, all of them absent for a non-date cursor, where
 * the only offer is "load everything once, then follow the cursor".
 */
export function supportsStartValue(kind: WatermarkValueKind): boolean {
  return kind === 'yyyymmdd'
    || kind === 'yyyymm'
    || kind === 'iso_date'
    || kind === 'iso_datetime'
    || kind === 'date_key';
}

export function isLiteralValid(value: string, kind: WatermarkValueKind): boolean {
  const raw = value.trim();
  if (!raw) return true;
  const fixed = fixedPointLiteral(raw);
  if (fixed !== null) return fixed !== '' && isLiteralValid(fixed, kind);
  if (raw.includes('{{') || raw.includes('{%') || raw.includes('..')) return true;
  if (kind === 'integer') return /^-?\d+$/.test(raw);
  if (kind === 'number') return /^-?\d+(\.\d+)?$/.test(raw);
  if (kind === 'yyyymm') {
    if (!/^\d{6}$/.test(raw)) return false;
    const month = Number(raw.slice(4, 6));
    return month >= 1 && month <= 12;
  }
  if (kind === 'yyyymmdd') {
    if (!/^\d{8}$/.test(raw)) return false;
    const year = Number(raw.slice(0, 4));
    const month = Number(raw.slice(4, 6));
    const day = Number(raw.slice(6, 8));
    const parsed = new Date(Date.UTC(year, month - 1, day));
    return parsed.getUTCFullYear() === year
      && parsed.getUTCMonth() === month - 1
      && parsed.getUTCDate() === day;
  }
  if (kind === 'iso_date') {
    if (!/^\d{4}-\d{2}-\d{2}$/.test(raw)) return false;
    const [year, month, day] = raw.split('-').map(Number);
    const parsed = new Date(Date.UTC(year, month - 1, day));
    return parsed.getUTCFullYear() === year
      && parsed.getUTCMonth() === month - 1
      && parsed.getUTCDate() === day;
  }
  if (kind === 'iso_datetime') return !Number.isNaN(Date.parse(raw.replace(' ', 'T')));
  return true;
}

export function kindFormatExample(kind: WatermarkValueKind): string {
  return {
    yyyymmdd: 'YYYYMMDD · ví dụ 20260701',
    yyyymm: 'YYYYMM · ví dụ 202607',
    iso_date: 'YYYY-MM-DD · ví dụ 2026-07-01',
    iso_datetime: 'YYYY-MM-DD HH:mm:ss',
    integer: 'Số nguyên tăng dần · ví dụ 8705469',
    number: 'Số tăng dần',
    date_key: 'Chưa xác định định dạng kỳ',
    unknown: 'Chưa xác định',
  }[kind];
}
