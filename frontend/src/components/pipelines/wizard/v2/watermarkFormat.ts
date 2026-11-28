/**
 * The shape a watermark column's values are written in, stated with its basis.
 *
 * A column holds exactly one shape, so the wizard states it instead of asking:
 * a DATE type settles it; so do the values (optimizer statistics the crawler
 * cached, or a probe); so does a declared width (NUMBER(6) cannot hold
 * YYYYMMDD); and, weakest, the name (DAY_KEY). Only a period name with no other
 * evidence (KY_CUOC) is left open. The override lists only shapes the column
 * could still hold.
 */
import { useProbeWatermark } from '@/hooks/usePipelines';
import type { ProbeWatermarkResult, WatermarkValueKind } from '@/types/pipeline';

import {
  dataTypeFamily,
  fixedPointExpression,
  fixedPointLiteral,
  inferEncodedDateNameKind,
  inferKindFromExpression,
  isLiteralValid,
  parseRelativeSlice,
  relativeSliceExpression,
  sliceUnitFor,
} from './watermarkSemantics';

export type FormatBasis = 'type' | 'width' | 'data' | 'name' | 'operator';

export interface ResolvedFormat {
  kind: WatermarkValueKind;
  /** Why the wizard holds this shape; null while it is still open. */
  basis: FormatBasis | null;
  /** Shapes the column could hold, offered by "Không đúng?". */
  choices: WatermarkValueKind[];
  /** Shape the source's values show, when that differs from `kind`. */
  dataKind: WatermarkValueKind | null;
}

export const DATE_KINDS: WatermarkValueKind[] = ['yyyymmdd', 'yyyymm', 'iso_date', 'iso_datetime'];

const MIN_WIDTH: Partial<Record<WatermarkValueKind, number>> = {
  yyyymm: 6,
  yyyymmdd: 8,
  iso_date: 10,
  iso_datetime: 16,
};

/** NUMBER(8,0) → 8, VARCHAR2(10) → 10, NUMBER → null. */
export function declaredWidth(dataType: string | null | undefined): number | null {
  const m = /\(\s*(\d+)/.exec(dataType || '');
  return m ? Number(m[1]) : null;
}

function plausibleDateKinds(dataType: string | null | undefined): WatermarkValueKind[] {
  const family = dataTypeFamily(dataType);
  const base: WatermarkValueKind[] = family === 'integer' || family === 'number'
    ? ['yyyymmdd', 'yyyymm']
    : ['iso_datetime', 'iso_date', 'yyyymmdd', 'yyyymm'];
  const width = declaredWidth(dataType);
  return width == null ? base : base.filter((k) => width >= (MIN_WIDTH[k] ?? 0));
}

export function notDateKind(dataType: string | null | undefined): WatermarkValueKind {
  return dataTypeFamily(dataType) === 'number' ? 'number' : 'integer';
}

function kindFromEvidence(
  evidence: ProbeWatermarkResult | null | undefined,
  dataType: string | null | undefined,
): WatermarkValueKind | null {
  if (!evidence?.ok || !evidence.encoding) return null;
  if ((DATE_KINDS as string[]).includes(evidence.encoding)) return evidence.encoding as WatermarkValueKind;
  const family = dataTypeFamily(dataType);
  if (evidence.encoding === 'integer' && (family === 'integer' || family === 'number')) {
    return notDateKind(dataType);
  }
  return null;
}

const OPEN_KINDS: WatermarkValueKind[] = ['date_key', 'unknown'];

export function resolveWatermarkFormat(input: {
  column: string | null | undefined;
  dataType: string | null | undefined;
  sourceDbType?: string | null;
  /** What the table row holds now. */
  storedKind: WatermarkValueKind | null | undefined;
  /** What picking the column set automatically (API / metadata). */
  autoKind: WatermarkValueKind | null | undefined;
  evidence: ProbeWatermarkResult | null | undefined;
}): ResolvedFormat {
  const { column, dataType, storedKind, autoKind, evidence } = input;
  const family = dataTypeFamily(dataType);
  if (family === 'date' || family === 'datetime') {
    // Oracle DATE carries a time of day.
    const kind: WatermarkValueKind = family === 'datetime' || input.sourceDbType?.toLowerCase() === 'oracle'
      ? 'iso_datetime'
      : 'iso_date';
    return { kind, basis: 'type', choices: [kind], dataKind: null };
  }
  const offRamp = notDateKind(dataType);
  const plausible = plausibleDateKinds(dataType);
  const everything = [...plausible, offRamp];
  // Once a shape is settled the only other answer is "not a date at all":
  // a DAY_KEY is never offered YYYYMM.
  const settled = (kind: WatermarkValueKind) => (kind === offRamp ? everything : [kind, offRamp]);
  const dataKind = kindFromEvidence(evidence, dataType);

  const inferred = ((): ResolvedFormat => {
    if (dataKind) return { kind: dataKind, basis: 'data', choices: settled(dataKind), dataKind };
    const nameKind = inferEncodedDateNameKind(column);
    const nameSaysDate = nameKind !== null || (autoKind != null && DATE_KINDS.includes(autoKind));
    if (nameSaysDate && plausible.length === 1) {
      return { kind: plausible[0], basis: 'width', choices: settled(plausible[0]), dataKind: null };
    }
    const named = nameKind && plausible.includes(nameKind)
      ? nameKind
      : autoKind && plausible.includes(autoKind) ? autoKind : null;
    if (named) return { kind: named, basis: 'name', choices: settled(named), dataKind: null };
    if (autoKind && !OPEN_KINDS.includes(autoKind)) {
      return { kind: autoKind, basis: 'type', choices: everything, dataKind: null };
    }
    return { kind: 'date_key', basis: null, choices: everything, dataKind: null };
  })();

  // Written through automatically, the inferred shape is not the operator's.
  const operatorChose = !!storedKind
    && !OPEN_KINDS.includes(storedKind)
    && storedKind !== autoKind
    && storedKind !== inferred.kind;
  if (operatorChose) {
    return {
      kind: storedKind,
      basis: 'operator',
      choices: inferred.choices.includes(storedKind) ? inferred.choices : [...inferred.choices, storedKind],
      dataKind,
    };
  }
  if (inferred.basis === null) return { ...inferred, kind: storedKind ?? autoKind ?? 'date_key' };
  return inferred;
}

/** Cached statistics when they settle the shape; the source probe otherwise. */
export function useWatermarkEvidence(args: {
  connectionId?: string | null;
  sourceSchema?: string | null;
  sourceTable?: string | null;
  column?: string | null;
  cachedProfile?: ProbeWatermarkResult | null;
  probeWorthwhile: boolean;
}) {
  const cached = args.cachedProfile?.ok && args.cachedProfile.encoding
    && args.cachedProfile.encoding !== 'text'
    ? args.cachedProfile
    : null;
  const query = useProbeWatermark(
    args.connectionId, args.sourceSchema, args.sourceTable, args.column,
    { enabled: args.probeWorthwhile && !cached },
  );
  const probed = query.data?.ok ? query.data : null;
  return {
    evidence: cached ?? probed,
    probing: !cached && query.isFetching,
    probeFailed: !cached && !query.isFetching && (query.isError || query.data?.ok === false),
    retry: () => { void query.refetch(); },
  };
}

function datePartsOf(literal: string): [string, string, string] | null {
  let m = /^(\d{4})(\d{2})(\d{2})$/.exec(literal);
  if (m) return [m[1], m[2], m[3]];
  m = /^(\d{4})(\d{2})$/.exec(literal);
  if (m) return [m[1], m[2], '01'];
  m = /^(\d{4})-(\d{2})-(\d{2})/.exec(literal);
  return m ? [m[1], m[2], m[3]] : null;
}

/** A typed start value rewritten for another shape: 20240115 → 202401 → 2024-01-01. */
export function convertLiteralToKind(value: string, next: WatermarkValueKind): string | null {
  const v = value.trim();
  if (isLiteralValid(v, next)) return v;
  const parts = datePartsOf(v);
  if (!parts) return null;
  const [y, m, d] = parts;
  const out = {
    yyyymmdd: `${y}${m}${d}`,
    yyyymm: `${y}${m}`,
    iso_date: `${y}-${m}-${d}`,
    iso_datetime: `${y}-${m}-${d} 00:00:00`,
  }[next as 'yyyymmdd'];
  return out && isLiteralValid(out, next) ? out : null;
}

/** Keep the operator's start value meaningful when the shape changes under it. */
export function adaptInitialToKind(
  value: string | null | undefined,
  next: WatermarkValueKind,
  grain?: 'day' | 'month' | null,
): string | null {
  const v = (value || '').trim();
  if (!v) return null;
  if (!v.includes('{{') && !v.includes('{%')) return convertLiteralToKind(v, next);
  // A fixed "= value" is a literal in disguise: convert it like one.
  const fixed = fixedPointLiteral(v);
  if (fixed !== null) {
    const converted = fixed ? convertLiteralToKind(fixed, next) : null;
    return converted ? fixedPointExpression(converted) : null;
  }
  // A run-relative slice keeps its numbers (T-2, 7 ngày) in the new shape; a
  // shape that cannot hold them starts from T-1 / M-1 rather than dropping to
  // "load everything, then follow the cursor".
  const slice = parseRelativeSlice(v);
  if (slice) {
    const kept = relativeSliceExpression(slice, next);
    if (kept) return kept;
    const unit = sliceUnitFor(next, grain);
    return unit ? relativeSliceExpression({ unit, lag: 1, count: 1 }, next) : null;
  }
  // Any other generated value survives only when it already renders in the new shape.
  return inferKindFromExpression(v) === next ? v : null;
}
