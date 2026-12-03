import type { PipelineTable } from '@/types/pipeline';
import type { TableRequest } from './types';

export type Split = NonNullable<TableRequest['partition_by']>;

/** A table that loads a slice of the run date each run (`{{ … }}` start). */
export const isSliced = (table: Pick<PipelineTable, 'watermark_initial'>) =>
  /\{\{|\{%/.test(table.watermark_initial ?? '');

/** The ways a reload of this table may be cut into parts; the first is the default. */
export function splits(table: PipelineTable): Split[] {
  const kind = table.watermark_value_kind ?? '';
  return [
    ...(isSliced(table) ? (['slice'] as const) : []),
    'range',
    ...(['yyyymmdd', 'iso_date', 'iso_datetime'].includes(kind) ? (['day'] as const) : []),
    ...(kind === 'yyyymm' ? (['month'] as const) : []),
    ...(kind === 'integer' ? (['value'] as const) : []),
  ];
}

/** The watermark value of a calendar date (`YYYY-MM-DD`) for this table's
 *  format, or null when the column does not hold dates — those tables take
 *  a value typed by hand. A bare date is a whole day for datetime columns. */
export function dateToWatermark(kind: string | null | undefined, isoDate: string): string | null {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(isoDate)) return null;
  switch (kind) {
    case 'yyyymmdd':
      return isoDate.replace(/-/g, '');
    case 'iso_date':
    case 'iso_datetime':
      return isoDate;
    case 'yyyymm':
      return isoDate.slice(0, 7).replace('-', '');
    default:
      return null;
  }
}

export const takesDates = (table: Pick<PipelineTable, 'watermark_value_kind'>) =>
  dateToWatermark(table.watermark_value_kind, '2000-01-01') !== null;

export const formatRange = (from: string, to: string) => (from === to ? from : `${from} → ${to}`);

/** `YYYY-MM-DD` → `DD/MM/YYYY` for names and labels. */
export const displayDate = (isoDate: string) =>
  /^\d{4}-\d{2}-\d{2}$/.test(isoDate) ? isoDate.split('-').reverse().join('/') : isoDate;
