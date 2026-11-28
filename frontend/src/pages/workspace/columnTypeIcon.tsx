// S4 — Column type icon mapping (Snowsight style).
// Snowsight có icon riêng cho từng type: # cho numeric, T cho text, 📅 cho
// date/time, ✓ cho boolean, {} cho JSON.
import { Calendar, Check, Hash, Type, Braces, DollarSign } from 'lucide-react';

export type ColumnTypeCategory = 'number' | 'text' | 'date' | 'bool' | 'json' | 'unknown';

export function categorizeColType(type: string | undefined | null): ColumnTypeCategory {
  if (!type) return 'unknown';
  const t = type.toLowerCase();
  if (/bool/.test(t)) return 'bool';
  if (/json|object|map|array|struct/.test(t)) return 'json';
  if (/date|time|timestamp/.test(t)) return 'date';
  if (/int|float|double|decimal|numeric|number|bigint|real|money|currency/.test(t)) return 'number';
  if (/char|text|string|varchar/.test(t)) return 'text';
  return 'unknown';
}

/** Trả về icon component + className (color hint) cho 1 column type. */
export function ColumnTypeIcon({
  type,
  className = 'h-3 w-3 shrink-0',
}: {
  type: string | undefined | null;
  className?: string;
}) {
  const cat = categorizeColType(type);
  // Money/currency: heuristic — nếu tên cột có "amount/price/cost" trong header,
  // có thể override sau ở caller. Default: số → Hash.
  switch (cat) {
    case 'number':
      return <Hash className={className + ' text-sky-600 dark:text-sky-400'} />;
    case 'text':
      return <Type className={className + ' text-slate-500 dark:text-slate-400'} />;
    case 'date':
      return <Calendar className={className + ' text-amber-600 dark:text-amber-400'} />;
    case 'bool':
      return <Check className={className + ' text-emerald-600 dark:text-emerald-400'} />;
    case 'json':
      return <Braces className={className + ' text-violet-600 dark:text-violet-400'} />;
    default:
      return <Type className={className + ' opacity-40'} />;
  }
}

/** Heuristic icon dựa cả vào tên cột (cho money/currency). */
export function ColumnTypeIconSmart({
  type,
  name,
  className,
}: {
  type: string | undefined | null;
  name: string;
  className?: string;
}) {
  if (/amount|price|cost|fee|revenue|total|paid|spent/i.test(name)) {
    return (
      <DollarSign
        className={(className ?? 'h-3 w-3 shrink-0') + ' text-emerald-600 dark:text-emerald-400'}
      />
    );
  }
  return <ColumnTypeIcon type={type} className={className} />;
}
