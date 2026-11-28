import { cn } from '@/lib/utils';

interface Props {
  /** 0–100 */
  pct: number | null | undefined;
  warnAt?: number;
  errorAt?: number;
  label?: string;
  /** Hiển thị giá trị bên phải (mặc định "{pct}%") */
  valueText?: string;
  className?: string;
}

/**
 * Thanh đo phần trăm gọn cho System Health (disk/cpu/mem per-node).
 * Màu: < warn = xanh, ≥ warn = vàng, ≥ error = đỏ.
 */
export default function MeterBar({
  pct,
  warnAt = 70,
  errorAt = 90,
  label,
  valueText,
  className,
}: Props) {
  const v = pct == null ? null : Math.max(0, Math.min(100, pct));
  const color =
    v == null
      ? 'bg-muted'
      : v >= errorAt
        ? 'bg-red-500'
        : v >= warnAt
          ? 'bg-amber-500'
          : 'bg-emerald-500';

  return (
    <div className={cn('space-y-1', className)}>
      {(label || valueText || v != null) && (
        <div className="flex items-center justify-between text-[11px] text-muted-foreground">
          <span>{label}</span>
          <span className="tabular-nums font-medium text-foreground">
            {valueText ?? (v != null ? `${v.toFixed(0)}%` : '—')}
          </span>
        </div>
      )}
      <div className="h-1.5 w-full rounded-full bg-muted overflow-hidden">
        <div
          className={cn('h-full rounded-full transition-all', color)}
          style={{ width: `${v ?? 0}%` }}
        />
      </div>
    </div>
  );
}
