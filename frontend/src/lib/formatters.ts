/**
 * Locale-aware formatters — read i18n.language for VN/EN.
 * Use these everywhere instead of ad-hoc toLocaleString() so date/number
 * format stays consistent and switches when the user toggles language.
 */
import i18n from '@/i18n';

function bcp47(): string {
  return i18n.language === 'vi' ? 'vi-VN' : 'en-US';
}

/**
 * V3 v1.1 — app-level timezone. Mirrors backend `APP_TIMEZONE` setting
 * (default Asia/Ho_Chi_Minh). Schedule dialog renders this as a footnote
 * so operators know which TZ their cron expression is evaluated in.
 * Override at build time with VITE_APP_TIMEZONE.
 */
export const APP_TIMEZONE: string =
  (import.meta.env.VITE_APP_TIMEZONE as string | undefined) ?? 'Asia/Ho_Chi_Minh';

/** Resolve an app-calendar boundary independently of the browser timezone.
 * Calculate the next calendar day before applying zone offsets (DST days may
 * have 23/25 hours). Reject impossible dates instead of silently normalizing.
 */
export function appDateBoundary(value: string, nextDay = false, zone = APP_TIMEZONE): string | undefined {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(value)) return undefined;
  const calendar = new Date(`${value}T00:00:00Z`);
  if (!Number.isFinite(calendar.getTime()) || calendar.toISOString().slice(0, 10) !== value) return undefined;
  if (nextDay) calendar.setUTCDate(calendar.getUTCDate() + 1);
  const target = calendar.getTime();
  const fmt = new Intl.DateTimeFormat('en-GB', { timeZone: zone, year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23' });
  let instant = target;
  for (let i = 0; i < 5; i++) {
    const parts = Object.fromEntries(fmt.formatToParts(new Date(instant)).map(p => [p.type, p.value]));
    const wall = Date.UTC(Number(parts.year), Number(parts.month) - 1, Number(parts.day), Number(parts.hour), Number(parts.minute), Number(parts.second));
    if (wall === target) return new Date(instant).toISOString();
    instant += target - wall;
  }
  return undefined;
}

/** Format a number with locale grouping. Returns "—" for null/undefined. */
export function formatNumber(
  n: number | null | undefined,
  options?: Intl.NumberFormatOptions,
): string {
  if (n === null || n === undefined || Number.isNaN(n)) return '—';
  return n.toLocaleString(bcp47(), options);
}

/** Compact format e.g. 1.2K, 3.4M — for KPI cards.
 *  [2026-05-31] Dùng hậu tố K/M/B PHỔ QUÁT thay `notation:'compact'` — locale
 *  vi sinh "100,2 N" / "1,5 Tr" rất khó đọc (N=nghìn, Tr=triệu). K/M/B ai cũng
 *  hiểu; phần số vẫn theo locale (dấu phẩy thập phân vi). */
export function formatCompact(n: number | null | undefined): string {
  if (n === null || n === undefined || Number.isNaN(n)) return '—';
  const abs = Math.abs(n);
  const fmt = (v: number, suffix: string) =>
    v.toLocaleString(bcp47(), { maximumFractionDigits: 1 }) + suffix;
  if (abs >= 1e9) return fmt(n / 1e9, 'B');
  if (abs >= 1e6) return fmt(n / 1e6, 'M');
  if (abs >= 1e3) return fmt(n / 1e3, 'K');
  return n.toLocaleString(bcp47());
}

/** Format a percent (0..1 or 0..100 depending on `fromFraction`). */
export function formatPercent(
  n: number | null | undefined,
  opts: { fromFraction?: boolean; digits?: number } = {},
): string {
  if (n === null || n === undefined || Number.isNaN(n)) return '—';
  const v = opts.fromFraction ? n : n / 100;
  return v.toLocaleString(bcp47(), {
    style: 'percent',
    minimumFractionDigits: opts.digits ?? 0,
    maximumFractionDigits: opts.digits ?? 1,
  });
}

/** Format a Date / ISO string / epoch number as `dd/MM/yyyy` (vi) or `MM/dd/yyyy` (en). */
export function formatDate(
  d: Date | string | number | null | undefined,
  options?: Intl.DateTimeFormatOptions,
): string {
  if (d === null || d === undefined || d === '') return '—';
  const date = d instanceof Date ? d : new Date(d);
  if (Number.isNaN(date.getTime())) return '—';
  return date.toLocaleDateString(
    bcp47(),
    options ?? { year: 'numeric', month: '2-digit', day: '2-digit' },
  );
}

/** Format a Date as `dd/MM/yyyy HH:mm` style — locale aware. */
export function formatDateTime(
  d: Date | string | number | null | undefined,
  options?: Intl.DateTimeFormatOptions,
): string {
  if (d === null || d === undefined || d === '') return '—';
  const date = d instanceof Date ? d : new Date(d);
  if (Number.isNaN(date.getTime())) return '—';
  return date.toLocaleString(
    bcp47(),
    options ?? {
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
    },
  );
}

/** Operational timestamps use the same timezone as pipeline schedules. */
export function formatAppDateTime(d: Date | string | number | null | undefined): string {
  return formatDateTime(d, {
    timeZone: APP_TIMEZONE,
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
  });
}

/** Clock time (HH:MM:SS) in the app timezone, not the browser's. */
export function formatAppTime(d: Date | string | number | null | undefined): string {
  return formatDateTime(d, {
    timeZone: APP_TIMEZONE,
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
  });
}

/** Relative time: "5 minutes ago" / "5 phút trước". */
export function formatRelative(d: Date | string | number | null | undefined): string {
  if (d === null || d === undefined || d === '') return '—';
  const date = d instanceof Date ? d : new Date(d);
  if (Number.isNaN(date.getTime())) return '—';
  const rtf = new Intl.RelativeTimeFormat(bcp47(), { numeric: 'auto' });
  const diffSec = Math.round((date.getTime() - Date.now()) / 1000);
  const abs = Math.abs(diffSec);
  if (abs < 60) return rtf.format(diffSec, 'second');
  if (abs < 3600) return rtf.format(Math.round(diffSec / 60), 'minute');
  if (abs < 86_400) return rtf.format(Math.round(diffSec / 3600), 'hour');
  if (abs < 2_592_000) return rtf.format(Math.round(diffSec / 86_400), 'day');
  if (abs < 31_536_000) return rtf.format(Math.round(diffSec / 2_592_000), 'month');
  return rtf.format(Math.round(diffSec / 31_536_000), 'year');
}

/** Format byte size — 1.5 MB, 12.3 GB. */
export function formatBytes(n: number | null | undefined, digits = 1): string {
  if (n === null || n === undefined || Number.isNaN(n)) return '—';
  if (n === 0) return '0 B';
  const units = ['B', 'KB', 'MB', 'GB', 'TB', 'PB'];
  const i = Math.min(Math.floor(Math.log(Math.abs(n)) / Math.log(1024)), units.length - 1);
  const v = n / Math.pow(1024, i);
  return `${v.toLocaleString(bcp47(), { maximumFractionDigits: digits })} ${units[i]}`;
}

/** Format duration in ms as "1.2s", "3m 45s", "1h 23m". */
export function formatDuration(ms: number | null | undefined): string {
  if (ms === null || ms === undefined || Number.isNaN(ms)) return '—';
  if (ms < 1000) return `${ms}ms`;
  const s = Math.floor(ms / 1000);
  if (s < 60) return `${(ms / 1000).toLocaleString(bcp47(), { maximumFractionDigits: 1 })}s`;
  const m = Math.floor(s / 60);
  if (m < 60) return `${m}m ${s % 60}s`;
  const h = Math.floor(m / 60);
  return `${h}h ${m % 60}m`;
}
