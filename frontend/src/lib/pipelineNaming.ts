/**
 * Pipeline naming convention: `NGUỒN_TẦNSUẤT_KIỂU[_CHỦĐỀ]`.
 *
 * Fixed components in a fixed order (Microsoft CAF), source system first (dbt
 * staging models), so a name sorts next to its siblings and reads the same
 * way across the list. The wizard only suggests — the operator may keep any
 * name, the topic part is theirs to add.
 */

export type CadenceCode = 'HOURLY' | 'DAILY' | 'WEEKLY' | 'MONTHLY';

/** Cadence of a plain cron; null for anything that isn't one. */
export function cadenceCode(
  scheduleType: string,
  cronExpression: string | null | undefined,
): CadenceCode | null {
  if (scheduleType !== 'cron' || !cronExpression) return null;
  const [minute, hour, dom, , dow] = cronExpression.trim().split(/\s+/);
  if (dom && dom !== '*' && dom !== '?') return 'MONTHLY';
  if (dow && dow !== '*' && dow !== '?') return 'WEEKLY';
  if (hour === '*' || hour?.startsWith('*/')) return 'HOURLY';
  if (minute?.startsWith('*/')) return 'HOURLY';
  return 'DAILY';
}

/** "TTS cũ" → "TTS_CU": the connection name as a name component. */
export function nameComponent(value: string): string {
  return value
    .normalize('NFD')
    .replace(/[̀-ͯ]/g, '')
    .replace(/đ/g, 'd')
    .replace(/Đ/g, 'D')
    .toUpperCase()
    .replace(/[^A-Z0-9]+/g, '_')
    .replace(/^_+|_+$/g, '');
}

const MODE_CODE: Record<string, string> = {
  full_load: 'FULLLOAD',
  incremental: 'INCREMENTAL',
};

/**
 * Suggested name for a new pipeline. A manually run pipeline takes `T0` in
 * the cadence slot (the one-off loads already named that way); a chained one
 * has no cadence of its own and leaves the slot out.
 */
export function suggestPipelineName({
  sourceName,
  scheduleType,
  cronExpression,
  syncMode,
}: {
  sourceName: string;
  scheduleType: string;
  cronExpression: string | null | undefined;
  syncMode: string;
}): string {
  const cadence =
    cadenceCode(scheduleType, cronExpression) ?? (scheduleType === 'manual' ? 'T0' : null);
  return [nameComponent(sourceName), cadence, MODE_CODE[syncMode] ?? null]
    .filter(Boolean)
    .join('_');
}
