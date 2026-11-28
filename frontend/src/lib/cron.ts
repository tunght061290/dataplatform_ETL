// [Module4 P0-5 / 2026-05-19] Cron validator + human-readable description.
//
// Wraps `cronstrue` cho preview tiếng người (vi-VN). Validate qua cronstrue's
// strict mode — tự reject syntax sai trước khi gửi xuống BE (tránh 422 generic).
// 5/6/7 fields supported (Quartz format Dagster dùng = 6 fields có giây).

import cronstrue from 'cronstrue';
import 'cronstrue/locales/vi';
import i18next from 'i18next';

export interface CronCheck {
  valid: boolean;
  description?: string;
  /** Vietnamese error string for UI; undefined when valid. */
  error?: string;
}

/**
 * Validate cron expression + return human-readable Vietnamese description.
 *
 * `cronstrue.toString()` throws on syntactic garbage — we catch and surface
 * a localized error. Empty string is treated as invalid (caller should already
 * have stripped optional `schedule_type='cron'` paths before calling).
 */
export function checkCron(expression: string | null | undefined): CronCheck {
  const cron = (expression ?? '').trim();
  if (!cron) {
    return { valid: false, error: i18next.t('common.cronEmpty', 'Cron rỗng') };
  }
  try {
    const description = cronstrue.toString(cron, {
      locale: 'vi',
      throwExceptionOnParseError: true,
      use24HourTimeFormat: true,
    });
    return { valid: true, description };
  } catch (e) {
    const msg = e instanceof Error ? e.message : String(e);
    return { valid: false, error: msg };
  }
}
