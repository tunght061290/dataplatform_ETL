import { useMemo, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import api from '@/lib/api';
import { useTranslation } from 'react-i18next';
import { CheckCircle2, ChevronDown, XCircle } from 'lucide-react';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { cn } from '@/lib/utils';
import { checkCron } from '@/lib/cron';
import { APP_TIMEZONE } from '@/lib/formatters';
import type { ScheduleType } from '@/types/pipeline';

// The backend persists manual/cron for compatibility with Dagster. The UI
// separates simple cadence/calendar controls from raw Cron: operators
// configure common cases in plain language and this component generates the
// five-field expression behind the scenes.

export interface ScheduleValue {
  schedule_type: ScheduleType;
  cron_expression: string | null;
  depends_on_pipeline_id?: string | null;
}

export const defaultSchedule = (): ScheduleValue => ({
  schedule_type: 'manual',
  cron_expression: null,
});

type QuickPresetId = 'manual' | 'every30m' | 'hourly' | 'daily' | 'custom' | 'event';
type CustomMode = 'interval' | 'daily' | 'weekly' | 'monthly' | 'advanced';
type IntervalUnit = 'minute' | 'hour';
type MonthlyCadence = 'fixed' | 'repeat';

interface HourWindow {
  start: number;
  end: number;
}

// Cron's own token for the last day of the month. Both parsers this app uses
// accept it, and it is the only way to say "month end" without picking a
// number that is wrong in February.
const LAST_DAY = 'L';

const QUICK_PRESETS: {
  id: QuickPresetId;
  cron: string | null;
  type: ScheduleType;
}[] = [
  { id: 'manual', cron: null, type: 'manual' },
  { id: 'every30m', cron: '*/30 * * * *', type: 'cron' },
  { id: 'hourly', cron: '0 * * * *', type: 'cron' },
  { id: 'daily', cron: '0 2 * * *', type: 'cron' },
  { id: 'custom', cron: null, type: 'cron' },
  { id: 'event', cron: null, type: 'event' },
];

const INTERVAL_MINUTES = [5, 10, 15, 20, 30];
const INTERVAL_HOURS = [1, 2, 3, 4, 6, 8, 12];
const MINUTE_OPTIONS = [0, 5, 10, 15, 20, 30, 45];
const HOUR_OPTIONS = Array.from({ length: 24 }, (_, i) => i);

interface ParsedSchedule {
  mode: CustomMode;
  minute: number;
  hour: number;
  intervalUnit: IntervalUnit;
  intervalMinutes: number;
  intervalHours: number;
  hourWindow: HourWindow | null;
  weekday: number;
  /** Day-of-month tokens: numbers as strings, plus `L` for the month end. */
  monthDays: string[];
  monthlyCadence: MonthlyCadence;
}

function safeNumber(value: string, fallback: number): number {
  const parsed = Number(value);
  return Number.isInteger(parsed) ? parsed : fallback;
}

/** Numbers ascending with the month end last, so the cron reads in order. */
function sortMonthDays(days: string[]): string[] {
  const unique = Array.from(new Set(days));
  const numbers = unique
    .filter((day) => day !== LAST_DAY)
    .map(Number)
    .filter((day) => Number.isInteger(day) && day >= 1 && day <= 31)
    .sort((a, b) => a - b)
    .map(String);
  return unique.includes(LAST_DAY) ? [...numbers, LAST_DAY] : numbers;
}

/** Expand a day-of-month token like `1-10,15,L` into sorted individual days. */
function parseMonthDaysToken(token: string): string[] | null {
  const parts = token.split(',').map((item) => item.trim()).filter(Boolean);
  if (!parts.length) return null;
  const out: string[] = [];
  for (const part of parts) {
    if (part.toUpperCase() === LAST_DAY) {
      out.push(LAST_DAY);
      continue;
    }
    const range = part.match(/^(\d{1,2})-(\d{1,2})$/);
    if (range) {
      const start = Number(range[1]);
      const end = Number(range[2]);
      if (!Number.isInteger(start) || !Number.isInteger(end) || start < 1 || end > 31 || start > end) {
        return null;
      }
      for (let d = start; d <= end; d += 1) {
        out.push(String(d));
      }
      continue;
    }
    if (/^\d{1,2}$/.test(part)) {
      const d = Number(part);
      if (d < 1 || d > 31) return null;
      out.push(String(d));
      continue;
    }
    return null;
  }
  const sorted = sortMonthDays(out);
  return sorted.length ? sorted : null;
}

/** Compact runs of >= 3 consecutive days into `a-b` so cron & labels stay readable. */
function compactMonthDays(days: string[], rangeSep: string, lastDayText: string): string {
  const sorted = sortMonthDays(days);
  const nums = sorted.filter((d) => d !== LAST_DAY).map(Number);
  const tokens: string[] = [];
  let i = 0;
  while (i < nums.length) {
    let j = i;
    while (j + 1 < nums.length && nums[j + 1] === nums[j] + 1) {
      j += 1;
    }
    if (j - i >= 2) {
      tokens.push(`${nums[i]}${rangeSep}${nums[j]}`);
    } else {
      for (let k = i; k <= j; k += 1) {
        tokens.push(String(nums[k]));
      }
    }
    i = j + 1;
  }
  if (sorted.includes(LAST_DAY)) {
    tokens.push(lastDayText);
  }
  return tokens.join(rangeSep === '-' ? ',' : ', ');
}

function buildIntervalTimeFields(
  unit: IntervalUnit,
  intervalValue: number,
  minuteOffset: number,
  hourWindow: HourWindow | null,
): { minField: string; hourField: string } {
  const validWindow =
    hourWindow && hourWindow.start >= 0 && hourWindow.end <= 23 && hourWindow.start <= hourWindow.end
      ? hourWindow
      : null;

  if (unit === 'minute') {
    const minField = `*/${intervalValue}`;
    const hourField = validWindow ? `${validWindow.start}-${validWindow.end}` : '*';
    return { minField, hourField };
  }

  const minField = String(minuteOffset);
  let hourField: string;
  if (validWindow) {
    hourField =
      intervalValue === 1
        ? `${validWindow.start}-${validWindow.end}`
        : `${validWindow.start}-${validWindow.end}/${intervalValue}`;
  } else {
    hourField = intervalValue === 1 ? '*' : `*/${intervalValue}`;
  }
  return { minField, hourField };
}

function intervalCron(
  unit: IntervalUnit,
  intervalValue: number,
  minuteOffset: number,
  hourWindow: HourWindow | null,
): string {
  const { minField, hourField } = buildIntervalTimeFields(
    unit,
    intervalValue,
    minuteOffset,
    hourWindow,
  );
  return `${minField} ${hourField} * * *`;
}

function monthlyCron(
  days: string[],
  cadence: MonthlyCadence,
  opts: {
    hour: number;
    minute: number;
    intervalUnit: IntervalUnit;
    intervalMinutes: number;
    intervalHours: number;
    hourWindow: HourWindow | null;
  },
): string {
  const domField = compactMonthDays(days.length ? days : ['1'], '-', LAST_DAY) || '1';
  if (cadence === 'repeat') {
    const intervalValue =
      opts.intervalUnit === 'minute' ? opts.intervalMinutes : opts.intervalHours;
    const { minField, hourField } = buildIntervalTimeFields(
      opts.intervalUnit,
      intervalValue,
      opts.minute,
      opts.hourWindow,
    );
    return `${minField} ${hourField} ${domField} * *`;
  }
  return `${opts.minute} ${opts.hour} ${domField} * *`;
}

interface ParsedRepeatFields {
  unit: IntervalUnit;
  intervalMinutes: number;
  intervalHours: number;
  minute: number;
  hourWindow: HourWindow | null;
}

function parseRepeatFields(minField: string, hourField: string): ParsedRepeatFields | null {
  // Minute-based repeat: `*/N` with `*` or `H1-H2`
  const minMatch = minField.match(/^\*\/(\d{1,2})$/);
  if (minMatch) {
    const step = safeNumber(minMatch[1], 0);
    if (!INTERVAL_MINUTES.includes(step)) return null;
    if (hourField === '*') {
      return { unit: 'minute', intervalMinutes: step, intervalHours: 1, minute: 0, hourWindow: null };
    }
    const win = hourField.match(/^(\d{1,2})-(\d{1,2})$/);
    if (win) {
      const start = safeNumber(win[1], -1);
      const end = safeNumber(win[2], -1);
      if (start >= 0 && end <= 23 && start <= end) {
        return {
          unit: 'minute',
          intervalMinutes: step,
          intervalHours: 1,
          minute: 0,
          hourWindow: { start, end },
        };
      }
    }
    return null;
  }

  // Hour-based repeat: `M` with `*`, `*/N`, `H1-H2`, or `H1-H2/N`
  if (!/^\d{1,2}$/.test(minField)) return null;
  const minute = safeNumber(minField, -1);
  if (minute < 0 || minute > 59) return null;

  const plainHour = hourField.match(/^(?:\*|\*\/(\d{1,2}))$/);
  if (plainHour) {
    const intervalHours = plainHour[1] ? safeNumber(plainHour[1], 1) : 1;
    if (!INTERVAL_HOURS.includes(intervalHours)) return null;
    return { unit: 'hour', intervalMinutes: 30, intervalHours, minute, hourWindow: null };
  }

  const winHour = hourField.match(/^(\d{1,2})-(\d{1,2})(?:\/(\d{1,2}))?$/);
  if (winHour) {
    const start = safeNumber(winHour[1], -1);
    const end = safeNumber(winHour[2], -1);
    const intervalHours = winHour[3] ? safeNumber(winHour[3], 1) : 1;
    if (start >= 0 && end <= 23 && start <= end && INTERVAL_HOURS.includes(intervalHours)) {
      return {
        unit: 'hour',
        intervalMinutes: 30,
        intervalHours,
        minute,
        hourWindow: { start, end },
      };
    }
  }

  return null;
}

function parseSchedule(expression: string | null | undefined): ParsedSchedule {
  const cron = (expression ?? '').trim();
  const parts = cron.split(/\s+/);

  if (parts.length === 5) {
    const [minField, hourField, domField, monthField, dowField] = parts;

    if (domField === '*' && monthField === '*' && dowField === '*') {
      // Fixed daily time (`M H * * *`)
      if (/^\d{1,2}$/.test(minField) && /^\d{1,2}$/.test(hourField)) {
        const minute = safeNumber(minField, 0);
        const hour = safeNumber(hourField, 2);
        if (minute >= 0 && minute <= 59 && hour >= 0 && hour <= 23) {
          return {
            mode: 'daily',
            minute,
            hour,
            intervalUnit: 'hour',
            intervalMinutes: 30,
            intervalHours: 3,
            hourWindow: null,
            weekday: 1,
            monthDays: ['1'],
            monthlyCadence: 'fixed',
          };
        }
      }

      // Interval (`*/30 * * * *`, `0 */4 * * *`, `*/30 7-22 * * *`, `0 7-22 * * *`)
      const rep = parseRepeatFields(minField, hourField);
      if (rep) {
        return {
          mode: 'interval',
          minute: rep.minute,
          hour: 2,
          intervalUnit: rep.unit,
          intervalMinutes: rep.intervalMinutes,
          intervalHours: rep.intervalHours,
          hourWindow: rep.hourWindow,
          weekday: 1,
          monthDays: ['1'],
          monthlyCadence: 'fixed',
        };
      }
    }

    // Weekly (`M H * * DOW`)
    if (
      domField === '*' &&
      monthField === '*' &&
      /^[0-7]$/.test(dowField) &&
      /^\d{1,2}$/.test(minField) &&
      /^\d{1,2}$/.test(hourField)
    ) {
      const minute = safeNumber(minField, 0);
      const hour = safeNumber(hourField, 2);
      if (minute >= 0 && minute <= 59 && hour >= 0 && hour <= 23) {
        return {
          mode: 'weekly',
          minute,
          hour,
          intervalUnit: 'hour',
          intervalMinutes: 30,
          intervalHours: 3,
          hourWindow: null,
          weekday: safeNumber(dowField, 1) % 7,
          monthDays: ['1'],
          monthlyCadence: 'fixed',
        };
      }
    }

    // Monthly (`M H <days> * *` OR repeating `<min> <hour> <days> * *`)
    if (domField !== '*' && monthField === '*' && dowField === '*') {
      const days = parseMonthDaysToken(domField);
      if (days) {
        if (/^\d{1,2}$/.test(minField) && /^\d{1,2}$/.test(hourField)) {
          const minute = safeNumber(minField, 0);
          const hour = safeNumber(hourField, 2);
          if (minute >= 0 && minute <= 59 && hour >= 0 && hour <= 23) {
            return {
              mode: 'monthly',
              minute,
              hour,
              intervalUnit: 'hour',
              intervalMinutes: 30,
              intervalHours: 1,
              hourWindow: null,
              weekday: 1,
              monthDays: days,
              monthlyCadence: 'fixed',
            };
          }
        }
        const rep = parseRepeatFields(minField, hourField);
        if (rep) {
          return {
            mode: 'monthly',
            minute: rep.minute,
            hour: 2,
            intervalUnit: rep.unit,
            intervalMinutes: rep.intervalMinutes,
            intervalHours: rep.intervalHours,
            hourWindow: rep.hourWindow,
            weekday: 1,
            monthDays: days,
            monthlyCadence: 'repeat',
          };
        }
      }
    }
  }

  return {
    mode: 'advanced',
    minute: 0,
    hour: 2,
    intervalUnit: 'hour',
    intervalMinutes: 30,
    intervalHours: 3,
    hourWindow: null,
    weekday: 1,
    monthDays: ['1'],
    monthlyCadence: 'fixed',
  };
}

function detectQuickPreset(value: ScheduleValue): QuickPresetId {
  if (value.schedule_type === 'manual') return 'manual';
  if (value.schedule_type === 'event') return 'event';
  const cron = (value.cron_expression ?? '').trim();
  if (cron === '*/30 * * * *') return 'every30m';
  if (cron === '0 * * * *') return 'hourly';
  if (cron === '0 2 * * *') return 'daily';
  return 'custom';
}

function pad2(value: number): string {
  return String(value).padStart(2, '0');
}

function timeValue(parsed: ParsedSchedule): string {
  return `${pad2(parsed.hour)}:${pad2(parsed.minute)}`;
}

function intervalSelectValue(unit: IntervalUnit, mins: number, hours: number): string {
  return unit === 'minute' ? `${mins}m` : String(hours);
}

function parseIntervalSelectValue(raw: string): { unit: IntervalUnit; value: number } {
  if (raw.endsWith('m')) {
    return { unit: 'minute', value: safeNumber(raw.slice(0, -1), 30) };
  }
  return { unit: 'hour', value: safeNumber(raw, 1) };
}

function explainCronField(field: string, kind: 'minute' | 'hour' | 'dom' | 'month' | 'dow', t: TranslationFn): string {
  const token = (field || '').trim();
  if (!token) return '—';
  if (token === '*') {
    return t(`pipelines.wizardV2.step5.cronFieldEvery.${kind}`, 'Mọi giá trị');
  }
  if (token.toUpperCase() === 'L' && kind === 'dom') {
    return t('pipelines.wizardV2.step5.monthlyLastDay', 'ngày cuối tháng');
  }
  const step = token.match(/^\*\/(\d+)$/);
  if (step) {
    return t(`pipelines.wizardV2.step5.cronFieldStep.${kind}`, 'Mỗi {{n}}', { n: step[1] });
  }
  const range = token.match(/^(\d+)-(\d+)$/);
  if (range) {
    return t('pipelines.wizardV2.step5.cronFieldRange', 'Từ {{from}} đến {{to}}', {
      from: range[1],
      to: range[2],
    });
  }
  const rangeStep = token.match(/^(\d+)-(\d+)\/(\d+)$/);
  if (rangeStep) {
    return t('pipelines.wizardV2.step5.cronFieldRangeStep', '{{from}}–{{to}}, mỗi {{step}}', {
      from: rangeStep[1],
      to: rangeStep[2],
      step: rangeStep[3],
    });
  }
  return token;
}

/**
 * A late-load threshold that matches the cadence, in minutes.
 *
 * The alert answers "the job did not finish on time", so the only threshold
 * that makes sense is derived from how often the job is supposed to run —
 * asking an operator to invent a number in minutes is what left every
 * pipeline here with no threshold at all. One full cycle plus the same again
 * as slack, which is how dbt phrases `warn_after` against a source's expected
 * cadence and how Fivetran sizes its default sync alert.
 *
 * Manual and event-driven pipelines have no cadence to measure against, so
 * they get no default; a late-load alert there would fire on nothing.
 */
export function defaultFreshnessMinutes(value: ScheduleValue): number | null {
  if (value.schedule_type !== 'cron') return null;
  const parsed = parseSchedule(value.cron_expression);
  if (parsed.mode === 'interval') {
    if (parsed.intervalUnit === 'minute') {
      return Math.max(parsed.intervalMinutes * 2, 60);
    }
    return Math.max(parsed.intervalHours * 2, 2) * 60;
  }
  if (parsed.mode === 'weekly') return 8 * 24 * 60;
  // A monthly job may run on several days, but the gap that matters is the
  // longest one — a full month, plus a day of slack.
  if (parsed.mode === 'monthly') return 32 * 24 * 60;
  // Daily, and any advanced expression we could not read: 26 hours leaves a
  // daily job two hours of slack before it is called late.
  return 26 * 60;
}

interface Props {
  value: ScheduleValue;
  excludePipelineId?: string;
  onChange: (v: ScheduleValue) => void;
  /** Restrict to cron schedules only (hides manual/event presets and pipeline retry note). */
  cronOnly?: boolean;
  /** Optional custom heading label above the quick presets. */
  label?: string;
}

type TranslationFn = ReturnType<typeof useTranslation>['t'];

function describeRepeatPart(
  unit: IntervalUnit,
  intervalMinutes: number,
  intervalHours: number,
  minute: number,
  hourWindow: HourWindow | null,
  t: TranslationFn,
): string {
  const windowSuffix = hourWindow
    ? t('pipelines.wizardV2.step5.scheduleDescription.hourWindowSuffix', ', trong khung {{from}}:00 – {{to}}:59', {
        from: pad2(hourWindow.start),
        to: pad2(hourWindow.end),
      })
    : '';
  if (unit === 'minute') {
    return `${t('pipelines.wizardV2.step5.scheduleDescription.everyMinutes', 'Mỗi {{minutes}} phút', {
      minutes: intervalMinutes,
    })}${windowSuffix}`;
  }
  if (intervalHours === 1) {
    return `${t('pipelines.wizardV2.step5.scheduleDescription.hourlyAt', 'Mỗi giờ, vào phút {{minute}}', {
      minute: pad2(minute),
    }).replace(/\.$/, '')}${windowSuffix}`;
  }
  return `${t('pipelines.wizardV2.step5.scheduleDescription.everyHours', 'Mỗi {{hours}} giờ, vào phút {{minute}}', {
    hours: intervalHours,
    minute: pad2(minute),
  }).replace(/\.$/, '')}${windowSuffix}`;
}

export function describeScheduleValue(
  value: ScheduleValue,
  t: TranslationFn,
): string {
  if (value.schedule_type === 'event') return t('batchOps.eventHelp');
  if (value.schedule_type === 'manual') {
    return t(
      'pipelines.wizardV2.step5.scheduleDescription.manual',
      'Chỉ chạy khi bạn bấm “Chạy ngay”.',
    );
  }
  const parsed = parseSchedule(value.cron_expression);
  if (parsed.mode === 'interval') {
    return `${describeRepeatPart(
      parsed.intervalUnit,
      parsed.intervalMinutes,
      parsed.intervalHours,
      parsed.minute,
      parsed.hourWindow,
      t,
    )}.`;
  }
  if (parsed.mode === 'daily') {
    return t(
      'pipelines.wizardV2.step5.scheduleDescription.dailyAt',
      'Hằng ngày lúc {{time}}.',
      { time: timeValue(parsed) },
    );
  }
  if (parsed.mode === 'weekly') {
    return t(
      'pipelines.wizardV2.step5.scheduleDescription.weeklyAt',
      'Hằng tuần vào {{day}}, lúc {{time}}.',
      {
        day: t(`pipelines.wizardV2.step5.weekday.${parsed.weekday}`),
        time: timeValue(parsed),
      },
    );
  }
  if (parsed.mode === 'monthly') {
    const lastDay = t('pipelines.wizardV2.step5.monthlyLastDay', 'ngày cuối tháng');
    const daysText = compactMonthDays(parsed.monthDays, '–', lastDay);
    if (parsed.monthlyCadence === 'repeat') {
      const repeatText = describeRepeatPart(
        parsed.intervalUnit,
        parsed.intervalMinutes,
        parsed.intervalHours,
        parsed.minute,
        parsed.hourWindow,
        t,
      );
      return t(
        'pipelines.wizardV2.step5.scheduleDescription.monthlyRepeat',
        'Hằng tháng vào ngày {{days}} — {{repeat}}.',
        { days: daysText, repeat: repeatText.charAt(0).toLowerCase() + repeatText.slice(1) },
      );
    }
    return t(
      'pipelines.wizardV2.step5.scheduleDescription.monthlyOn',
      'Hằng tháng vào ngày {{days}}, lúc {{time}}.',
      {
        days: daysText,
        time: timeValue(parsed),
      },
    );
  }
  const cronCheck = checkCron(value.cron_expression);
  return cronCheck.valid
    ? cronCheck.description ?? ''
    : t(
        'pipelines.wizardV2.step5.scheduleDescription.invalid',
        'Lịch nâng cao chưa hợp lệ.',
      );
}

const ADVANCED_EXAMPLES: { labelKey: string; fallback: string; cron: string }[] = [
  {
    labelKey: 'pipelines.wizardV2.step5.advancedExample.every30m',
    fallback: 'Mỗi 30 phút',
    cron: '*/30 * * * *',
  },
  {
    labelKey: 'pipelines.wizardV2.step5.advancedExample.day1to10Hourly',
    fallback: 'Ngày 1–10, mỗi 1 giờ',
    cron: '0 * 1-10 * *',
  },
  {
    labelKey: 'pipelines.wizardV2.step5.advancedExample.day1to10Business',
    fallback: 'Ngày 1–10, mỗi 1 giờ (07h–22h)',
    cron: '0 7-22 1-10 * *',
  },
  {
    labelKey: 'pipelines.wizardV2.step5.advancedExample.weekdays8am',
    fallback: 'Thứ 2–Thứ 6 lúc 08:00',
    cron: '0 8 * * 1-5',
  },
];

export default function ScheduleSection({
  value,
  onChange,
  excludePipelineId,
  cronOnly = false,
  label,
}: Props) {
  const { t } = useTranslation();
  const [dependencySearch, setDependencySearch] = useState('');
  const dependencies = useQuery<{ items: { id: string; name: string }[] }>({
    queryKey: ['pipelines', 'dependencies', dependencySearch], enabled: value.schedule_type === 'event',
    queryFn: async () => (await api.get('/pipelines', { params: { search: dependencySearch || undefined, page_size: 100 } })).data,
  });
  const initialParsed = parseSchedule(value.cron_expression);
  const [editingCustom, setEditingCustom] = useState(
    () => detectQuickPreset(value) === 'custom',
  );
  const [customMode, setCustomMode] = useState<CustomMode>(initialParsed.mode);
  const detectedQuick = detectQuickPreset(value);
  const activeQuick = editingCustom && value.schedule_type === 'cron'
    ? 'custom'
    : detectedQuick;
  const parsed = parseSchedule(value.cron_expression);

  const cronCheck = useMemo(() => {
    if (value.schedule_type !== 'cron') return null;
    return checkCron(value.cron_expression);
  }, [value.schedule_type, value.cron_expression]);

  const preview = useQuery<{timezone: string; occurrences: string[]}>({
    queryKey: ['batch-schedule-preview', value.cron_expression],
    enabled: value.schedule_type === 'cron' && !!cronCheck?.valid,
    queryFn: async () => (await api.post('/pipelines/schedule-preview', {cron_expression: value.cron_expression})).data,
    staleTime: 30000, retry: 1,
  });

  const updateCron = (cronExpression: string) => {
    onChange({
      ...value,
      schedule_type: 'cron',
      cron_expression: cronExpression,
    });
  };

  const pickQuickPreset = (id: QuickPresetId) => {
    const preset = QUICK_PRESETS.find((item) => item.id === id);
    if (!preset) return;
    if (id === 'manual') {
      setEditingCustom(false);
      onChange({ ...value, schedule_type: 'manual', cron_expression: null });
      return;
    }
    if (id === 'custom') {
      const current = (value.cron_expression ?? '').trim();
      const nextCron = current || '0 */3 * * *';
      setEditingCustom(true);
      setCustomMode(parseSchedule(nextCron).mode);
      updateCron(nextCron);
      return;
    }
    setEditingCustom(false);
    onChange({
      ...value,
      schedule_type: preset.type,
      cron_expression: preset.cron,
    });
  };

  const changeCustomMode = (mode: CustomMode) => {
    setCustomMode(mode);
    if (mode === 'interval') updateCron('0 */3 * * *');
    if (mode === 'daily') updateCron('0 2 * * *');
    if (mode === 'weekly') updateCron('0 2 * * 1');
    if (mode === 'monthly') updateCron('0 2 1 * *');
    // Advanced keeps the current valid expression as an editable starting
    // point instead of clearing the user's work.
  };

  const monthDays = parsed.mode === 'monthly' ? parsed.monthDays : ['1'];
  const monthlyCadence: MonthlyCadence = parsed.mode === 'monthly' ? parsed.monthlyCadence : 'fixed';
  const monthlyHour = parsed.mode === 'monthly' ? parsed.hour : 2;
  const monthlyMinute = parsed.mode === 'monthly' ? parsed.minute : 0;
  const monthlyIntervalUnit: IntervalUnit = parsed.mode === 'monthly' ? parsed.intervalUnit : 'hour';
  const monthlyIntervalMinutes = parsed.mode === 'monthly' ? parsed.intervalMinutes : 30;
  const monthlyIntervalHours = parsed.mode === 'monthly' ? parsed.intervalHours : 1;
  const monthlyHourWindow = parsed.mode === 'monthly' ? parsed.hourWindow : null;

  const updateMonthly = (patch: {
    days?: string[];
    cadence?: MonthlyCadence;
    hour?: number;
    minute?: number;
    intervalUnit?: IntervalUnit;
    intervalMinutes?: number;
    intervalHours?: number;
    hourWindow?: HourWindow | null;
  }) => {
    const nextDays = patch.days ?? monthDays;
    const nextCadence = patch.cadence ?? monthlyCadence;
    updateCron(
      monthlyCron(nextDays, nextCadence, {
        hour: patch.hour ?? monthlyHour,
        minute: patch.minute ?? monthlyMinute,
        intervalUnit: patch.intervalUnit ?? monthlyIntervalUnit,
        intervalMinutes: patch.intervalMinutes ?? monthlyIntervalMinutes,
        intervalHours: patch.intervalHours ?? monthlyIntervalHours,
        hourWindow: patch.hourWindow !== undefined ? patch.hourWindow : monthlyHourWindow,
      }),
    );
  };

  const toggleMonthDay = (day: string) => {
    const next = monthDays.includes(day)
      ? monthDays.filter((item) => item !== day)
      : [...monthDays, day];
    if (!next.length) return;
    updateMonthly({ days: next });
  };

  const intervalUnit: IntervalUnit = parsed.mode === 'interval' ? parsed.intervalUnit : 'hour';
  const intervalMinutes = parsed.mode === 'interval' ? parsed.intervalMinutes : 30;
  const intervalHours = parsed.mode === 'interval' ? parsed.intervalHours : 3;
  const intervalMinuteOffset = parsed.mode === 'interval' ? parsed.minute : 0;
  const intervalHourWindow = parsed.mode === 'interval' ? parsed.hourWindow : null;

  const minuteOffsetChoices = (currentMin: number) =>
    MINUTE_OPTIONS.includes(currentMin)
      ? MINUTE_OPTIONS
      : [...MINUTE_OPTIONS, currentMin].sort((a, b) => a - b);

  const friendlyDescription = describeScheduleValue(value, t);
  const cronTokens = (value.cron_expression ?? '').trim().split(/\s+/);

  const visibleQuickPresets = cronOnly
    ? QUICK_PRESETS.filter((p) => p.type === 'cron')
    : QUICK_PRESETS;

  return (
    <div className="space-y-4">
      <div>
        <Label className="text-sm font-medium">
          {label ?? t('pipelines.wizardV2.step5.schedulePresets')}
        </Label>
        <div className="mt-2 flex flex-wrap gap-2">
          {visibleQuickPresets.map((preset) => {
            const active = activeQuick === preset.id;
            return (
              <button
                key={preset.id}
                type="button"
                onClick={() => pickQuickPreset(preset.id)}
                aria-pressed={active}
                className={cn(
                  'rounded-md border px-3 py-1.5 text-xs transition-colors',
                  active
                    ? 'border-primary bg-primary/10 font-medium text-primary'
                    : 'bg-card text-muted-foreground hover:bg-accent/40',
                )}
              >
                {t(
                  `pipelines.wizardV2.step5.schedulePreset.${preset.id}`,
                  preset.id === 'every30m' ? 'Mỗi 30 phút' : preset.id,
                )}
              </button>
            );
          })}
        </div>
      </div>

      {value.schedule_type === 'event' && <div className="max-w-xl space-y-3 rounded-md border p-3">
        <label className="block space-y-1 text-sm"><span>{t('batchOps.searchDependency')}</span><Input value={dependencySearch} onChange={event => setDependencySearch(event.target.value)} /></label>
        <label className="block min-w-0 space-y-1 text-sm"><span>{t('batchOps.upstream')}</span><select className="h-9 w-full min-w-0 max-w-full rounded-md border bg-background px-2" value={value.depends_on_pipeline_id ?? ''} onChange={event => onChange({ ...value, depends_on_pipeline_id: event.target.value || null })}>
          <option value="">{t('batchOps.chooseDependency')}</option>
          {value.depends_on_pipeline_id && !dependencies.data?.items?.some(item => item.id === value.depends_on_pipeline_id) && <option value={value.depends_on_pipeline_id}>{value.depends_on_pipeline_id}</option>}
          {dependencies.data?.items?.filter(item => item.id !== excludePipelineId).map(item => <option key={item.id} value={item.id}>{item.name}</option>)}
        </select></label>
        {dependencies.isLoading && <p role="status">{t('common.loading')}</p>}
        {dependencies.isError && <p role="alert" className="text-destructive">{t('batchOps.error')}</p>}
        <p className="text-xs text-muted-foreground">{t('batchOps.eventHelp')}</p>
      </div>}

      {activeQuick === 'custom' && value.schedule_type === 'cron' && (
        <div className="space-y-3 rounded-md border bg-card p-3">
          <label className="block space-y-1.5">
            <span className="text-xs font-medium">
              {t('pipelines.wizardV2.step5.customScheduleType', 'Bạn muốn chạy theo cách nào?')}
            </span>
            <div className="relative max-w-sm">
              <select
                data-testid="schedule-builder-mode"
                value={customMode}
                onChange={(event) => changeCustomMode(event.target.value as CustomMode)}
                className="h-9 w-full appearance-none rounded-md border bg-background px-3 pr-8 text-sm"
              >
                <option value="interval">
                  {t('pipelines.wizardV2.step5.customMode.interval', 'Theo chu kỳ — mỗi N phút / N giờ')}
                </option>
                <option value="daily">
                  {t('pipelines.wizardV2.step5.customMode.daily', 'Hằng ngày — chọn giờ')}
                </option>
                <option value="weekly">
                  {t('pipelines.wizardV2.step5.customMode.weekly', 'Hằng tuần — chọn thứ và giờ')}
                </option>
                <option value="monthly">
                  {t('pipelines.wizardV2.step5.customMode.monthly', 'Hằng tháng — chọn ngày và tần suất')}
                </option>
                <option value="advanced">
                  {t('pipelines.wizardV2.step5.customMode.advanced', 'Cron nâng cao')}
                </option>
              </select>
              <ChevronDown className="pointer-events-none absolute right-2.5 top-2.5 h-4 w-4 text-muted-foreground" />
            </div>
          </label>

          {customMode === 'interval' && (
            <div className="space-y-3">
              <div className="grid gap-3 sm:grid-cols-2">
                <label className="space-y-1.5">
                  <span className="block text-xs font-medium">
                    {t('pipelines.wizardV2.step5.everyHoursLabel', 'Chạy mỗi')}
                  </span>
                  <select
                    data-testid="schedule-interval-hours"
                    value={intervalSelectValue(intervalUnit, intervalMinutes, intervalHours)}
                    onChange={(event) => {
                      const picked = parseIntervalSelectValue(event.target.value);
                      updateCron(
                        intervalCron(
                          picked.unit,
                          picked.value,
                          picked.unit === 'minute' ? 0 : intervalMinuteOffset,
                          intervalHourWindow,
                        ),
                      );
                    }}
                    className="h-9 w-full rounded-md border bg-background px-3 text-sm"
                  >
                    <optgroup label={t('pipelines.wizardV2.step5.intervalGroupMinutes', 'Theo phút')}>
                      {INTERVAL_MINUTES.map((mins) => (
                        <option key={`${mins}m`} value={`${mins}m`}>
                          {t('pipelines.wizardV2.step5.minutesOption', '{{count}} phút', { count: mins })}
                        </option>
                      ))}
                    </optgroup>
                    <optgroup label={t('pipelines.wizardV2.step5.intervalGroupHours', 'Theo giờ')}>
                      {INTERVAL_HOURS.map((hours) => (
                        <option key={hours} value={String(hours)}>
                          {t('pipelines.wizardV2.step5.hoursOption', '{{count}} giờ', { count: hours })}
                        </option>
                      ))}
                    </optgroup>
                  </select>
                </label>

                {intervalUnit === 'hour' && (
                  <label className="space-y-1.5">
                    <span className="block text-xs font-medium">
                      {t('pipelines.wizardV2.step5.minuteOffsetLabel', 'Chạy vào phút')}
                    </span>
                    <select
                      data-testid="schedule-minute-offset"
                      value={intervalMinuteOffset}
                      onChange={(event) => {
                        const minute = Number(event.target.value);
                        updateCron(intervalCron('hour', intervalHours, minute, intervalHourWindow));
                      }}
                      className="h-9 w-full rounded-md border bg-background px-3 text-sm"
                    >
                      {minuteOffsetChoices(intervalMinuteOffset).map((minute) => (
                        <option key={minute} value={minute}>{pad2(minute)}</option>
                      ))}
                    </select>
                  </label>
                )}
              </div>

              <div className="space-y-2">
                <span className="block text-xs font-medium">
                  {t('pipelines.wizardV2.step5.hourWindowLabel', 'Khung giờ áp dụng')}
                </span>
                <div className="flex flex-wrap items-center gap-2">
                  <button
                    type="button"
                    onClick={() =>
                      updateCron(
                        intervalCron(
                          intervalUnit,
                          intervalUnit === 'minute' ? intervalMinutes : intervalHours,
                          intervalMinuteOffset,
                          null,
                        ),
                      )
                    }
                    aria-pressed={!intervalHourWindow}
                    className={cn(
                      'rounded-md border px-2.5 py-1 text-xs transition-colors',
                      !intervalHourWindow
                        ? 'border-primary bg-primary/10 font-medium text-primary'
                        : 'bg-card text-muted-foreground hover:bg-accent/40',
                    )}
                  >
                    {t('pipelines.wizardV2.step5.hourWindowAllDay', 'Cả ngày (00:00 – 23:59)')}
                  </button>
                  <button
                    type="button"
                    onClick={() =>
                      updateCron(
                        intervalCron(
                          intervalUnit,
                          intervalUnit === 'minute' ? intervalMinutes : intervalHours,
                          intervalMinuteOffset,
                          intervalHourWindow ?? { start: 7, end: 22 },
                        ),
                      )
                    }
                    aria-pressed={!!intervalHourWindow}
                    className={cn(
                      'rounded-md border px-2.5 py-1 text-xs transition-colors',
                      intervalHourWindow
                        ? 'border-primary bg-primary/10 font-medium text-primary'
                        : 'bg-card text-muted-foreground hover:bg-accent/40',
                    )}
                  >
                    {t('pipelines.wizardV2.step5.hourWindowRange', 'Giới hạn khung giờ')}
                  </button>
                </div>

                {intervalHourWindow && (
                  <div className="flex flex-wrap items-center gap-2 text-xs">
                    <span>{t('pipelines.wizardV2.step5.hourFrom', 'Từ')}</span>
                    <select
                      data-testid="schedule-interval-hour-start"
                      value={intervalHourWindow.start}
                      onChange={(event) => {
                        const start = Number(event.target.value);
                        const end = Math.max(start, intervalHourWindow.end);
                        updateCron(
                          intervalCron(
                            intervalUnit,
                            intervalUnit === 'minute' ? intervalMinutes : intervalHours,
                            intervalMinuteOffset,
                            { start, end },
                          ),
                        );
                      }}
                      className="h-8 rounded-md border bg-background px-2 text-xs"
                    >
                      {HOUR_OPTIONS.map((h) => (
                        <option key={h} value={h}>{`${pad2(h)}:00`}</option>
                      ))}
                    </select>
                    <span>{t('pipelines.wizardV2.step5.hourTo', 'đến')}</span>
                    <select
                      data-testid="schedule-interval-hour-end"
                      value={intervalHourWindow.end}
                      onChange={(event) => {
                        const end = Number(event.target.value);
                        const start = Math.min(intervalHourWindow.start, end);
                        updateCron(
                          intervalCron(
                            intervalUnit,
                            intervalUnit === 'minute' ? intervalMinutes : intervalHours,
                            intervalMinuteOffset,
                            { start, end },
                          ),
                        );
                      }}
                      className="h-8 rounded-md border bg-background px-2 text-xs"
                    >
                      {HOUR_OPTIONS.map((h) => (
                        <option key={h} value={h}>{`${pad2(h)}:59`}</option>
                      ))}
                    </select>
                  </div>
                )}
              </div>
            </div>
          )}

          {customMode === 'daily' && (
            <label className="block max-w-xs space-y-1.5">
              <span className="block text-xs font-medium">
                {t('pipelines.wizardV2.step5.runTimeLabel', 'Giờ chạy')}
              </span>
              <Input
                data-testid="schedule-daily-time"
                type="time"
                value={parsed.mode === 'daily' ? timeValue(parsed) : '02:00'}
                onChange={(event) => {
                  // A cleared time box gives '' → split → [NaN]: the cron became
                  // "undefined 0 * * *". Ignore until a full HH:MM is present.
                  if (!/^\d{1,2}:\d{2}$/.test(event.target.value)) return;
                  const [hour, minute] = event.target.value.split(':').map(Number);
                  updateCron(`${minute} ${hour} * * *`);
                }}
                className="max-w-[180px]"
              />
            </label>
          )}

          {customMode === 'weekly' && (
            <div className="grid gap-3 sm:grid-cols-2">
              <label className="space-y-1.5">
                <span className="block text-xs font-medium">
                  {t('pipelines.wizardV2.step5.weekdayLabel', 'Ngày chạy')}
                </span>
                <select
                  data-testid="schedule-weekday"
                  value={parsed.mode === 'weekly' ? parsed.weekday : 1}
                  onChange={(event) => {
                    const weekday = Number(event.target.value);
                    const current = parsed.mode === 'weekly'
                      ? parsed
                      : { hour: 2, minute: 0 };
                    updateCron(`${current.minute} ${current.hour} * * ${weekday}`);
                  }}
                  className="h-9 w-full rounded-md border bg-background px-3 text-sm"
                >
                  {[1, 2, 3, 4, 5, 6, 0].map((weekday) => (
                    <option key={weekday} value={weekday}>
                      {t(`pipelines.wizardV2.step5.weekday.${weekday}`)}
                    </option>
                  ))}
                </select>
              </label>
              <label className="space-y-1.5">
                <span className="block text-xs font-medium">
                  {t('pipelines.wizardV2.step5.runTimeLabel', 'Giờ chạy')}
                </span>
                <Input
                  data-testid="schedule-weekly-time"
                  type="time"
                  value={parsed.mode === 'weekly' ? timeValue(parsed) : '02:00'}
                  onChange={(event) => {
                    // A cleared time box gives '' → split → [NaN]: the cron became
                    // "undefined 0 * * *". Ignore until a full HH:MM is present.
                    if (!/^\d{1,2}:\d{2}$/.test(event.target.value)) return;
                    const [hour, minute] = event.target.value.split(':').map(Number);
                    const weekday = parsed.mode === 'weekly' ? parsed.weekday : 1;
                    updateCron(`${minute} ${hour} * * ${weekday}`);
                  }}
                />
              </label>
            </div>
          )}

          {customMode === 'monthly' && (
            <div className="space-y-3">
              <div className="space-y-2">
                <span className="block text-xs font-medium">
                  {t('pipelines.wizardV2.step5.monthDaysLabel', 'Ngày trong tháng')}
                </span>
                <div data-testid="schedule-month-presets" className="flex flex-wrap gap-1.5">
                  <button
                    type="button"
                    onClick={() => updateMonthly({ days: Array.from({ length: 10 }, (_, i) => String(i + 1)) })}
                    className="rounded-md border bg-background px-2.5 py-1 text-xs text-muted-foreground transition-colors hover:bg-accent/50 hover:text-foreground"
                  >
                    {t('pipelines.wizardV2.step5.monthPreset1to10', 'Ngày 1–10')}
                  </button>
                  <button
                    type="button"
                    onClick={() => updateMonthly({ days: Array.from({ length: 15 }, (_, i) => String(i + 1)) })}
                    className="rounded-md border bg-background px-2.5 py-1 text-xs text-muted-foreground transition-colors hover:bg-accent/50 hover:text-foreground"
                  >
                    {t('pipelines.wizardV2.step5.monthPreset1to15', 'Ngày 1–15')}
                  </button>
                  <button
                    type="button"
                    onClick={() => updateMonthly({ days: ['1'] })}
                    className="rounded-md border bg-background px-2.5 py-1 text-xs text-muted-foreground transition-colors hover:bg-accent/50 hover:text-foreground"
                  >
                    {t('pipelines.wizardV2.step5.monthPresetDay1', 'Chỉ mùng 1')}
                  </button>
                  <button
                    type="button"
                    onClick={() => toggleMonthDay(LAST_DAY)}
                    aria-pressed={monthDays.includes(LAST_DAY)}
                    className={cn(
                      'rounded-md border px-2.5 py-1 text-xs transition-colors',
                      monthDays.includes(LAST_DAY)
                        ? 'border-primary bg-primary/10 font-medium text-primary'
                        : 'bg-background text-muted-foreground hover:bg-accent/50',
                    )}
                  >
                    {t('pipelines.wizardV2.step5.monthlyLastDayButton', 'Ngày cuối tháng')}
                  </button>
                </div>

                <div
                  data-testid="schedule-month-days"
                  className="grid w-fit grid-cols-7 gap-1"
                >
                  {Array.from({ length: 31 }, (_, index) => String(index + 1)).map(
                    (day) => {
                      const active = monthDays.includes(day);
                      return (
                        <button
                          key={day}
                          type="button"
                          onClick={() => toggleMonthDay(day)}
                          aria-pressed={active}
                          className={cn(
                            'h-8 w-8 rounded-md border text-xs transition-colors sm:w-9',
                            active
                              ? 'border-primary bg-primary/10 font-medium text-primary'
                              : 'bg-card text-muted-foreground hover:bg-accent/40',
                          )}
                        >
                          {day}
                        </button>
                      );
                    },
                  )}
                </div>
                <p className="text-[11px] text-muted-foreground">
                  {t(
                    'pipelines.wizardV2.step5.monthlyLastDayHint',
                    'Bấm từng ngày hoặc chọn nhanh khoảng ngày phía trên. “Ngày cuối tháng” tự đúng cho tháng 28, 30 hay 31 ngày.',
                  )}
                </p>
              </div>

              <div className="space-y-2 border-t pt-3">
                <span className="block text-xs font-medium">
                  {t('pipelines.wizardV2.step5.monthlyCadenceLabel', 'Tần suất trong các ngày đã chọn')}
                </span>
                <div className="flex flex-wrap gap-2">
                  <button
                    type="button"
                    data-testid="schedule-monthly-cadence-fixed"
                    onClick={() => updateMonthly({ cadence: 'fixed' })}
                    aria-pressed={monthlyCadence === 'fixed'}
                    className={cn(
                      'rounded-md border px-3 py-1.5 text-xs transition-colors',
                      monthlyCadence === 'fixed'
                        ? 'border-primary bg-primary/10 font-medium text-primary'
                        : 'bg-card text-muted-foreground hover:bg-accent/40',
                    )}
                  >
                    {t('pipelines.wizardV2.step5.monthlyCadenceFixed', '1 lần / ngày (giờ cố định)')}
                  </button>
                  <button
                    type="button"
                    data-testid="schedule-monthly-cadence-repeat"
                    onClick={() =>
                      updateMonthly({
                        cadence: 'repeat',
                        intervalUnit: monthlyCadence === 'repeat' ? monthlyIntervalUnit : 'hour',
                        intervalHours: monthlyCadence === 'repeat' ? monthlyIntervalHours : 1,
                        minute: monthlyCadence === 'repeat' ? monthlyMinute : 0,
                      })
                    }
                    aria-pressed={monthlyCadence === 'repeat'}
                    className={cn(
                      'rounded-md border px-3 py-1.5 text-xs transition-colors',
                      monthlyCadence === 'repeat'
                        ? 'border-primary bg-primary/10 font-medium text-primary'
                        : 'bg-card text-muted-foreground hover:bg-accent/40',
                    )}
                  >
                    {t('pipelines.wizardV2.step5.monthlyCadenceRepeat', 'Lặp lại nhiều lần trong ngày')}
                  </button>
                </div>

                {monthlyCadence === 'fixed' ? (
                  <label className="block max-w-xs space-y-1.5">
                    <span className="block text-xs font-medium">
                      {t('pipelines.wizardV2.step5.runTimeLabel', 'Giờ chạy')}
                    </span>
                    <Input
                      data-testid="schedule-monthly-time"
                      type="time"
                      value={`${pad2(monthlyHour)}:${pad2(monthlyMinute)}`}
                      onChange={(event) => {
                        if (!/^\d{1,2}:\d{2}$/.test(event.target.value)) return;
                        const [hour, minute] = event.target.value.split(':').map(Number);
                        updateMonthly({ cadence: 'fixed', hour, minute });
                      }}
                      className="max-w-[180px]"
                    />
                  </label>
                ) : (
                  <div className="space-y-3">
                    <div className="grid gap-3 sm:grid-cols-2">
                      <label className="space-y-1.5">
                        <span className="block text-xs font-medium">
                          {t('pipelines.wizardV2.step5.everyHoursLabel', 'Chạy mỗi')}
                        </span>
                        <select
                          data-testid="schedule-monthly-interval"
                          value={intervalSelectValue(
                            monthlyIntervalUnit,
                            monthlyIntervalMinutes,
                            monthlyIntervalHours,
                          )}
                          onChange={(event) => {
                            const picked = parseIntervalSelectValue(event.target.value);
                            updateMonthly({
                              cadence: 'repeat',
                              intervalUnit: picked.unit,
                              intervalMinutes: picked.unit === 'minute' ? picked.value : monthlyIntervalMinutes,
                              intervalHours: picked.unit === 'hour' ? picked.value : monthlyIntervalHours,
                              minute: picked.unit === 'minute' ? 0 : monthlyMinute,
                            });
                          }}
                          className="h-9 w-full rounded-md border bg-background px-3 text-sm"
                        >
                          <optgroup label={t('pipelines.wizardV2.step5.intervalGroupMinutes', 'Theo phút')}>
                            {INTERVAL_MINUTES.map((mins) => (
                              <option key={`${mins}m`} value={`${mins}m`}>
                                {t('pipelines.wizardV2.step5.minutesOption', '{{count}} phút', { count: mins })}
                              </option>
                            ))}
                          </optgroup>
                          <optgroup label={t('pipelines.wizardV2.step5.intervalGroupHours', 'Theo giờ')}>
                            {INTERVAL_HOURS.map((hours) => (
                              <option key={hours} value={String(hours)}>
                                {t('pipelines.wizardV2.step5.hoursOption', '{{count}} giờ', { count: hours })}
                              </option>
                            ))}
                          </optgroup>
                        </select>
                      </label>

                      {monthlyIntervalUnit === 'hour' && (
                        <label className="space-y-1.5">
                          <span className="block text-xs font-medium">
                            {t('pipelines.wizardV2.step5.minuteOffsetLabel', 'Chạy vào phút')}
                          </span>
                          <select
                            data-testid="schedule-monthly-minute-offset"
                            value={monthlyMinute}
                            onChange={(event) =>
                              updateMonthly({ cadence: 'repeat', minute: Number(event.target.value) })
                            }
                            className="h-9 w-full rounded-md border bg-background px-3 text-sm"
                          >
                            {minuteOffsetChoices(monthlyMinute).map((minute) => (
                              <option key={minute} value={minute}>{pad2(minute)}</option>
                            ))}
                          </select>
                        </label>
                      )}
                    </div>

                    <div className="space-y-2">
                      <span className="block text-xs font-medium">
                        {t('pipelines.wizardV2.step5.hourWindowLabel', 'Khung giờ áp dụng')}
                      </span>
                      <div className="flex flex-wrap items-center gap-2">
                        <button
                          type="button"
                          onClick={() => updateMonthly({ cadence: 'repeat', hourWindow: null })}
                          aria-pressed={!monthlyHourWindow}
                          className={cn(
                            'rounded-md border px-2.5 py-1 text-xs transition-colors',
                            !monthlyHourWindow
                              ? 'border-primary bg-primary/10 font-medium text-primary'
                              : 'bg-card text-muted-foreground hover:bg-accent/40',
                          )}
                        >
                          {t('pipelines.wizardV2.step5.hourWindowAllDay', 'Cả ngày (00:00 – 23:59)')}
                        </button>
                        <button
                          type="button"
                          onClick={() =>
                            updateMonthly({
                              cadence: 'repeat',
                              hourWindow: monthlyHourWindow ?? { start: 7, end: 22 },
                            })
                          }
                          aria-pressed={!!monthlyHourWindow}
                          className={cn(
                            'rounded-md border px-2.5 py-1 text-xs transition-colors',
                            monthlyHourWindow
                              ? 'border-primary bg-primary/10 font-medium text-primary'
                              : 'bg-card text-muted-foreground hover:bg-accent/40',
                          )}
                        >
                          {t('pipelines.wizardV2.step5.hourWindowRange', 'Giới hạn khung giờ')}
                        </button>
                      </div>

                      {monthlyHourWindow && (
                        <div className="flex flex-wrap items-center gap-2 text-xs">
                          <span>{t('pipelines.wizardV2.step5.hourFrom', 'Từ')}</span>
                          <select
                            data-testid="schedule-monthly-hour-start"
                            value={monthlyHourWindow.start}
                            onChange={(event) => {
                              const start = Number(event.target.value);
                              updateMonthly({
                                cadence: 'repeat',
                                hourWindow: { start, end: Math.max(start, monthlyHourWindow.end) },
                              });
                            }}
                            className="h-8 rounded-md border bg-background px-2 text-xs"
                          >
                            {HOUR_OPTIONS.map((h) => (
                              <option key={h} value={h}>{`${pad2(h)}:00`}</option>
                            ))}
                          </select>
                          <span>{t('pipelines.wizardV2.step5.hourTo', 'đến')}</span>
                          <select
                            data-testid="schedule-monthly-hour-end"
                            value={monthlyHourWindow.end}
                            onChange={(event) => {
                              const end = Number(event.target.value);
                              updateMonthly({
                                cadence: 'repeat',
                                hourWindow: { start: Math.min(monthlyHourWindow.start, end), end },
                              });
                            }}
                            className="h-8 rounded-md border bg-background px-2 text-xs"
                          >
                            {HOUR_OPTIONS.map((h) => (
                              <option key={h} value={h}>{`${pad2(h)}:59`}</option>
                            ))}
                          </select>
                        </div>
                      )}
                    </div>
                  </div>
                )}
              </div>
            </div>
          )}

          {customMode === 'advanced' && (
            <div className="space-y-3">
              <div className="space-y-1.5">
                <Label htmlFor="pipeline-cron-expression" className="text-xs">
                  {t('pipelines.wizardV2.step5.advancedCronLabel', 'Biểu thức Cron')}
                </Label>
                <Input
                  id="pipeline-cron-expression"
                  data-testid="schedule-cron-input"
                  value={value.cron_expression ?? ''}
                  onChange={(event) => updateCron(event.target.value)}
                  placeholder="0 * 1-10 * *"
                  className={cn(
                    'max-w-sm font-mono text-xs',
                    cronCheck && !cronCheck.valid && value.cron_expression?.trim()
                      ? 'border-destructive focus-visible:ring-destructive/40'
                      : '',
                  )}
                />
                {cronCheck && !cronCheck.valid && value.cron_expression?.trim() && (
                  <p className="flex items-start gap-1.5 text-[11px] text-destructive">
                    <XCircle className="mt-0.5 h-3 w-3 shrink-0" />
                    <span>{cronCheck.error}</span>
                  </p>
                )}
              </div>

              <div className="grid grid-cols-2 gap-1.5 sm:grid-cols-5">
                {(['minute', 'hour', 'dom', 'month', 'dow'] as const).map((kind, idx) => (
                  <div key={kind} className="rounded-md border bg-muted/30 px-2 py-1.5 text-[11px]">
                    <div className="text-muted-foreground">
                      {t(`pipelines.wizardV2.step5.cronFieldLabel.${kind}`, kind)}
                    </div>
                    <div className="font-mono font-semibold text-foreground">
                      {cronTokens[idx] ?? '—'}
                    </div>
                    <div className="truncate text-[10px] text-muted-foreground">
                      {explainCronField(cronTokens[idx] ?? '', kind, t)}
                    </div>
                  </div>
                ))}
              </div>

              <div className="space-y-1.5">
                <span className="block text-[11px] font-medium text-muted-foreground">
                  {t('pipelines.wizardV2.step5.advancedExamplesLabel', 'Ví dụ bấm để điền nhanh:')}
                </span>
                <div className="flex flex-wrap gap-1.5">
                  {ADVANCED_EXAMPLES.map((ex) => (
                    <button
                      key={ex.cron}
                      type="button"
                      onClick={() => updateCron(ex.cron)}
                      className="rounded-md border bg-background px-2 py-1 text-[11px] text-muted-foreground transition-colors hover:bg-accent/50 hover:text-foreground"
                    >
                      <span>{t(ex.labelKey, ex.fallback)}</span>{' '}
                      <code className="font-mono text-[10px] text-primary">({ex.cron})</code>
                    </button>
                  ))}
                </div>
              </div>
            </div>
          )}
        </div>
      )}

      <div
        data-testid="schedule-friendly-preview"
        className={cn(
          'flex items-start gap-2 rounded-md border px-3 py-2.5 text-xs',
          cronCheck && !cronCheck.valid && value.schedule_type === 'cron'
            ? 'border-destructive/40 bg-destructive/5'
            : 'border-primary/20 bg-primary/5',
        )}
      >
        {cronCheck && !cronCheck.valid && value.schedule_type === 'cron' ? (
          <XCircle className="mt-0.5 h-4 w-4 shrink-0 text-destructive" />
        ) : (
          <CheckCircle2 className="mt-0.5 h-4 w-4 shrink-0 text-success" />
        )}
        <div>
          <div className="font-medium text-foreground">{friendlyDescription}</div>
          {value.schedule_type === 'cron' && cronCheck?.valid && customMode !== 'advanced' && (
            // Showing the expression the form just produced is how an operator
            // learns the syntax for the day they need something this UI does
            // not cover.
            <div className="mt-0.5 text-muted-foreground">
              {t('pipelines.wizardV2.step5.cronEquivalent', 'Tương đương cron')}:{' '}
              <code data-testid="schedule-cron-equivalent" className="font-mono">
                {value.cron_expression}
              </code>
            </div>
          )}
          {value.schedule_type === 'cron' && (
            <div className="mt-0.5 text-muted-foreground">
              {t('pipelines.wizardV2.step5.scheduleTimezone', 'Múi giờ')}: {APP_TIMEZONE}
            </div>
          )}
        </div>
      </div>

      {value.schedule_type === 'cron' && cronCheck?.valid && <div className="rounded-md border p-3 text-xs" aria-live="polite">
        <p className="font-medium">{t('batchWorkflow.nextOccurrences')}</p>
        {preview.isLoading ? <p>{t('batchWorkflow.previewLoading')}</p> : preview.isError ? <p role="alert" className="text-destructive">{t('batchWorkflow.previewError')}</p> :
          <ol className="mt-2 flex flex-wrap gap-x-5 gap-y-1">{preview.data?.occurrences?.map(value=><li key={value}>{new Date(value).toLocaleString(undefined,{timeZone:preview.data?.timezone})}</li>)}</ol>}
        {preview.data && <p className="mt-1 text-muted-foreground">{preview.data.timezone}</p>}
      </div>}
      {!cronOnly && (
        <div className="max-w-2xl rounded-md border bg-muted/30 px-3 py-2 text-xs text-muted-foreground">
          {t('pipelines.wizardV2.step5.manualRetryPolicy')}
        </div>
      )}
    </div>
  );
}
