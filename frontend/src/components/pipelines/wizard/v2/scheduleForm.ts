// Pure schedule logic behind ScheduleSection: the two-question form, how it
// reads from and writes to a five-field cron string, and the sentence that
// describes it. No React and no API client here, so it can be tested on its
// own (e2e/schedule-form.spec.ts). Raw-cron descriptions (cronstrue) live in
// the component for the same reason.
import type { useTranslation } from 'react-i18next';
import type { ScheduleType } from '@/types/pipeline';

// The backend stores a schedule as manual / event / a five-field cron string,
// and that stays the contract. What changed (07/12/2026) is how an operator
// gets to the string: two plain questions — which days, which times of day —
// the way dbt Cloud (Days of the week + Intervals / Specific hours) and Azure
// Data Factory (weekDays / monthDays + hours / minutes) ask it. The old screen
// hid the same choices behind six preset buttons, a five-way mode dropdown and
// a "limit the hours" toggle; operators landed in raw cron instead. Cron is
// still there, as a link, for the shapes two questions cannot say.

export interface ScheduleValue {
  schedule_type: ScheduleType;
  cron_expression: string | null;
  depends_on_pipeline_id?: string | null;
}

export const defaultSchedule = (): ScheduleValue => ({
  schedule_type: 'manual',
  cron_expression: null,
});

export type DayMode = 'every' | 'weekdays' | 'monthdays';
export type TimeMode = 'repeat' | 'fixed';
export type StepUnit = 'minute' | 'hour';

/** The form behind a cron string. `null` from the parser = not expressible. */
export interface ScheduleForm {
  dayMode: DayMode;
  /** 0 = Sunday … 6 = Saturday. */
  weekdays: number[];
  /** Day-of-month tokens: numbers as strings, plus `L` for the month end. */
  monthDays: string[];
  timeMode: TimeMode;
  stepUnit: StepUnit;
  /** Minutes (5…30) or hours (1…12) between runs. */
  step: number;
  /** Minute past the hour for hour steps and fixed times. */
  minute: number;
  startHour: number;
  /** Hour of the last run of the day (normalised onto the step). */
  endHour: number;
  /** Fixed mode: the hours that run, all at `minute`. */
  hours: number[];
}

// Cron's own token for the last day of the month. Both parsers this app uses
// (cronstrue here, croniter on the server) accept it, and it is the only way
// to say "month end" without picking a number that is wrong in February.
export const LAST_DAY = 'L';
export const DEFAULT_CRON = '0 2 * * *';
export const STEP_MINUTES = [5, 10, 15, 20, 30];
export const STEP_HOURS = [1, 2, 3, 4, 6, 8, 12];
export const HOURS = Array.from({ length: 24 }, (_, i) => i);
export const FIVE_MINUTES = Array.from({ length: 12 }, (_, i) => i * 5);
/** Monday first, the way a Vietnamese calendar reads. */
export const WEEK_ORDER = [1, 2, 3, 4, 5, 6, 0];
export const WORK_WEEK = [1, 2, 3, 4, 5];

export const FORM_DEFAULTS: ScheduleForm = {
  dayMode: 'every',
  weekdays: WORK_WEEK,
  monthDays: ['1'],
  timeMode: 'fixed',
  stepUnit: 'minute',
  step: 30,
  minute: 0,
  startHour: 0,
  endHour: 23,
  hours: [2],
};

export function pad2(value: number): string {
  return String(value).padStart(2, '0');
}

export function uniqueSorted(values: number[]): number[] {
  return Array.from(new Set(values)).sort((a, b) => a - b);
}

/** `a`, `a-b` and comma lists of those, inside [min, max]. No steps. */
function parseIntList(token: string, min: number, max: number): number[] | null {
  const out: number[] = [];
  for (const part of token.split(',')) {
    const range = part.match(/^(\d{1,2})-(\d{1,2})$/);
    if (range) {
      const a = Number(range[1]);
      const b = Number(range[2]);
      if (a < min || b > max || a > b) return null;
      for (let v = a; v <= b; v += 1) out.push(v);
      continue;
    }
    if (!/^\d{1,2}$/.test(part)) return null;
    const v = Number(part);
    if (v < min || v > max) return null;
    out.push(v);
  }
  return out.length ? uniqueSorted(out) : null;
}

/** Runs of three or more collapse to `a<sep>b` so cron and labels stay short. */
function compactNumbers(values: number[], sep = '-', join = ','): string {
  const nums = uniqueSorted(values);
  const tokens: string[] = [];
  let i = 0;
  while (i < nums.length) {
    let j = i;
    while (j + 1 < nums.length && nums[j + 1] === nums[j] + 1) j += 1;
    if (j - i >= 2) {
      tokens.push(`${nums[i]}${sep}${nums[j]}`);
    } else {
      for (let k = i; k <= j; k += 1) tokens.push(String(nums[k]));
    }
    i = j + 1;
  }
  return tokens.join(join);
}

export function sortMonthDays(days: string[]): string[] {
  const numbers = uniqueSorted(
    days.filter((d) => d !== LAST_DAY).map(Number).filter((d) => d >= 1 && d <= 31),
  ).map(String);
  return days.includes(LAST_DAY) ? [...numbers, LAST_DAY] : numbers;
}

function parseMonthDays(token: string): string[] | null {
  const numbers: number[] = [];
  let last = false;
  for (const part of token.split(',')) {
    if (part.toUpperCase() === LAST_DAY) {
      last = true;
      continue;
    }
    const list = parseIntList(part, 1, 31);
    if (!list) return null;
    numbers.push(...list);
  }
  const days = uniqueSorted(numbers).map(String);
  if (last) days.push(LAST_DAY);
  return days.length ? days : null;
}

function compactMonthDays(days: string[], sep: string, join: string, lastLabel: string): string {
  const sorted = sortMonthDays(days);
  const numbers = compactNumbers(
    sorted.filter((d) => d !== LAST_DAY).map(Number),
    sep,
    join,
  );
  if (!sorted.includes(LAST_DAY)) return numbers;
  return numbers ? `${numbers}${join}${lastLabel}` : lastLabel;
}

/** The last hour a run lands on, stepping from `start` and not past `end`. */
export function lastRunHour(start: number, end: number, step: number): number {
  return start + Math.floor((Math.max(end, start) - start) / step) * step;
}

function parseWindow(token: string): { start: number; end: number } | null {
  if (token === '*') return { start: 0, end: 23 };
  if (/^\d{1,2}$/.test(token)) {
    const h = Number(token);
    return h <= 23 ? { start: h, end: h } : null;
  }
  const range = token.match(/^(\d{1,2})-(\d{1,2})$/);
  if (!range) return null;
  const start = Number(range[1]);
  const end = Number(range[2]);
  return start <= end && end <= 23 ? { start, end } : null;
}

type TimeFields = Pick<
  ScheduleForm,
  'timeMode' | 'stepUnit' | 'step' | 'minute' | 'startHour' | 'endHour' | 'hours'
>;

function parseTimeFields(minField: string, hourField: string): TimeFields | null {
  const minuteStep = minField.match(/^\*\/(\d{1,2})$/);
  if (minuteStep) {
    const step = Number(minuteStep[1]);
    const window = parseWindow(hourField);
    if (!STEP_MINUTES.includes(step) || !window) return null;
    return {
      timeMode: 'repeat', stepUnit: 'minute', step, minute: 0,
      startHour: window.start, endHour: window.end, hours: FORM_DEFAULTS.hours,
    };
  }
  if (!/^\d{1,2}$/.test(minField)) return null;
  const minute = Number(minField);
  if (minute > 59) return null;
  const repeatHours = (step: number, start: number, end: number): TimeFields | null =>
    STEP_HOURS.includes(step) && start <= end && end <= 23
      ? {
          timeMode: 'repeat', stepUnit: 'hour', step, minute,
          startHour: start, endHour: lastRunHour(start, end, step), hours: FORM_DEFAULTS.hours,
        }
      : null;

  if (hourField === '*') return repeatHours(1, 0, 23);
  const everyN = hourField.match(/^\*\/(\d{1,2})$/);
  if (everyN) return repeatHours(Number(everyN[1]), 0, 23);
  const ranged = hourField.match(/^(\d{1,2})-(\d{1,2})(?:\/(\d{1,2}))?$/);
  if (ranged) {
    return repeatHours(ranged[3] ? Number(ranged[3]) : 1, Number(ranged[1]), Number(ranged[2]));
  }
  const hours = parseIntList(hourField, 0, 23);
  if (!hours) return null;
  return {
    timeMode: 'fixed', stepUnit: FORM_DEFAULTS.stepUnit, step: FORM_DEFAULTS.step, minute,
    startHour: FORM_DEFAULTS.startHour, endHour: FORM_DEFAULTS.endHour, hours,
  };
}

/**
 * Read a cron string back into the two-question form, or `null` when the
 * string says something the form cannot (a month field, both day fields,
 * minute lists, Quartz seconds…). Those stay editable as raw cron.
 */
export function parseScheduleForm(expression: string | null | undefined): ScheduleForm | null {
  const parts = (expression ?? '').trim().split(/\s+/);
  if (parts.length !== 5) return null;
  const [minField, hourField, domField, monthField, dowField] = parts;
  if (monthField !== '*') return null;
  // Cron ORs the two day fields when both are set, which nobody means.
  if (domField !== '*' && dowField !== '*') return null;
  const time = parseTimeFields(minField, hourField);
  if (!time) return null;
  if (dowField !== '*') {
    const days = parseIntList(dowField, 0, 7);
    if (!days) return null;
    return { ...FORM_DEFAULTS, ...time, dayMode: 'weekdays', weekdays: uniqueSorted(days.map((d) => d % 7)) };
  }
  if (domField !== '*') {
    const days = parseMonthDays(domField);
    if (!days) return null;
    return { ...FORM_DEFAULTS, ...time, dayMode: 'monthdays', monthDays: days };
  }
  return { ...FORM_DEFAULTS, ...time };
}

export function buildScheduleCron(form: ScheduleForm): string {
  const dom = form.dayMode === 'monthdays'
    ? compactMonthDays(form.monthDays.length ? form.monthDays : ['1'], '-', ',', LAST_DAY)
    : '*';
  const dow = form.dayMode === 'weekdays'
    ? compactNumbers(form.weekdays.length ? form.weekdays : WORK_WEEK)
    : '*';
  let minField: string;
  let hourField: string;
  if (form.timeMode === 'fixed') {
    minField = String(form.minute);
    // Listed one by one, never as a range: `0 7-9` reads back as "hourly
    // from 07:00 to 09:00", which would flip the form to repeat mode.
    hourField = uniqueSorted(form.hours.length ? form.hours : FORM_DEFAULTS.hours).join(',');
  } else if (form.stepUnit === 'minute') {
    minField = `*/${form.step}`;
    hourField = form.startHour === 0 && form.endHour === 23
      ? '*'
      : form.startHour === form.endHour
        ? String(form.startHour)
        : `${form.startHour}-${form.endHour}`;
  } else {
    minField = String(form.minute);
    const last = lastRunHour(form.startHour, form.endHour, form.step);
    if (form.startHour === 0 && last === lastRunHour(0, 23, form.step)) {
      hourField = form.step === 1 ? '*' : `*/${form.step}`;
    } else if (form.startHour === last) {
      hourField = String(last);
    } else {
      hourField = form.step === 1
        ? `${form.startHour}-${last}`
        : `${form.startHour}-${last}/${form.step}`;
    }
  }
  return `${minField} ${hourField} ${dom} * ${dow}`;
}

/** Minutes after midnight of every run on a day the schedule runs. */
function runMinutesOfDay(form: ScheduleForm): number[] {
  if (form.timeMode === 'fixed') {
    return uniqueSorted(form.hours).map((h) => h * 60 + form.minute);
  }
  const out: number[] = [];
  if (form.stepUnit === 'minute') {
    for (let h = form.startHour; h <= form.endHour; h += 1) {
      for (let m = 0; m < 60; m += form.step) out.push(h * 60 + m);
    }
    return out;
  }
  const last = lastRunHour(form.startHour, form.endHour, form.step);
  for (let h = form.startHour; h <= last; h += form.step) out.push(h * 60 + form.minute);
  return out;
}

/**
 * A late-load threshold that matches the cadence, in minutes.
 *
 * The alert answers "the job did not finish on time", so the threshold comes
 * from how often the job is supposed to run: the longest gap between two runs
 * plus slack, which is how dbt phrases `warn_after` against a source's
 * expected cadence and how Fivetran sizes its default sync alert. Using the
 * longest gap rather than the step keeps a 06:00–22:30 job from being called
 * late every night.
 *
 * Manual and event-driven pipelines have no cadence to measure against, so
 * they get no default; a late-load alert there would fire on nothing.
 */
export function defaultFreshnessMinutes(value: ScheduleValue): number | null {
  if (value.schedule_type !== 'cron') return null;
  const form = parseScheduleForm(value.cron_expression);
  // Any expression the form cannot read: 26 hours, a daily job's slack.
  if (!form) return 26 * 60;
  // A monthly job may run on several days, but the gap that matters is the
  // longest one — a full month, plus a day of slack.
  if (form.dayMode === 'monthdays') return 32 * 24 * 60;
  if (form.dayMode === 'weekdays' && form.weekdays.length < 7) return 8 * 24 * 60;
  const runs = runMinutesOfDay(form);
  if (!runs.length) return 26 * 60;
  let longestGap = 0;
  for (let i = 0; i < runs.length; i += 1) {
    const next = i + 1 < runs.length ? runs[i + 1] : runs[0] + 24 * 60;
    longestGap = Math.max(longestGap, next - runs[i]);
  }
  if (form.timeMode === 'fixed') return longestGap + 120;
  const stepMinutes = form.stepUnit === 'minute' ? form.step : form.step * 60;
  return Math.max(longestGap + stepMinutes, 60);
}

export type TranslationFn = ReturnType<typeof useTranslation>['t'];

export function startLabel(form: ScheduleForm): string {
  return `${pad2(form.startHour)}:${pad2(form.stepUnit === 'minute' ? 0 : form.minute)}`;
}

export function endLabel(form: ScheduleForm, hour: number): string {
  return form.stepUnit === 'minute'
    ? `${pad2(hour)}:${pad2(60 - form.step)}`
    : `${pad2(hour)}:${pad2(form.minute)}`;
}

function describeDays(form: ScheduleForm, t: TranslationFn): string {
  if (form.dayMode === 'monthdays') {
    return t('pipelines.wizardV2.step5.sched.desc.onMonthDays', 'hằng tháng vào ngày {{days}}', {
      days: compactMonthDays(
        form.monthDays,
        '–',
        ', ',
        t('pipelines.wizardV2.step5.sched.desc.lastDay', 'cuối tháng'),
      ),
    });
  }
  if (form.dayMode === 'weekdays' && form.weekdays.length < 7) {
    // Collapse runs in calendar order (Mon…Sun) so Mon–Fri reads as a range.
    const ordered = WEEK_ORDER.filter((d) => form.weekdays.includes(d));
    const positions = ordered.map((d) => WEEK_ORDER.indexOf(d));
    const name = (pos: number) => t(`pipelines.wizardV2.step5.weekday.${WEEK_ORDER[pos]}`);
    const parts = compactNumbers(positions, '|', ',')
      .split(',')
      .map((token) => {
        const [a, b] = token.split('|').map(Number);
        return b === undefined ? name(a) : `${name(a)} – ${name(b)}`;
      });
    return t('pipelines.wizardV2.step5.sched.desc.onWeekdays', 'vào {{days}}', {
      days: parts.join(', '),
    });
  }
  return t('pipelines.wizardV2.step5.sched.desc.everyDay', 'mọi ngày');
}

function describeTimes(form: ScheduleForm, t: TranslationFn): string {
  if (form.timeMode === 'fixed') {
    return t('pipelines.wizardV2.step5.sched.desc.fixed', 'Lúc {{times}}', {
      times: uniqueSorted(form.hours).map((h) => `${pad2(h)}:${pad2(form.minute)}`).join(', '),
    });
  }
  const every = form.stepUnit === 'minute'
    ? t('pipelines.wizardV2.step5.sched.minutes', '{{count}} phút', { count: form.step })
    : t('pipelines.wizardV2.step5.sched.hours', '{{count}} giờ', { count: form.step });
  return t('pipelines.wizardV2.step5.sched.desc.repeat', 'Mỗi {{every}} từ {{from}} đến {{to}}', {
    every,
    from: startLabel(form),
    to: endLabel(form, lastRunHour(form.startHour, form.endHour, form.stepUnit === 'minute' ? 1 : form.step)),
  });
}

/** The one-sentence description of a schedule the form can express. */
export function describeScheduleForm(form: ScheduleForm, t: TranslationFn): string {
  return t('pipelines.wizardV2.step5.sched.desc.sentence', '{{time}}, {{days}}.', {
    time: describeTimes(form, t),
    days: describeDays(form, t),
  });
}

