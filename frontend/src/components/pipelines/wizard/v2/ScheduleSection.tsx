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

type QuickPresetId = 'manual' | 'hourly' | 'daily' | 'custom' | 'event';
type CustomMode = 'interval' | 'daily' | 'weekly' | 'monthly' | 'advanced';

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
  { id: 'hourly', cron: '0 * * * *', type: 'cron' },
  { id: 'daily', cron: '0 2 * * *', type: 'cron' },
  { id: 'custom', cron: null, type: 'cron' },
  { id: 'event', cron: null, type: 'event' },
];

const INTERVAL_HOURS = [1, 2, 3, 4, 6, 8, 12];
const MINUTE_OPTIONS = [0, 15, 30, 45];

interface ParsedSchedule {
  mode: CustomMode;
  minute: number;
  hour: number;
  intervalHours: number;
  weekday: number;
  /** Day-of-month tokens: numbers as strings, plus `L` for the month end. */
  monthDays: string[];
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

function monthlyCron(days: string[], hour: number, minute: number): string {
  const sorted = sortMonthDays(days);
  return `${minute} ${hour} ${(sorted.length ? sorted : ['1']).join(',')} * *`;
}

function parseSchedule(expression: string | null | undefined): ParsedSchedule {
  const cron = (expression ?? '').trim();

  const interval = cron.match(/^(\d{1,2})\s+(?:\*|\*\/(\d{1,2}))\s+\*\s+\*\s+\*$/);
  if (interval) {
    const intervalHours = interval[2] ? safeNumber(interval[2], 1) : 1;
    if (INTERVAL_HOURS.includes(intervalHours)) {
      return {
        mode: 'interval',
        minute: safeNumber(interval[1], 0),
        hour: 2,
        intervalHours,
        weekday: 1,
        monthDays: ['1'],
      };
    }
  }

  const weekly = cron.match(/^(\d{1,2})\s+(\d{1,2})\s+\*\s+\*\s+([0-7])$/);
  if (weekly) {
    return {
      mode: 'weekly',
      minute: safeNumber(weekly[1], 0),
      hour: safeNumber(weekly[2], 2),
      intervalHours: 3,
      weekday: safeNumber(weekly[3], 1) % 7,
      monthDays: ['1'],
    };
  }

  const daily = cron.match(/^(\d{1,2})\s+(\d{1,2})\s+\*\s+\*\s+\*$/);
  if (daily) {
    return {
      mode: 'daily',
      minute: safeNumber(daily[1], 0),
      hour: safeNumber(daily[2], 2),
      intervalHours: 3,
      weekday: 1,
      monthDays: ['1'],
    };
  }

  const monthly = cron.match(
    /^(\d{1,2})\s+(\d{1,2})\s+((?:\d{1,2}|L)(?:,(?:\d{1,2}|L))*)\s+\*\s+\*$/i,
  );
  if (monthly) {
    const days = sortMonthDays(
      monthly[3].split(',').map((day) => (day.toUpperCase() === LAST_DAY ? LAST_DAY : day)),
    );
    if (days.length) {
      return {
        mode: 'monthly',
        minute: safeNumber(monthly[1], 0),
        hour: safeNumber(monthly[2], 2),
        intervalHours: 3,
        weekday: 1,
        monthDays: days,
      };
    }
  }

  return {
    mode: 'advanced',
    minute: 0,
    hour: 2,
    intervalHours: 3,
    weekday: 1,
    monthDays: ['1'],
  };
}

function detectQuickPreset(value: ScheduleValue): QuickPresetId {
  if (value.schedule_type === 'manual') return 'manual';
  if (value.schedule_type === 'event') return 'event';
  const cron = (value.cron_expression ?? '').trim();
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
  if (parsed.mode === 'interval') return Math.max(parsed.intervalHours * 2, 2) * 60;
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
}

type TranslationFn = ReturnType<typeof useTranslation>['t'];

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
    if (parsed.intervalHours === 1) {
      return t(
        'pipelines.wizardV2.step5.scheduleDescription.hourlyAt',
        'Mỗi giờ, vào phút {{minute}}.',
        { minute: pad2(parsed.minute) },
      );
    }
    return t(
      'pipelines.wizardV2.step5.scheduleDescription.everyHours',
      'Mỗi {{hours}} giờ, vào phút {{minute}}.',
      { hours: parsed.intervalHours, minute: pad2(parsed.minute) },
    );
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
    return t(
      'pipelines.wizardV2.step5.scheduleDescription.monthlyOn',
      'Hằng tháng vào ngày {{days}}, lúc {{time}}.',
      {
        days: parsed.monthDays
          .map((day) => (day === LAST_DAY ? lastDay : day))
          .join(', '),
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

export default function ScheduleSection({ value, onChange, excludePipelineId }: Props) {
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
  const monthlyHour = parsed.mode === 'monthly' ? parsed.hour : 2;
  const monthlyMinute = parsed.mode === 'monthly' ? parsed.minute : 0;

  const toggleMonthDay = (day: string) => {
    const next = monthDays.includes(day)
      ? monthDays.filter((item) => item !== day)
      : [...monthDays, day];
    // Every cron needs at least one day; unselecting the last one would emit
    // an invalid expression, so that click does nothing.
    if (!next.length) return;
    updateCron(monthlyCron(next, monthlyHour, monthlyMinute));
  };

  const friendlyDescription = describeScheduleValue(value, t);

  return (
    <div className="space-y-4">
      <div>
        <Label className="text-sm font-medium">
          {t('pipelines.wizardV2.step5.schedulePresets')}
        </Label>
        <div className="mt-2 flex flex-wrap gap-2">
          {QUICK_PRESETS.map((preset) => {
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
                {t(`pipelines.wizardV2.step5.schedulePreset.${preset.id}`)}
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
                  {t('pipelines.wizardV2.step5.customMode.interval', 'Theo chu kỳ — mỗi N giờ')}
                </option>
                <option value="daily">
                  {t('pipelines.wizardV2.step5.customMode.daily', 'Hằng ngày — chọn giờ')}
                </option>
                <option value="weekly">
                  {t('pipelines.wizardV2.step5.customMode.weekly', 'Hằng tuần — chọn thứ và giờ')}
                </option>
                <option value="monthly">
                  {t('pipelines.wizardV2.step5.customMode.monthly', 'Hằng tháng — chọn ngày và giờ')}
                </option>
                <option value="advanced">
                  {t('pipelines.wizardV2.step5.customMode.advanced', 'Cron nâng cao')}
                </option>
              </select>
              <ChevronDown className="pointer-events-none absolute right-2.5 top-2.5 h-4 w-4 text-muted-foreground" />
            </div>
          </label>

          {customMode === 'interval' && (
            <div className="grid gap-3 sm:grid-cols-2">
              <label className="space-y-1.5">
                <span className="block text-xs font-medium">
                  {t('pipelines.wizardV2.step5.everyHoursLabel', 'Chạy mỗi')}
                </span>
                <select
                  data-testid="schedule-interval-hours"
                  value={parsed.mode === 'interval' ? parsed.intervalHours : 3}
                  onChange={(event) => {
                    const hours = Number(event.target.value);
                    const minute = parsed.mode === 'interval' ? parsed.minute : 0;
                    updateCron(`${minute} ${hours === 1 ? '*' : `*/${hours}`} * * *`);
                  }}
                  className="h-9 w-full rounded-md border bg-background px-3 text-sm"
                >
                  {INTERVAL_HOURS.map((hours) => (
                    <option key={hours} value={hours}>
                      {t('pipelines.wizardV2.step5.hoursOption', '{{count}} giờ', { count: hours })}
                    </option>
                  ))}
                </select>
              </label>
              <label className="space-y-1.5">
                <span className="block text-xs font-medium">
                  {t('pipelines.wizardV2.step5.minuteOffsetLabel', 'Chạy vào phút')}
                </span>
                <select
                  data-testid="schedule-minute-offset"
                  value={parsed.mode === 'interval' ? parsed.minute : 0}
                  onChange={(event) => {
                    const minute = Number(event.target.value);
                    const hours = parsed.mode === 'interval' ? parsed.intervalHours : 3;
                    updateCron(`${minute} ${hours === 1 ? '*' : `*/${hours}`} * * *`);
                  }}
                  className="h-9 w-full rounded-md border bg-background px-3 text-sm"
                >
                  {MINUTE_OPTIONS.map((minute) => (
                    <option key={minute} value={minute}>{pad2(minute)}</option>
                  ))}
                </select>
              </label>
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
              <div className="space-y-1.5">
                <span className="block text-xs font-medium">
                  {t('pipelines.wizardV2.step5.monthDaysLabel', 'Ngày trong tháng')}
                </span>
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
                            'h-8 w-9 rounded-md border text-xs transition-colors',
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
                <button
                  type="button"
                  onClick={() => toggleMonthDay(LAST_DAY)}
                  aria-pressed={monthDays.includes(LAST_DAY)}
                  className={cn(
                    'mt-1 rounded-md border px-3 py-1.5 text-xs transition-colors',
                    monthDays.includes(LAST_DAY)
                      ? 'border-primary bg-primary/10 font-medium text-primary'
                      : 'bg-card text-muted-foreground hover:bg-accent/40',
                  )}
                >
                  {t('pipelines.wizardV2.step5.monthlyLastDayButton', 'Ngày cuối tháng')}
                </button>
                <p className="text-[11px] text-muted-foreground">
                  {t(
                    'pipelines.wizardV2.step5.monthlyLastDayHint',
                    '“Ngày cuối tháng” tự đúng cho tháng 28, 30 hay 31 ngày.',
                  )}
                </p>
              </div>
              <label className="block max-w-xs space-y-1.5">
                <span className="block text-xs font-medium">
                  {t('pipelines.wizardV2.step5.runTimeLabel', 'Giờ chạy')}
                </span>
                <Input
                  data-testid="schedule-monthly-time"
                  type="time"
                  value={`${pad2(monthlyHour)}:${pad2(monthlyMinute)}`}
                  onChange={(event) => {
                    // A cleared time box gives '' → split → [NaN]: the cron became
                    // "undefined 0 * * *". Ignore until a full HH:MM is present.
                    if (!/^\d{1,2}:\d{2}$/.test(event.target.value)) return;
                    const [hour, minute] = event.target.value.split(':').map(Number);
                    updateCron(monthlyCron(monthDays, hour, minute));
                  }}
                  className="max-w-[180px]"
                />
              </label>
            </div>
          )}

          {customMode === 'advanced' && (
            <div className="space-y-1.5">
              <Label htmlFor="pipeline-cron-expression" className="text-xs">
                {t('pipelines.wizardV2.step5.advancedCronLabel', 'Biểu thức Cron')}
              </Label>
              <Input
                id="pipeline-cron-expression"
                data-testid="schedule-cron-input"
                value={value.cron_expression ?? ''}
                onChange={(event) => updateCron(event.target.value)}
                placeholder="0 9 * * 1-5"
                className={cn(
                  'max-w-sm font-mono text-xs',
                  cronCheck && !cronCheck.valid && value.cron_expression?.trim()
                    ? 'border-destructive focus-visible:ring-destructive/40'
                    : '',
                )}
              />
              <p className="text-[11px] text-muted-foreground">
                {t(
                  'pipelines.wizardV2.step5.advancedCronHint',
                  'Chỉ dùng khi các lựa chọn phía trên chưa đáp ứng. Thứ tự: phút, giờ, ngày, tháng, thứ.',
                )}
              </p>
              {cronCheck && !cronCheck.valid && value.cron_expression?.trim() && (
                <p className="flex items-start gap-1.5 text-[11px] text-destructive">
                  <XCircle className="mt-0.5 h-3 w-3 shrink-0" />
                  <span>{cronCheck.error}</span>
                </p>
              )}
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
      <div className="max-w-2xl rounded-md border bg-muted/30 px-3 py-2 text-xs text-muted-foreground">
        {t('pipelines.wizardV2.step5.manualRetryPolicy')}
      </div>
    </div>
  );
}
