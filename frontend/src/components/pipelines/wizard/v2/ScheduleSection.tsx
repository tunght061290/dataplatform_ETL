import { useMemo, useState, type ReactNode } from 'react';
import { useQuery } from '@tanstack/react-query';
import api from '@/lib/api';
import { useTranslation } from 'react-i18next';
import { CheckCircle2, XCircle } from 'lucide-react';
import { Input } from '@/components/ui/input';
import { cn } from '@/lib/utils';
import { APP_TIMEZONE } from '@/lib/formatters';
import type { ScheduleType } from '@/types/pipeline';

import {
  DEFAULT_CRON,
  FIVE_MINUTES,
  FORM_DEFAULTS,
  HOURS,
  LAST_DAY,
  STEP_HOURS,
  STEP_MINUTES,
  WEEK_ORDER,
  WORK_WEEK,
  buildScheduleCron,
  describeScheduleForm,
  endLabel,
  lastRunHour,
  pad2,
  parseScheduleForm,
  sortMonthDays,
  startLabel,
  uniqueSorted,
  type DayMode,
  type ScheduleForm,
  type ScheduleValue,
  type StepUnit,
  type TimeMode,
  type TranslationFn,
} from './scheduleForm';
import { checkCron } from '@/lib/cron';

export {
  defaultFreshnessMinutes,
  defaultSchedule,
  type ScheduleValue,
} from './scheduleForm';

export function describeScheduleValue(value: ScheduleValue, t: TranslationFn): string {
  if (value.schedule_type === 'event') return t('batchOps.eventHelp');
  if (value.schedule_type === 'manual') {
    return t(
      'pipelines.wizardV2.step5.scheduleDescription.manual',
      'Chỉ chạy khi bạn bấm “Chạy ngay”.',
    );
  }
  const form = parseScheduleForm(value.cron_expression);
  if (form) return describeScheduleForm(form, t);
  const cronCheck = checkCron(value.cron_expression);
  return cronCheck.valid
    ? cronCheck.description ?? ''
    : t('pipelines.wizardV2.step5.scheduleDescription.invalid', 'Lịch chưa hợp lệ.');
}

const chipClass = (active: boolean) =>
  cn(
    'rounded-md border text-xs transition-colors',
    active
      ? 'border-primary bg-primary/10 font-medium text-primary'
      : 'bg-card text-muted-foreground hover:bg-accent/40',
  );

function Choice<T extends string>({
  value,
  options,
  onChange,
  testId,
}: {
  value: T;
  options: { value: T; label: string }[];
  onChange: (value: T) => void;
  testId: string;
}) {
  return (
    <div data-testid={testId} className="flex flex-wrap gap-1.5">
      {options.map((option) => (
        <button
          key={option.value}
          type="button"
          aria-pressed={value === option.value}
          onClick={() => onChange(option.value)}
          className={cn(chipClass(value === option.value), 'px-3 py-1.5')}
        >
          {option.label}
        </button>
      ))}
    </div>
  );
}

function Row({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div className="grid gap-2 sm:grid-cols-[7.5rem_minmax(0,1fr)] sm:items-start">
      <span className="text-xs font-medium sm:pt-1.5">{label}</span>
      <div className="min-w-0 space-y-2">{children}</div>
    </div>
  );
}

interface Props {
  value: ScheduleValue;
  excludePipelineId?: string;
  onChange: (v: ScheduleValue) => void;
  /** A screen that only stores a cron (Settings → Quét nguồn): the same
   *  days/times form, without the manual / after-another-pipeline choice and
   *  without the pipeline retry note. `value.schedule_type` must be 'cron'. */
  cronOnly?: boolean;
  /** Heading of a cron-only form (the pipeline form asks "Khi nào chạy?"). */
  label?: string;
}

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
  const form = value.schedule_type === 'cron' ? parseScheduleForm(value.cron_expression) : null;
  const [cronOpen, setCronOpen] = useState(false);
  // An expression the form cannot say opens straight in the cron box.
  const showCron = value.schedule_type === 'cron' && (cronOpen || !form);

  const cronCheck = useMemo(() => {
    if (value.schedule_type !== 'cron') return null;
    return checkCron(value.cron_expression);
  }, [value.schedule_type, value.cron_expression]);

  const preview = useQuery<{ timezone: string; occurrences: string[] }>({
    queryKey: ['batch-schedule-preview', value.cron_expression],
    enabled: value.schedule_type === 'cron' && !!cronCheck?.valid,
    queryFn: async () => (await api.post('/pipelines/schedule-preview', { cron_expression: value.cron_expression })).data,
    staleTime: 30000, retry: 1,
  });

  const setCron = (cron: string) => onChange({ ...value, schedule_type: 'cron', cron_expression: cron });
  const patch = (next: Partial<ScheduleForm>) => {
    if (!form) return;
    setCron(buildScheduleCron({ ...form, ...next }));
  };

  const pickKind = (kind: ScheduleType) => {
    if (kind === value.schedule_type) return;
    if (kind === 'cron') {
      setCronOpen(false);
      onChange({ ...value, schedule_type: 'cron', cron_expression: DEFAULT_CRON });
      return;
    }
    onChange({ ...value, schedule_type: kind, cron_expression: null });
  };

  const pickDayMode = (dayMode: DayMode) => {
    if (!form) return;
    patch({
      dayMode,
      weekdays: form.weekdays.length ? form.weekdays : WORK_WEEK,
      monthDays: form.monthDays.length ? form.monthDays : ['1'],
    });
  };

  const pickTimeMode = (timeMode: TimeMode) => {
    if (!form || timeMode === form.timeMode) return;
    if (timeMode === 'fixed') {
      patch({ timeMode, minute: 0, hours: FORM_DEFAULTS.hours });
    } else {
      patch({ timeMode, stepUnit: 'minute', step: 30, minute: 0, startHour: 0, endHour: 23 });
    }
  };

  const pickStep = (raw: string) => {
    if (!form) return;
    const unit: StepUnit = raw.endsWith('m') ? 'minute' : 'hour';
    const step = Number(raw.replace(/[mh]$/, ''));
    const minute = unit === 'minute' ? 0 : form.stepUnit === 'hour' ? form.minute : 0;
    // Keep the operator's window: the end snaps to the last run the new step reaches.
    // A window that ran to the end of the day keeps doing so; otherwise
    // 3 h → 4 h → 3 h would shrink it (21:00 → 20:00 → 18:00).
    const oldStepHours = form.stepUnit === 'minute' ? 1 : form.step;
    const bound = form.endHour + oldStepHours > 23 ? 23 : form.endHour;
    let endHour = unit === 'minute' ? bound : lastRunHour(form.startHour, bound, step);
    if (unit === 'hour' && endHour === form.startHour) {
      endHour = lastRunHour(form.startHour, 23, step);
    }
    patch({ stepUnit: unit, step, minute, endHour });
  };

  const pickStart = (startHour: number, minute?: number) => {
    if (!form) return;
    const step = form.stepUnit === 'minute' ? 1 : form.step;
    let endHour = lastRunHour(startHour, Math.max(startHour, form.endHour), step);
    // One run a day on an hour step reads back as a fixed time and would flip
    // the form; stretch the window to the end of the day instead.
    if (form.stepUnit === 'hour' && endHour === startHour) {
      endHour = lastRunHour(startHour, 23, step);
    }
    patch({ startHour, endHour, ...(minute === undefined ? {} : { minute }) });
  };

  const toggleWeekday = (day: number) => {
    if (!form) return;
    const next = form.weekdays.includes(day)
      ? form.weekdays.filter((d) => d !== day)
      : [...form.weekdays, day];
    if (next.length) patch({ weekdays: next });
  };

  const toggleMonthDay = (day: string) => {
    if (!form) return;
    const next = form.monthDays.includes(day)
      ? form.monthDays.filter((d) => d !== day)
      : [...form.monthDays, day];
    if (next.length) patch({ monthDays: sortMonthDays(next) });
  };

  const toggleHour = (hour: number) => {
    if (!form) return;
    const next = form.hours.includes(hour)
      ? form.hours.filter((h) => h !== hour)
      : [...form.hours, hour];
    if (next.length) patch({ hours: uniqueSorted(next) });
  };

  const backToForm = () => {
    setCronOpen(false);
    if (!parseScheduleForm(value.cron_expression)) setCron(DEFAULT_CRON);
  };

  const endChoices = form
    ? (() => {
        const step = form.stepUnit === 'minute' ? 1 : form.step;
        const out: number[] = [];
        for (let h = form.startHour; h <= 23; h += step) out.push(h);
        // On an hour step the first hour as the last is a single fixed run —
        // the other mode says that; offer it only when nothing else fits.
        return form.stepUnit === 'hour' && out.length > 1 ? out.slice(1) : out;
      })()
    : [];
  const minuteChoices = form && !FIVE_MINUTES.includes(form.minute)
    ? uniqueSorted([...FIVE_MINUTES, form.minute])
    : FIVE_MINUTES;

  const friendlyDescription = describeScheduleValue(value, t);
  const invalid = value.schedule_type === 'cron' && cronCheck !== null && !cronCheck.valid;

  return (
    <div className="space-y-4">
      {cronOnly ? (
        label && <p className="text-sm font-medium">{label}</p>
      ) : (
        <Row label={t('pipelines.wizardV2.step5.sched.kindLabel', 'Khi nào chạy?')}>
          <Choice<ScheduleType>
            testId="schedule-kind"
            value={value.schedule_type}
            onChange={pickKind}
            options={[
              { value: 'manual', label: t('pipelines.wizardV2.step5.sched.kind.manual', 'Chạy tay') },
              { value: 'cron', label: t('pipelines.wizardV2.step5.sched.kind.cron', 'Theo lịch') },
              { value: 'event', label: t('pipelines.wizardV2.step5.sched.kind.event', 'Sau pipeline khác') },
            ]}
          />
        </Row>
      )}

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

      {value.schedule_type === 'cron' && (
        <div className="space-y-4 rounded-md border bg-card p-3">
          {!showCron && form && (
            <>
              <Row label={t('pipelines.wizardV2.step5.sched.daysLabel', 'Ngày chạy')}>
                <Choice<DayMode>
                  testId="schedule-day-mode"
                  value={form.dayMode}
                  onChange={pickDayMode}
                  options={[
                    { value: 'every', label: t('pipelines.wizardV2.step5.sched.dayMode.every', 'Mỗi ngày') },
                    { value: 'weekdays', label: t('pipelines.wizardV2.step5.sched.dayMode.weekdays', 'Chọn thứ') },
                    { value: 'monthdays', label: t('pipelines.wizardV2.step5.sched.dayMode.monthdays', 'Chọn ngày trong tháng') },
                  ]}
                />
                {form.dayMode === 'weekdays' && (
                  <div data-testid="schedule-weekdays" className="flex flex-wrap gap-1">
                    {WEEK_ORDER.map((day) => (
                      <button
                        key={day}
                        type="button"
                        aria-pressed={form.weekdays.includes(day)}
                        aria-label={t(`pipelines.wizardV2.step5.weekday.${day}`)}
                        onClick={() => toggleWeekday(day)}
                        className={cn(chipClass(form.weekdays.includes(day)), 'h-8 w-10')}
                      >
                        {t(`pipelines.wizardV2.step5.sched.weekdayShort.${day}`)}
                      </button>
                    ))}
                  </div>
                )}
                {form.dayMode === 'monthdays' && (
                  <div className="space-y-1.5">
                    <div className="flex flex-wrap gap-1.5">
                      {[10, 15].map((n) => (
                        <button
                          key={n}
                          type="button"
                          onClick={() => patch({ monthDays: Array.from({ length: n }, (_, i) => String(i + 1)) })}
                          className="rounded-md border bg-background px-2.5 py-1 text-xs text-muted-foreground transition-colors hover:bg-accent/50 hover:text-foreground"
                        >
                          {t('pipelines.wizardV2.step5.sched.monthFirstDays', 'Ngày 1–{{n}}', { n })}
                        </button>
                      ))}
                    </div>
                    <div data-testid="schedule-month-days" className="grid w-fit grid-cols-7 gap-1">
                      {Array.from({ length: 31 }, (_, i) => String(i + 1)).map((day) => (
                        <button
                          key={day}
                          type="button"
                          aria-pressed={form.monthDays.includes(day)}
                          onClick={() => toggleMonthDay(day)}
                          className={cn(chipClass(form.monthDays.includes(day)), 'h-8 w-8 sm:w-9')}
                        >
                          {day}
                        </button>
                      ))}
                      <button
                        type="button"
                        data-testid="schedule-month-last-day"
                        aria-pressed={form.monthDays.includes(LAST_DAY)}
                        onClick={() => toggleMonthDay(LAST_DAY)}
                        className={cn(chipClass(form.monthDays.includes(LAST_DAY)), 'col-span-4 h-8 px-2')}
                      >
                        {t('pipelines.wizardV2.step5.sched.lastDay', 'Cuối tháng')}
                      </button>
                    </div>
                    <p className="text-[11px] text-muted-foreground">
                      {t('pipelines.wizardV2.step5.sched.lastDayHint', '“Cuối tháng” tự đúng cho tháng 28, 30 hay 31 ngày.')}
                    </p>
                  </div>
                )}
              </Row>

              <Row label={t('pipelines.wizardV2.step5.sched.timesLabel', 'Giờ chạy')}>
                <Choice<TimeMode>
                  testId="schedule-time-mode"
                  value={form.timeMode}
                  onChange={pickTimeMode}
                  options={[
                    { value: 'fixed', label: t('pipelines.wizardV2.step5.sched.timeMode.fixed', 'Giờ cố định') },
                    { value: 'repeat', label: t('pipelines.wizardV2.step5.sched.timeMode.repeat', 'Lặp lại trong ngày') },
                  ]}
                />
                {form.timeMode === 'repeat' ? (
                  <div className="flex flex-wrap items-center gap-2 text-xs">
                    <span>{t('pipelines.wizardV2.step5.sched.every', 'Mỗi')}</span>
                    <select
                      data-testid="schedule-step"
                      aria-label={t('pipelines.wizardV2.step5.sched.every', 'Mỗi')}
                      value={`${form.step}${form.stepUnit === 'minute' ? 'm' : 'h'}`}
                      onChange={(event) => pickStep(event.target.value)}
                      className="h-8 rounded-md border bg-background px-2 text-xs"
                    >
                      <optgroup label={t('pipelines.wizardV2.step5.sched.groupMinutes', 'Theo phút')}>
                        {STEP_MINUTES.map((n) => (
                          <option key={`${n}m`} value={`${n}m`}>
                            {t('pipelines.wizardV2.step5.sched.minutes', '{{count}} phút', { count: n })}
                          </option>
                        ))}
                      </optgroup>
                      <optgroup label={t('pipelines.wizardV2.step5.sched.groupHours', 'Theo giờ')}>
                        {STEP_HOURS.map((n) => (
                          <option key={`${n}h`} value={`${n}h`}>
                            {t('pipelines.wizardV2.step5.sched.hours', '{{count}} giờ', { count: n })}
                          </option>
                        ))}
                      </optgroup>
                    </select>
                    <span>{t('pipelines.wizardV2.step5.sched.from', 'từ')}</span>
                    {form.stepUnit === 'minute' ? (
                      <select
                        data-testid="schedule-start"
                        aria-label={t('pipelines.wizardV2.step5.sched.fromLabel', 'Lần chạy đầu')}
                        value={form.startHour}
                        onChange={(event) => pickStart(Number(event.target.value))}
                        className="h-8 rounded-md border bg-background px-2 text-xs"
                      >
                        {HOURS.map((h) => <option key={h} value={h}>{`${pad2(h)}:00`}</option>)}
                      </select>
                    ) : (
                      <Input
                        data-testid="schedule-start-time"
                        aria-label={t('pipelines.wizardV2.step5.sched.fromLabel', 'Lần chạy đầu')}
                        type="time"
                        value={startLabel(form)}
                        onChange={(event) => {
                          // A cleared time box gives '' — wait for a full HH:MM.
                          const match = event.target.value.match(/^(\d{1,2}):(\d{2})$/);
                          if (match) pickStart(Number(match[1]), Number(match[2]));
                        }}
                        className="h-8 w-[7.5rem] text-xs"
                      />
                    )}
                    <span>{t('pipelines.wizardV2.step5.sched.to', 'đến')}</span>
                    <select
                      data-testid="schedule-end"
                      aria-label={t('pipelines.wizardV2.step5.sched.toLabel', 'Lần chạy cuối')}
                      value={form.endHour}
                      onChange={(event) => patch({ endHour: Number(event.target.value) })}
                      className="h-8 rounded-md border bg-background px-2 text-xs"
                    >
                      {endChoices.map((h) => <option key={h} value={h}>{endLabel(form, h)}</option>)}
                    </select>
                  </div>
                ) : (
                  <div className="space-y-1.5">
                    <div data-testid="schedule-fixed-hours" className="flex flex-wrap gap-1">
                      {HOURS.map((h) => (
                        <button
                          key={h}
                          type="button"
                          aria-pressed={form.hours.includes(h)}
                          onClick={() => toggleHour(h)}
                          className={cn(chipClass(form.hours.includes(h)), 'h-8 w-[3.25rem] tabular-nums')}
                        >
                          {`${pad2(h)}:${pad2(form.minute)}`}
                        </button>
                      ))}
                    </div>
                    <div className="flex flex-wrap items-center gap-2 text-[11px] text-muted-foreground">
                      <span>{t('pipelines.wizardV2.step5.sched.fixedHint', 'Bấm chọn 1 hoặc nhiều giờ. Đổi phút cho tất cả:')}</span>
                      <select
                        data-testid="schedule-fixed-minute"
                        aria-label={t('pipelines.wizardV2.step5.sched.minuteLabel', 'Phút')}
                        value={form.minute}
                        onChange={(event) => patch({ minute: Number(event.target.value) })}
                        className="h-7 rounded-md border bg-background px-1.5 text-xs text-foreground"
                      >
                        {minuteChoices.map((m) => <option key={m} value={m}>{`:${pad2(m)}`}</option>)}
                      </select>
                    </div>
                  </div>
                )}
              </Row>
            </>
          )}

          {showCron && (
            <div className="space-y-1.5">
              <label htmlFor="pipeline-cron-expression" className="block text-xs font-medium">
                {t('pipelines.wizardV2.step5.sched.cronLabel', 'Biểu thức cron (phút giờ ngày tháng thứ)')}
              </label>
              <Input
                id="pipeline-cron-expression"
                data-testid="schedule-cron-input"
                value={value.cron_expression ?? ''}
                onChange={(event) => setCron(event.target.value)}
                placeholder="0 7 * * 1-5"
                className={cn(
                  'max-w-sm font-mono text-xs',
                  invalid && value.cron_expression?.trim() ? 'border-destructive focus-visible:ring-destructive/40' : '',
                )}
              />
              {invalid && value.cron_expression?.trim() ? (
                <p className="flex items-start gap-1.5 text-[11px] text-destructive">
                  <XCircle className="mt-0.5 h-3 w-3 shrink-0" />
                  <span>{cronCheck?.error}</span>
                </p>
              ) : (
                <p className="text-[11px] text-muted-foreground">
                  {t('pipelines.wizardV2.step5.sched.cronHint', 'Ví dụ: 0 7 * * 1-5 = 07:00 từ Thứ 2 đến Thứ 6.')}
                </p>
              )}
              {!form && (
                <p className="text-[11px] text-muted-foreground">
                  {t('pipelines.wizardV2.step5.sched.cronNotForm', 'Lịch này không chọn được bằng form. Bấm “Chọn bằng form” sẽ đặt lại thành 02:00 mỗi ngày.')}
                </p>
              )}
            </div>
          )}

          <button
            type="button"
            data-testid="schedule-cron-toggle"
            onClick={() => (showCron ? backToForm() : setCronOpen(true))}
            className="text-[11px] text-primary underline-offset-2 hover:underline"
          >
            {showCron
              ? t('pipelines.wizardV2.step5.sched.formLink', '‹ Chọn bằng form')
              : t('pipelines.wizardV2.step5.sched.cronLink', 'Nhập cron trực tiếp ›')}
          </button>
        </div>
      )}

      <div
        data-testid="schedule-friendly-preview"
        className={cn(
          'flex items-start gap-2 rounded-md border px-3 py-2.5 text-xs',
          invalid ? 'border-destructive/40 bg-destructive/5' : 'border-primary/20 bg-primary/5',
        )}
      >
        {invalid ? (
          <XCircle className="mt-0.5 h-4 w-4 shrink-0 text-destructive" />
        ) : (
          <CheckCircle2 className="mt-0.5 h-4 w-4 shrink-0 text-success" />
        )}
        <div>
          <div className="font-medium text-foreground">{friendlyDescription}</div>
          {value.schedule_type === 'cron' && cronCheck?.valid && !showCron && (
            // Showing the expression the form just produced is how an operator
            // learns the syntax for the day they need something it cannot say.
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
