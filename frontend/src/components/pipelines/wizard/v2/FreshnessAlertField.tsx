import { useTranslation } from 'react-i18next';

import { NumericInput } from '@/components/ui/numeric-input';
import { defaultFreshnessMinutes, type ScheduleValue } from './ScheduleSection';

// [2026-09-07] Late-load alerting, asked where the cadence is decided.
//
// This threshold used to live on the pipeline detail page as an empty box
// labelled "Ngưỡng chưa cập nhật (phút)", below a readiness panel. Nobody
// filled it in: every pipeline on this deployment had it unset, so the
// freshness sensor that runs every 5 minutes never had a single threshold to
// check. A monitoring feature that defaults to off and asks for raw minutes
// is a monitoring feature that does not exist.
//
// So it moves next to the schedule and arrives pre-answered. Fivetran,
// Airbyte and dbt all express this as a duration against the expected
// cadence rather than a bare number, and all three turn alerting on by
// default — the operator's job is to disagree, not to discover the feature.

type Unit = 'hours' | 'days';

/** Show the coarsest unit the value divides into, so 1560 reads as 26 hours. */
export function splitMinutes(minutes: number): { amount: number; unit: Unit } {
  if (minutes % (24 * 60) === 0) return { amount: minutes / (24 * 60), unit: 'days' };
  return { amount: Math.max(1, Math.round(minutes / 60)), unit: 'hours' };
}

function toMinutes(amount: number, unit: Unit): number {
  return unit === 'days' ? amount * 24 * 60 : amount * 60;
}

interface Props {
  /** Minutes, or null when the alert is off. */
  value: number | null;
  onChange: (value: number | null) => void;
  /** Where the pre-filled default comes from. */
  schedule: ScheduleValue;
}

export function FreshnessAlertField({ value, onChange, schedule }: Props) {
  const { t } = useTranslation();
  const enabled = value !== null;
  // A manual or event-driven pipeline has no cadence, so the box would have
  // nothing to pre-fill; fall back to a day rather than showing an empty one.
  const fallback = defaultFreshnessMinutes(schedule) ?? 24 * 60;
  const { amount, unit } = splitMinutes(value ?? fallback);

  return (
    <div className="space-y-1.5">
      <label className="flex flex-wrap items-center gap-x-2 gap-y-1.5 text-sm">
        <input
          type="checkbox"
          checked={enabled}
          data-testid="freshness-alert-enabled"
          onChange={(event) => onChange(event.target.checked ? fallback : null)}
          className="h-4 w-4 shrink-0 rounded border-input"
        />
        <span>{t('pipelines.wizardV2.settings.freshnessPrefix', 'Báo cho tôi nếu quá')}</span>
        <NumericInput
          integer
          min={1}
          max={unit === 'days' ? 365 : 8760}
          emptyValue={amount}
          value={amount}
          disabled={!enabled}
          data-testid="freshness-alert-amount"
          aria-label={t('pipelines.wizardV2.settings.freshnessAmount', 'Thời lượng')}
          onValueChange={(parsed) => {
            if (parsed === null || parsed < 1) return;
            onChange(toMinutes(parsed, unit));
          }}
          className="h-8 w-20 shrink-0"
        />
        <select
          value={unit}
          disabled={!enabled}
          data-testid="freshness-alert-unit"
          aria-label={t('pipelines.wizardV2.settings.freshnessUnit', 'Đơn vị')}
          onChange={(event) => onChange(toMinutes(amount, event.target.value as Unit))}
          className="h-8 shrink-0 rounded-md border bg-background px-2 text-sm disabled:opacity-50"
        >
          <option value="hours">{t('pipelines.wizardV2.settings.freshnessHours', 'giờ')}</option>
          <option value="days">{t('pipelines.wizardV2.settings.freshnessDays', 'ngày')}</option>
        </select>
        <span>
          {t('pipelines.wizardV2.settings.freshnessSuffix', 'mà chưa nạp xong')}
        </span>
      </label>
      <p className="text-xs text-muted-foreground">
        {t(
          'pipelines.wizardV2.settings.freshnessHint',
          'Tính từ lần nạp thành công gần nhất của bảng chậm nhất, kiểm tra mỗi 5 phút khi pipeline đang bật. Cảnh báo gửi vào hộp thư trong ứng dụng.',
        )}
      </p>
    </div>
  );
}
