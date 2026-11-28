import { useState } from 'react';
import { format } from 'date-fns';
import { vi as viLocale, enUS } from 'date-fns/locale';
import { Calendar as CalendarIcon, X } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import type { DateRange } from 'react-day-picker';
import { Button } from '@/components/ui/button';
import { Calendar } from '@/components/ui/calendar';
import { Popover, PopoverContent, PopoverTrigger } from '@/components/ui/popover';
import { cn } from '@/lib/utils';

export interface DateRangePickerProps {
  value: DateRange | undefined;
  onChange: (range: DateRange | undefined) => void;
  placeholder?: string;
  className?: string;
  align?: 'start' | 'center' | 'end';
}

export function DateRangePicker({
  value,
  onChange,
  placeholder,
  className,
  align = 'start',
}: DateRangePickerProps) {
  const { t, i18n } = useTranslation();
  const [open, setOpen] = useState(false);
  const locale = i18n.language === 'vi' ? viLocale : enUS;
  // Two months do not fit a phone screen — show one below 640px.
  const narrow = typeof window !== 'undefined' && window.matchMedia?.('(max-width: 639px)').matches;
  const fmt = i18n.language === 'vi' ? 'dd/MM/yyyy' : 'MMM d, yyyy';

  const display = (() => {
    if (!value?.from) return placeholder ?? t('common.pickDateRange', 'Chọn khoảng ngày');
    if (value.to) {
      return `${format(value.from, fmt, { locale })} – ${format(value.to, fmt, { locale })}`;
    }
    return format(value.from, fmt, { locale });
  })();

  return (
    <div className={cn('relative', className)}>
      <Popover open={open} onOpenChange={setOpen}>
        <PopoverTrigger asChild>
          <Button
            type="button"
            variant="outline"
            className={cn(
              'w-full justify-start text-left font-normal',
              !value?.from && 'text-muted-foreground',
            )}
          >
            <CalendarIcon className="mr-2 h-4 w-4" />
            <span className="truncate">{display}</span>
          </Button>
        </PopoverTrigger>
        <PopoverContent className="w-auto p-0" align={align}>
          <Calendar
            mode="range"
            selected={value}
            onSelect={onChange}
            locale={locale}
            numberOfMonths={narrow ? 1 : 2}
            defaultMonth={value?.from}
          />
          <div className="flex justify-end gap-2 border-t p-2">
            <Button
              variant="ghost"
              size="sm"
              onClick={() => {
                onChange(undefined);
                setOpen(false);
              }}
            >
              {t('common.clear', 'Xóa')}
            </Button>
            <Button size="sm" onClick={() => setOpen(false)}>
              {t('common.done', 'Xong')}
            </Button>
          </div>
        </PopoverContent>
      </Popover>
      {value?.from && (
        <button
          type="button"
          onClick={() => onChange(undefined)}
          aria-label={t('common.clear', 'Xóa')}
          className="absolute right-2 top-1/2 -translate-y-1/2 rounded-sm p-0.5 text-muted-foreground hover:bg-muted"
        >
          <X className="h-3.5 w-3.5" />
        </button>
      )}
    </div>
  );
}
