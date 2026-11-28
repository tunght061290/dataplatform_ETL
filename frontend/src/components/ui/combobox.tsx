import { useState } from 'react';
import { Check, ChevronsUpDown, X } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import {
  Command,
  CommandEmpty,
  CommandGroup,
  CommandInput,
  CommandItem,
  CommandList,
} from '@/components/ui/command';
import { Popover, PopoverContent, PopoverTrigger } from '@/components/ui/popover';
import { cn } from '@/lib/utils';

export interface ComboboxOption {
  value: string;
  label: string;
  /** Optional sublabel rendered muted next to label. */
  hint?: string;
}

export interface ComboboxProps {
  options: ComboboxOption[];
  value: string | null;
  onChange: (value: string | null) => void;
  placeholder?: string;
  searchPlaceholder?: string;
  emptyText?: string;
  className?: string;
  triggerClassName?: string;
  /** Show a clear-X when a value is selected. Defaults true. */
  clearable?: boolean;
  disabled?: boolean;
}

/**
 * Searchable single-select. Use as a drop-in replacement for `<Select>`
 * when the option list is long (>10) or users want to filter by typing.
 */
export function Combobox({
  options,
  value,
  onChange,
  placeholder,
  searchPlaceholder,
  emptyText,
  className,
  triggerClassName,
  clearable = true,
  disabled = false,
}: ComboboxProps) {
  const { t } = useTranslation();
  const [open, setOpen] = useState(false);
  const selected = options.find((o) => o.value === value) ?? null;

  return (
    <div className={cn('relative inline-block w-full', className)}>
      <Popover open={open} onOpenChange={setOpen}>
        <PopoverTrigger asChild>
          <Button
            type="button"
            variant="outline"
            role="combobox"
            disabled={disabled}
            aria-expanded={open}
            className={cn(
              'w-full justify-between font-normal',
              // room for the clear-X so it never sits on top of the label
              clearable && selected && !disabled && 'pr-14',
              triggerClassName,
            )}
          >
            <span className={cn('truncate', !selected && 'text-muted-foreground')}>
              {selected ? selected.label : (placeholder ?? t('common.select', 'Chọn...'))}
            </span>
            <ChevronsUpDown className="ml-2 h-4 w-4 shrink-0 opacity-50" />
          </Button>
        </PopoverTrigger>
        <PopoverContent
          className="p-0 min-w-[var(--radix-popover-trigger-width)] max-w-[min(560px,calc(100vw-2rem))]"
          align="start"
        >
          <Command>
            <CommandInput placeholder={searchPlaceholder ?? t('common.search', 'Tìm kiếm...')} />
            <CommandList>
              <CommandEmpty>{emptyText ?? t('common.noResults', 'Không có kết quả')}</CommandEmpty>
              <CommandGroup>
                {options.map((o) => (
                  <CommandItem
                    key={o.value}
                    value={`${o.label} ${o.value} ${o.hint ?? ''}`}
                    onSelect={() => {
                      onChange(o.value === value ? null : o.value);
                      setOpen(false);
                    }}
                  >
                    <Check
                      className={cn(
                        'mr-2 mt-0.5 h-4 w-4 shrink-0',
                        value === o.value ? 'opacity-100' : 'opacity-0',
                      )}
                    />
                    <div className="flex min-w-0 flex-1 flex-col">
                      {/* Mono only for identifier-like labels (tables, columns);
                          names/sentences read better in the UI font. */}
                      <span className={cn('text-sm whitespace-nowrap', /^[\w.$#:-]+$/.test(o.label) && 'font-mono')}>
                        {o.label}
                      </span>
                      {o.hint && (
                        <span className="text-xs text-muted-foreground whitespace-nowrap">
                          {o.hint}
                        </span>
                      )}
                    </div>
                  </CommandItem>
                ))}
              </CommandGroup>
            </CommandList>
          </Command>
        </PopoverContent>
      </Popover>
      {clearable && selected && !disabled && (
        <button
          type="button"
          onClick={(e) => {
            e.stopPropagation();
            onChange(null);
          }}
          aria-label={t('common.clear', 'Xóa')}
          className="absolute right-9 top-1/2 -translate-y-1/2 rounded-sm p-0.5 text-muted-foreground hover:bg-muted"
        >
          <X className="h-3.5 w-3.5" />
        </button>
      )}
    </div>
  );
}
