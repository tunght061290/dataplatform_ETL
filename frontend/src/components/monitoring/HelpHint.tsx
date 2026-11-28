import { useTranslation } from 'react-i18next';
import { HelpCircle } from 'lucide-react';
import {
  Popover,
  PopoverContent,
  PopoverTrigger,
} from '@/components/ui/popover';
import { cn } from '@/lib/utils';

interface Props {
  /** id mục trong i18n: monitoring.help.<section>.{title,intro,terms} */
  section: string;
  align?: 'start' | 'center' | 'end';
  className?: string;
}

interface Term {
  k: string;
  v: string;
}

/**
 * Icon trợ giúp (ⓘ) cạnh tiêu đề card. Bấm mở popover giải nghĩa: component/
 * thuật ngữ này là gì, dùng để làm gì, khi nào đáng lo. Giúp admin không
 * chuyên về tool (StarRocks/Iceberg/Kafka/Dagster…) hiểu và nhớ lại.
 */
export default function HelpHint({ section, align = 'end', className }: Props) {
  const { t } = useTranslation();
  const base = `monitoring.help.${section}`;
  const termsRaw = t(`${base}.terms`, { returnObjects: true }) as Term[] | string;
  const terms = Array.isArray(termsRaw) ? termsRaw : [];
  const intro = t(`${base}.intro`);

  return (
    <Popover>
      <PopoverTrigger asChild>
        <button
          type="button"
          aria-label={t('monitoring.help.ariaLabel')}
          className={cn(
            'inline-flex items-center justify-center rounded-full text-muted-foreground/60 hover:text-foreground transition-colors focus:outline-none focus-visible:ring-2 focus-visible:ring-ring',
            className,
          )}
        >
          <HelpCircle className="h-3.5 w-3.5" />
        </button>
      </PopoverTrigger>
      <PopoverContent
        align={align}
        className="w-80 max-h-[70vh] overflow-y-auto"
        onOpenAutoFocus={(e) => e.preventDefault()}
      >
        <div className="font-semibold text-sm mb-1">{t(`${base}.title`)}</div>
        {intro && intro !== `${base}.intro` && (
          <p className="text-xs text-muted-foreground leading-relaxed mb-3">{intro}</p>
        )}
        {terms.length > 0 && (
          <dl className="space-y-2.5">
            {terms.map((term, i) => (
              <div key={i}>
                <dt className="text-xs font-medium text-foreground">{term.k}</dt>
                <dd className="text-xs text-muted-foreground leading-relaxed mt-0.5">
                  {term.v}
                </dd>
              </div>
            ))}
          </dl>
        )}
      </PopoverContent>
    </Popover>
  );
}
