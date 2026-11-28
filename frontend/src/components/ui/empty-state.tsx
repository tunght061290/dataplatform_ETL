import { type LucideIcon } from 'lucide-react';
import { cn } from '@/lib/utils';

// U11 — Shared empty-state component. Atlan/Linear pattern: large icon
// circle + title + 1-2 line subtitle + optional CTA. Replaces ad-hoc
// `<p>{t('noData')}</p>` blocks scattered across pages.

interface Props {
  icon?: LucideIcon;
  title: string;
  description?: string;
  action?: React.ReactNode;
  className?: string;
  /** size variant — sm cho mục bên trong card, md cho full-page empty */
  size?: 'sm' | 'md';
}

export function EmptyState({
  icon: Icon,
  title,
  description,
  action,
  className,
  size = 'md',
}: Props) {
  const padY = size === 'sm' ? 'py-6' : 'py-12';
  const iconBox = size === 'sm' ? 'h-10 w-10' : 'h-14 w-14';
  const iconSize = size === 'sm' ? 'h-4 w-4' : 'h-6 w-6';
  const titleCls = size === 'sm' ? 'text-sm font-medium' : 'text-base font-semibold';

  return (
    <div
      className={cn(
        'flex flex-col items-center justify-center gap-3 text-center',
        padY,
        className,
      )}
    >
      {Icon && (
        <div
          className={cn(
            'rounded-full bg-primary/10 text-primary flex items-center justify-center',
            iconBox,
          )}
        >
          <Icon className={iconSize} />
        </div>
      )}
      <div className="space-y-1 max-w-md">
        <p className={titleCls}>{title}</p>
        {description && (
          <p className="text-sm text-muted-foreground">{description}</p>
        )}
      </div>
      {action && <div className="mt-1">{action}</div>}
    </div>
  );
}
