// One way to show "the data could not be loaded" — instead of letting a
// failed request fall through to the empty state ("Không có dữ liệu",
// "Không có cảnh báo"), which reads as an all-clear.
import { useTranslation } from 'react-i18next';
import { AlertTriangle, RefreshCw } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { extractApiError } from '@/lib/apiError';
import { cn } from '@/lib/utils';

interface Props {
  error?: unknown;
  onRetry?: () => void;
  retrying?: boolean;
  /** Short context, e.g. "Không tải được lịch sử truy vấn". */
  title?: string;
  className?: string;
  /** `inline` for table cells / small cards. */
  size?: 'md' | 'inline';
}

export function QueryErrorState({ error, onRetry, retrying, title, className, size = 'md' }: Props) {
  const { t } = useTranslation();
  const detail = error ? extractApiError(error, '') : '';
  return (
    <div
      role="alert"
      className={cn(
        'flex items-start gap-3 rounded-md border border-danger-border bg-danger-bg text-danger-fg',
        size === 'md' ? 'px-4 py-3 text-sm' : 'px-3 py-2 text-xs',
        className,
      )}
    >
      <AlertTriangle className={cn('mt-0.5 shrink-0', size === 'md' ? 'h-4 w-4' : 'h-3.5 w-3.5')} />
      <div className="min-w-0 flex-1">
        <div className="font-medium">{title ?? t('common.loadFailed', 'Không tải được dữ liệu')}</div>
        {detail && <div className="mt-0.5 break-words opacity-90 [overflow-wrap:anywhere]">{detail}</div>}
      </div>
      {onRetry && (
        <Button
          type="button"
          size="sm"
          variant="outline"
          onClick={onRetry}
          disabled={retrying}
          className="shrink-0 bg-background"
        >
          <RefreshCw className={cn('mr-1 h-3.5 w-3.5', retrying && 'animate-spin')} />
          {t('common.retry', 'Thử lại')}
        </Button>
      )}
    </div>
  );
}
