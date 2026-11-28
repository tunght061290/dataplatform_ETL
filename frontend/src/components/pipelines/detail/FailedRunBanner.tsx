import { useTranslation } from 'react-i18next';
import { AlertTriangle, FileText } from 'lucide-react';
import { Button } from '@/components/ui/button';
import type { PipelineRun } from '@/types/pipeline';

interface Props {
  run: PipelineRun;
  onViewLog: () => void;
}

/**
 * Banner đỏ ở top of Tab Overview khi `latest_run.status === 'failed'`.
 * Hiển thị title + error message + nút Xem log.
 */
export default function FailedRunBanner({ run, onViewLog }: Props) {
  const { t } = useTranslation();
  return (
    <div className="rounded-md border border-destructive/40 bg-destructive/5 p-3">
      <div className="flex items-start gap-3">
        <div className="rounded-md bg-destructive/15 p-1.5 text-destructive shrink-0">
          <AlertTriangle className="h-4 w-4" />
        </div>
        <div className="flex-1 min-w-0">
          <p className="text-sm font-medium text-destructive">
            {t('pipelines.detail.failedBanner.title')} · #{run.run_number}
          </p>
          {run.error_message && (
            <p className="text-xs text-muted-foreground mt-0.5 line-clamp-4 whitespace-pre-line">
              {run.error_message}
            </p>
          )}
          <div className="flex flex-wrap items-center gap-2 mt-2">
            <Button size="sm" variant="outline" onClick={onViewLog}>
              <FileText className="mr-1.5 h-3.5 w-3.5" />
              {t('pipelines.detail.failedBanner.viewLog')}
            </Button>
          </div>
        </div>
      </div>
    </div>
  );
}
