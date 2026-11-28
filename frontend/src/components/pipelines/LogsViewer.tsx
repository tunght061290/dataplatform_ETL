import { useEffect, useMemo, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Download, Maximize2 } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { Dialog, DialogContent, DialogHeader, DialogTitle } from '@/components/ui/dialog';
import { ScrollArea } from '@/components/ui/scroll-area';
import { cn } from '@/lib/utils';
import { usePipelineRunLogs } from '@/hooks/usePipelines';
import type { PipelineRunLogEntry } from '@/types/pipeline';

interface Props {
  pipelineId: string;
  runId: string;
}

const LEVEL_CLASS: Record<string, string> = {
  ERROR: 'text-destructive',
  WARNING: 'text-warning',
  WARN: 'text-warning',
  INFO: 'text-foreground',
  DEBUG: 'text-muted-foreground',
};

function serializeLog(events: PipelineRunLogEntry[]): string {
  return events
    .map((e) => `${e.timestamp ?? '-'}\t${(e.level ?? '-').padEnd(7)}\t${e.message ?? ''}`)
    .join('\n');
}

export default function LogsViewer({ pipelineId, runId }: Props) {
  const { t } = useTranslation();
  const { data, isLoading } = usePipelineRunLogs(pipelineId, runId, { refetchIntervalMs: 3000 });
  const events = useMemo(() => data?.events ?? [], [data]);
  const [fullscreen, setFullscreen] = useState(false);

  // Item 8: Download .log từ in-memory events (không cần extra API).
  const onDownload = () => {
    const text = serializeLog(events);
    const blob = new Blob([text], { type: 'text/plain;charset=utf-8' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = `pipeline-${pipelineId.slice(0, 8)}-run-${runId.slice(0, 8)}.log`;
    document.body.appendChild(a);
    a.click();
    document.body.removeChild(a);
    URL.revokeObjectURL(url);
  };

  return (
    <>
      <div className="flex items-center justify-end gap-2 mb-2">
        <Button
          variant="outline"
          size="sm"
          onClick={onDownload}
          disabled={events.length === 0}
          title={t('pipelines.logsDownload')}
        >
          <Download className="h-4 w-4" />
        </Button>
        <Button
          variant="outline"
          size="sm"
          onClick={() => setFullscreen(true)}
          title={t('pipelines.logsFullscreen')}
        >
          <Maximize2 className="h-4 w-4" />
        </Button>
      </div>

      <LogsPanel events={events} isLoading={isLoading} heightClass="h-72" />

      <Dialog open={fullscreen} onOpenChange={setFullscreen}>
        <DialogContent className="max-w-[90vw] w-[90vw] h-[85vh] p-4 flex flex-col gap-3">
          <DialogHeader>
            <DialogTitle className="flex items-center justify-between gap-2">
              <span>{t('pipelines.cardLogs')}</span>
              <Button variant="outline" size="sm" onClick={onDownload} disabled={events.length === 0}>
                <Download className="mr-1 h-4 w-4" />
                {t('pipelines.logsDownload')}
              </Button>
            </DialogTitle>
          </DialogHeader>
          <div className="flex-1 min-h-0">
            <LogsPanel events={events} isLoading={isLoading} heightClass="h-full" />
          </div>
        </DialogContent>
      </Dialog>
    </>
  );
}

interface PanelProps {
  events: PipelineRunLogEntry[];
  isLoading: boolean;
  heightClass: string;
}

function LogsPanel({ events, isLoading, heightClass }: PanelProps) {
  const { t } = useTranslation();
  const ref = useRef<HTMLDivElement | null>(null);
  // Follow the tail only while the reader is at the bottom; scrolling up to
  // read stops it. (It set scrollTop on the inner div, which never scrolls —
  // the ScrollArea viewport does — so it never followed at all.)
  const stick = useRef(true);
  const empty = events.length === 0;
  useEffect(() => {
    const viewport = ref.current?.closest('[data-radix-scroll-area-viewport]') as HTMLElement | null;
    if (!viewport) return;
    const onScroll = () => {
      stick.current = viewport.scrollHeight - viewport.scrollTop - viewport.clientHeight < 40;
    };
    viewport.addEventListener('scroll', onScroll, { passive: true });
    return () => viewport.removeEventListener('scroll', onScroll);
  }, [isLoading, empty]);
  useEffect(() => {
    const viewport = ref.current?.closest('[data-radix-scroll-area-viewport]') as HTMLElement | null;
    if (viewport && stick.current) viewport.scrollTop = viewport.scrollHeight;
  }, [events.length]);

  if (isLoading) {
    return <p className="text-sm text-muted-foreground">{t('common.loading')}</p>;
  }
  if (events.length === 0) {
    return (
      <div className="text-center text-sm text-muted-foreground py-6">
        {t('pipelines.logsEmpty')}
      </div>
    );
  }
  return (
    <ScrollArea className={cn(heightClass, 'rounded-md border bg-muted/20')}>
      <div ref={ref} className="p-3 font-mono text-xs space-y-1">
        {events.map((e, i) => (
          <div key={i} className="flex gap-2">
            <span className="text-muted-foreground w-44 shrink-0">{e.timestamp ?? '—'}</span>
            <span className={cn('w-16 shrink-0', LEVEL_CLASS[(e.level ?? '').toUpperCase()] ?? '')}>
              {e.level ?? '—'}
            </span>
            <span className="whitespace-pre-wrap break-words">{e.message ?? ''}</span>
          </div>
        ))}
      </div>
    </ScrollArea>
  );
}
