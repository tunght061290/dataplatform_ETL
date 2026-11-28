import { useTranslation } from 'react-i18next';
import { Pause, Play, RefreshCw } from 'lucide-react';
import { Button } from '@/components/ui/button';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';

interface Props {
  intervalSec: number;
  countdown: number;
  paused: boolean;
  onChangeInterval: (s: number) => void;
  onTogglePause: () => void;
  onRefreshNow: () => void;
  /** A refetch is in flight — spin the icon and ignore further clicks. */
  refreshing?: boolean;
}

const OPTIONS = [10, 30, 60, 300];

export default function RefreshIndicator({
  intervalSec,
  countdown,
  paused,
  onChangeInterval,
  onTogglePause,
  onRefreshNow,
  refreshing = false,
}: Props) {
  const { t } = useTranslation();
  return (
    <div className="flex items-center gap-2 text-xs text-muted-foreground">
      <span className="tabular-nums">
        {paused ? t('monitoring.refreshPaused') : t('monitoring.refreshIn', { n: countdown })}
      </span>
      <Select
        value={String(intervalSec)}
        onValueChange={(v) => onChangeInterval(Number(v))}
      >
        <SelectTrigger className="h-7 w-24 text-xs">
          <SelectValue />
        </SelectTrigger>
        <SelectContent>
          {OPTIONS.map((s) => (
            <SelectItem key={s} value={String(s)}>
              {s < 60 ? `${s}s` : `${s / 60}m`}
            </SelectItem>
          ))}
        </SelectContent>
      </Select>
      <Button
        variant="ghost"
        size="icon"
        className="h-7 w-7"
        onClick={onTogglePause}
        title={paused ? t('monitoring.resume') : t('monitoring.pause')}
        aria-label={paused ? t('monitoring.resume') : t('monitoring.pause')}
      >
        {paused ? <Play className="h-3.5 w-3.5" /> : <Pause className="h-3.5 w-3.5" />}
      </Button>
      <Button
        variant="ghost"
        size="icon"
        className="h-7 w-7"
        onClick={onRefreshNow}
        disabled={refreshing}
        title={t('monitoring.refreshNow')}
        aria-label={t('monitoring.refreshNow')}
      >
        <RefreshCw className={`h-3.5 w-3.5 ${refreshing ? 'animate-spin' : ''}`} />
      </Button>
    </div>
  );
}
