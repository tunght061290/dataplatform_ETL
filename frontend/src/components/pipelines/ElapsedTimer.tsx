import { useEffect, useState } from 'react';
import { Timer } from 'lucide-react';
import { cn } from '@/lib/utils';

// U2 — Live elapsed timer. Ticks every second while a run is in flight so
// operators can see progress (Snowflake-parity: "Started 3m 24s ago"). Auto
// stops on terminal status. Pure UI — parent owns `startedAt` + `isRunning`.

interface Props {
  startedAt: string | null;
  isRunning: boolean;
  /** Khi run terminal — show fixed duration (parent đã có duration_seconds). */
  finalSeconds?: number | null;
  className?: string;
  showIcon?: boolean;
}

function fmt(sec: number): string {
  if (sec < 60) return `${Math.floor(sec)}s`;
  const m = Math.floor(sec / 60);
  const s = Math.floor(sec % 60);
  if (m < 60) return `${m}m ${s}s`;
  const h = Math.floor(m / 60);
  return `${h}h ${m % 60}m`;
}

export default function ElapsedTimer({
  startedAt,
  isRunning,
  finalSeconds,
  className,
  showIcon = true,
}: Props) {
  const [tick, setTick] = useState(0);

  useEffect(() => {
    if (!isRunning) return;
    const id = setInterval(() => setTick((t) => t + 1), 1000);
    return () => clearInterval(id);
  }, [isRunning]);

  // Reference tick to avoid unused-var warning while ensuring re-render
  // every second when running.
  void tick;

  let display = '—';
  if (!isRunning && finalSeconds != null && finalSeconds >= 0) {
    display = fmt(finalSeconds);
  } else if (startedAt) {
    const elapsed = (Date.now() - new Date(startedAt).getTime()) / 1000;
    display = fmt(Math.max(0, elapsed));
  }

  return (
    <span
      className={cn(
        'inline-flex items-center gap-1 font-mono tabular text-xs',
        isRunning && 'text-primary',
        className,
      )}
    >
      {showIcon && <Timer className="h-3.5 w-3.5" />}
      {display}
    </span>
  );
}
