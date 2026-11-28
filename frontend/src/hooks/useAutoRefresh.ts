// Auto-refresh state hook — Sprint E2.
// Quản lý interval (sec) + countdown để hiển thị "next refresh in Ns".
import { useEffect, useRef, useState } from 'react';

export interface UseAutoRefreshResult {
  intervalSec: number;
  setIntervalSec: (s: number) => void;
  countdown: number;
  paused: boolean;
  setPaused: (p: boolean) => void;
  resetCountdown: () => void;
}

export function useAutoRefresh(defaultSec = 30): UseAutoRefreshResult {
  const [intervalSec, setIntervalSec] = useState(defaultSec);
  const [countdown, setCountdown] = useState(defaultSec);
  const [paused, setPaused] = useState(false);
  const intervalRef = useRef(intervalSec);

  useEffect(() => {
    intervalRef.current = intervalSec;
    setCountdown(intervalSec);
  }, [intervalSec]);

  useEffect(() => {
    if (paused) return;
    const id = setInterval(() => {
      setCountdown((c) => (c <= 1 ? intervalRef.current : c - 1));
    }, 1000);
    return () => clearInterval(id);
  }, [paused]);

  return {
    intervalSec,
    setIntervalSec,
    countdown,
    paused,
    setPaused,
    resetCountdown: () => setCountdown(intervalSec),
  };
}
