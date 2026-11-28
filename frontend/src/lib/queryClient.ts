// Shared QueryClient instance.
//
// [Module 12 P0-1 2026-05-19] Extracted out of `main.tsx` so that low-level
// modules (axios interceptor in `lib/api.ts`) có thể cancel/clear queries khi
// session hết hạn — tránh skeleton loader stuck mid-navigation. Trước đây
// QueryClient sống trong closure của `Root` → không reference được từ
// non-component code.
import { QueryCache, QueryClient } from '@tanstack/react-query';
import i18next from 'i18next';
import { toast } from 'sonner';

// [Reliability 2026-05-29] Surface background query failures. Previously a
// 502/timeout on a list or poll query (e.g. while app-api restarts) failed
// SILENTLY — the view just kept its last skeleton/stale data and the user
// had no idea the backend was down. We toast only connectivity/5xx errors
// (4xx are handled by each view) and throttle to one toast per 8s so a
// backend outage that fails many queries at once doesn't spam.
let _lastConnToast = 0;

function isConnectivityError(error: unknown): boolean {
  const resp = (error as { response?: { status?: number } } | undefined)
    ?.response;
  // No response object = network error / timeout; >=500 = server-side fault.
  return !resp || (resp.status ?? 0) >= 500;
}

const queryCache = new QueryCache({
  onError: (error) => {
    if (!isConnectivityError(error)) return;
    const now = Date.now();
    if (now - _lastConnToast < 8000) return;
    _lastConnToast = now;
    toast.error(
      i18next.t(
        'common.connectionLost',
        'Mất kết nối tới máy chủ — dữ liệu có thể chưa mới nhất. Đang thử lại…',
      ),
    );
  },
});

export const queryClient = new QueryClient({
  queryCache,
  defaultOptions: {
    queries: {
      staleTime: 30_000,
      refetchOnWindowFocus: false,
      // Auto-recover after a network blip / backend restart without a hard
      // reload. Kept focus-refetch off (deliberate — avoids refetch noise on
      // every tab switch; polling views already keep themselves fresh).
      refetchOnReconnect: true,
      retry: 1,
    },
  },
});
