/**
 * P6 (2026-05-16) — WebSocket inbox channel.
 * Server pushes `{type: "notification.created", ...}` on every new in-app
 * row; we use this purely as a refresh trigger so the bell updates instantly
 * instead of waiting for the 30s poll. The 30s poll stays as the safety net.
 *
 * [P0-1 re-audit 2026-05-19] httpOnly cookie migration — removed
 * `localStorage.getItem('access_token')` (always null post-migration → hook
 * never connected). Browser auto-attaches same-origin cookies on WS
 * handshake, so the URL no longer carries `?token=`.
 */
import { useEffect, useRef } from 'react';
import { useQueryClient } from '@tanstack/react-query';
import { useAuthStore } from '@/stores/authStore';
import { myModuleAccessQueryKey } from '@/hooks/useRoleAccess';

const NOTIF_QK = ['notifications'];

function wsUrl(): string {
  // baseURL is "/api/v1" (relative) in dev; build absolute WS URL from
  // current page so it works behind both Vite dev proxy and nginx prod.
  const base = (import.meta as { env: Record<string, string | undefined> }).env
    .VITE_API_URL;
  const apiPrefix = base?.replace(/^https?:\/\/[^/]+/, '') || '/api/v1';
  const proto = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
  const origin = base?.startsWith('http')
    ? base.replace(/^http(s?):\/\//, (_, s) => `ws${s}:`).replace(/\/api\/v1$/, '')
    : `${proto}//${window.location.host}`;
  return `${origin}${apiPrefix}/notifications/ws`;
}

export function useNotificationsWS() {
  const qc = useQueryClient();
  const user = useAuthStore((s) => s.user);
  const userId = user?.id;
  const wsRef = useRef<WebSocket | null>(null);
  const retryRef = useRef<number | null>(null);
  const attemptRef = useRef(0);

  // [CROSS-1 audit round 3] Subscribe to authStore outside React lifecycle so
  // logout (including hard redirect via window.location.href in api.ts 401
  // handler) immediately closes the WS before the page unloads. React's
  // useEffect cleanup may not fire during hard navigations.
  useEffect(() => {
    const unsub = useAuthStore.subscribe((state) => {
      if (!state.user && wsRef.current) {
        try {
          if (retryRef.current) window.clearTimeout(retryRef.current);
          wsRef.current.close();
        } catch { /* noop */ }
        wsRef.current = null;
      }
    });
    return unsub;
  }, []);

  useEffect(() => {
    if (!userId) return;

    let closed = false;

    const connect = () => {
      if (closed) return;

      let ws: WebSocket;
      try {
        // No query token — browser sends the httpOnly auth cookie
        // automatically on same-origin WS handshake.
        ws = new WebSocket(wsUrl());
      } catch {
        // URL build failure shouldn't crash the app; polling still works.
        return;
      }
      wsRef.current = ws;

      ws.onopen = () => {
        attemptRef.current = 0;
      };

      ws.onmessage = (e) => {
        try {
          const msg = JSON.parse(e.data);
          if (msg.type === 'notification.created') {
            qc.invalidateQueries({ queryKey: NOTIF_QK });
          }
          if (msg.type === 'approval.created') {
            qc.invalidateQueries({ queryKey: ['approvals'] });
          }
          if (msg.type === 'authz.changed' && msg.user_id === userId) {
            // The server emits this only after the role transaction commits.
            // Refetch the canonical profile first; authStore clears every
            // account-scoped query when identity/roles changed so demoted
            // users cannot retain privileged cached data.
            void useAuthStore.getState().refetchMe().then(() =>
              qc.invalidateQueries({
                queryKey: myModuleAccessQueryKey(userId),
                refetchType: 'active',
              }),
            );
          }
        } catch {
          // Ignore malformed frames — server is authoritative.
        }
      };

      ws.onclose = (ev) => {
        wsRef.current = null;
        if (closed) return;
        // [M9-M3 audit round 3] 4401 = server-side auth rejection. Previously
        // we gave up immediately, but if the cookie hasn't propagated after a
        // token refresh the user loses the bell badge for the rest of the session.
        // Retry up to 3 times with backoff on 4401 before giving up; other
        // close codes retry indefinitely (polling fallback keeps the bell warm).
        if (ev.code === 4401) {
          if (attemptRef.current >= 3) return; // give up after 3 auth retries
        }
        // Exponential backoff capped at 30s.
        const delay = Math.min(1000 * 2 ** attemptRef.current, 30_000);
        attemptRef.current += 1;
        retryRef.current = window.setTimeout(connect, delay);
      };

      ws.onerror = () => {
        // Let onclose drive the retry; just close to ensure it fires.
        try {
          ws.close();
        } catch {
          /* noop */
        }
      };
    };

    connect();

    return () => {
      closed = true;
      if (retryRef.current) window.clearTimeout(retryRef.current);
      if (wsRef.current) {
        try {
          wsRef.current.close();
        } catch {
          /* noop */
        }
      }
    };
  }, [userId, qc]);
}
