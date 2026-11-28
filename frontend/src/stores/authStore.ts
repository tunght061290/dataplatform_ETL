import { create } from 'zustand';
import api, {
  clearSessionActive,
  markSessionActive,
  resetSessionExpiredFlag,
} from '@/lib/api';
import { queryClient } from '@/lib/queryClient';
import type { LoginResponse, User } from '@/types/user';

// [P0-1 audit 2026-05-19] httpOnly cookie migration — KHÔNG còn đọc/lưu token
// trong localStorage. Cookie do backend set/clear, frontend chỉ track user
// profile + auth status. fetchMe() là cách duy nhất để biết user đã login —
// nếu cookie hết hạn / không có thì /users/me trả 401.

interface AuthState {
  user: User | null;
  isAuthenticated: boolean;
  bootstrapped: boolean; // đã gọi fetchMe lần đầu chưa
  /** /users/me failed for a reason other than "not signed in" (502/503,
   *  network). Must not be treated as logged out — the session may be fine. */
  bootError: boolean;
  /** Retry the bootstrap after `bootError`. */
  retryBoot: () => Promise<void>;
  login: (username: string, password: string) => Promise<void>;
  logout: () => Promise<void>;
  fetchMe: () => Promise<void>;
  /** [CROSS-2 audit round 3] Refetch /users/me unconditionally (bypasses
   *  bootstrapped guard). Used by visibilitychange handler to pick up role
   *  changes made by another admin while the tab was in background. */
  refetchMe: () => Promise<void>;
}

// /users/me is intentionally outside React Query, but every other page query
// is account-scoped.  Keep a request sequence so an older profile response can
// never overwrite a newer login/refetch that finished first.
let profileRequestSequence = 0;

function sameAccessIdentity(a: User | null, b: User): boolean {
  if (!a || a.id !== b.id) return false;
  const left = [...a.roles].sort();
  const right = [...b.roles].sort();
  return left.length === right.length && left.every((role, index) => role === right[index]);
}

async function clearAccountQueryCache(): Promise<void> {
  // Demotion must remove already-rendered privileged data as well as module
  // navigation.  Clearing only role-access would leave other user-specific
  // queries from the previous account visible until their staleTime elapsed.
  await queryClient.cancelQueries();
  queryClient.clear();
}

export const useAuthStore = create<AuthState>((set, get) => ({
  user: null,
  isAuthenticated: false,
  bootstrapped: false,
  bootError: false,

  retryBoot: async () => {
    set({ bootstrapped: false, bootError: false });
    await get().fetchMe();
  },

  login: async (username, password) => {
    // Backend trả body với token (để PAT/test clients dùng) + Set-Cookie cho browser.
    // Browser-side: ignore body tokens, chỉ dùng user + cookie tự attach.
    const { data } = await api.post<LoginResponse>('/auth/login', { username, password });
    profileRequestSequence += 1; // invalidate an in-flight /users/me response
    await clearAccountQueryCache();
    set({ user: data.user, isAuthenticated: true, bootstrapped: true });
    // [P1-1 re-audit 2026-05-19] Reset module-level flag so next 401
    // (token expiry) triggers toast+redirect again.
    resetSessionExpiredFlag();
  },

  logout: async () => {
    try {
      // Cookie tự gửi đi; backend clear cả 2 cookies + revoke refresh trong Redis.
      await api.post('/auth/logout');
    } catch {
      // ignore — vẫn clear local state
    }
    // [CROSS-NEW-1 2026-05-20] Clear per-user SQL Workspace tabs from
    // localStorage so the next user on a shared machine cannot see the
    // previous user's saved queries / tab state.
    try {
      localStorage.removeItem('sql_workspace_tabs');
      localStorage.removeItem('sql_workspace_active');
    } catch {
      /* quota / private mode → ignore */
    }
    // [Bootstrap vs. expiry 2026-07-20] Clear in-memory "đã từng auth" mark
    // trong api.ts, nếu không sau logout mà API call vẫn 401 sẽ hiện dialog
    // "phiên hết hạn" ngay trên /login.
    clearSessionActive();
    profileRequestSequence += 1;
    set({ user: null, isAuthenticated: false, bootstrapped: true });
    await clearAccountQueryCache();
  },

  fetchMe: async () => {
    if (get().bootstrapped) return;
    const requestSequence = ++profileRequestSequence;
    try {
      // Cookie httpOnly tự gửi đi. Nếu không có cookie / hết hạn → 401 → catch.
      const { data } = await api.get<User>('/users/me');
      if (requestSequence !== profileRequestSequence) return;
      if (get().user && !sameAccessIdentity(get().user, data)) {
        await clearAccountQueryCache();
      }
      set({ user: data, isAuthenticated: true, bootstrapped: true, bootError: false });
      markSessionActive();
    } catch (e) {
      if (requestSequence !== profileRequestSequence) return;
      const status = (e as { response?: { status?: number } })?.response?.status;
      // Only 401/403 mean "not signed in". A 502/503 or a network error used
      // to log the user out and drop them on /login while their session was
      // still valid.
      const signedOut = status === 401 || status === 403;
      set({ user: null, isAuthenticated: false, bootstrapped: true, bootError: !signedOut });
    }
  },

  // [CROSS-2 audit round 3] Unconditional refetch — picks up role/permission
  // changes without requiring re-login. Called on tab visibility change.
  refetchMe: async () => {
    if (!get().isAuthenticated) return;
    const requestSequence = ++profileRequestSequence;
    try {
      const { data } = await api.get<User>('/users/me');
      if (requestSequence !== profileRequestSequence) return;
      if (!sameAccessIdentity(get().user, data)) {
        await clearAccountQueryCache();
      }
      set({ user: data });
      markSessionActive();
    } catch {
      // 401 will be handled by the axios interceptor (redirect to login)
    }
  },
}));
