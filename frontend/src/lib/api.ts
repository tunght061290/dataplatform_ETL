import axios, { AxiosError, InternalAxiosRequestConfig } from 'axios';
import { queryClient } from '@/lib/queryClient';
import { useSessionExpiredStore } from '@/stores/sessionExpiredStore';

// [P0-1 audit 2026-05-19] httpOnly cookie migration — withCredentials cho phép
// browser tự động gửi cookie kèm theo request. Không còn đọc/gửi token từ JS,
// nên XSS không thể đánh cắp được session.

// [Module 12 P0-1 2026-05-19] Session-expired hand-off — gắng tránh double
// toast / double clear khi nhiều request 401 song song cùng fall-through tới
// hard redirect.
let sessionExpiredHandled = false;

// [Bootstrap vs. expiry 2026-07-20] Distinguish "chưa từng login trên browser
// này" vs "đã login rồi, phiên hết hạn". Trước fix: user mở app lần đầu →
// ProtectedRoute mount → fetchMe → 401 → refresh 401 → dialog "Phiên đăng
// nhập đã hết hạn" hiện lên trên /login (báo bug 2026-07-20). Sau fix: chỉ
// flip modal khi flag này = true (nghĩa là ĐÃ ít nhất 1 lần authenticated
// thành công trong lifetime của tab hiện tại).
let hasBeenAuthenticated = false;

// [P1-1 re-audit 2026-05-19] Flag phải reset sau login mới, nếu không lần
// 401 thứ 2 (token hết hạn 30min sau) sẽ fail im lặng. authStore.login()
// gọi function này sau khi set state thành công.
export function resetSessionExpiredFlag() {
  sessionExpiredHandled = false;
  hasBeenAuthenticated = true;
}

// [Bootstrap vs. expiry 2026-07-20] Gọi từ authStore khi fetchMe/refetchMe
// thành công (cookie hợp lệ) để đánh dấu "đã có phiên". Logout sẽ clear.
export function markSessionActive() {
  hasBeenAuthenticated = true;
}

export function clearSessionActive() {
  hasBeenAuthenticated = false;
  sessionExpiredHandled = false;
}

function handleSessionExpired() {
  if (sessionExpiredHandled) return;
  sessionExpiredHandled = true;
  try {
    void queryClient.cancelQueries();
    queryClient.clear();
  } catch {
    // ignore — không block dialog
  }
  // [Session UX 2026-06-23] Thay silent toast + auto-redirect bằng modal
  // hỏi user trước khi quay về /login. SessionExpiredDialog mount ở Root
  // sẽ render khi flag flip. Lý do: user phản ánh "lâu ko dùng tự logout
  // mà không hỏi gì" — UX surprise. Modal cho user thấy rõ chuyện gì
  // đang xảy ra và chủ động click "Đăng nhập lại".
  //
  // KHÔNG gọi authStore.logout() ở đây — sẽ set isAuthenticated=false →
  // ProtectedRoute Navigate("/login") trước khi modal render → silent
  // logout y như cũ. Move clear-state vào dialog onSignIn handler để modal
  // luôn render trên trang hiện tại; user click "Đăng nhập lại" mới
  // chuyển sang /login.
  //
  // [Bootstrap vs. expiry 2026-07-20] Chỉ flip modal khi user ĐÃ từng
  // authenticated trong tab hiện tại. Nếu chưa (bootstrap /users/me lần
  // đầu, browser chưa có cookie) → im lặng để ProtectedRoute redirect
  // /login. Trước fix: dialog hiện đè lên /login gây bối rối "chưa login
  // lần nào mà báo phiên hết hạn".
  if (!hasBeenAuthenticated) {
    return;
  }
  try {
    useSessionExpiredStore.getState().markExpired();
  } catch {
    // ignore — flag flip không thể fail trong practice
  }
}
const api = axios.create({
  baseURL: import.meta.env.VITE_API_URL || '/api/v1',
  timeout: 30_000,
  // Per-request overrides live at the call site. A few CDC operations read the
  // SOURCE database and legitimately run for minutes; 30s aborts them in the
  // browser while the backend completes fine, which looks exactly like a
  // server error to the operator.
  withCredentials: true,
  // Axios 1.x mặc định serialize array thành `key[]=a&key[]=b` (có brackets).
  // FastAPI `list[str] = Query(None)` chỉ match repeated key KHÔNG có `[]`
  // (vd. `?service=a&service=b`). Bỏ brackets bằng `indexes: null` để mọi
  // multi-select facet (catalog `service`/`schema_name`/`tier`/`tag`, …)
  // tới BE đúng shape. Fix Catalog filter bug 2026-05-26.
  paramsSerializer: { indexes: null },
});

// ─── Response: auto refresh on 401 ───────────────────────────────────────────
// Refresh giờ KHÔNG cần token trong body — cookie tự động đi kèm. Backend
// vẫn fallback body cho non-browser/test clients.
let isRefreshing = false;
type QueueItem = { resolve: () => void; reject: (e: unknown) => void };
let failedQueue: QueueItem[] = [];

function processQueue(error: unknown) {
  failedQueue.forEach((p) => (error ? p.reject(error) : p.resolve()));
  failedQueue = [];
}

api.interceptors.response.use(
  (res) => res,
  async (error: AxiosError) => {
    const original = error.config as InternalAxiosRequestConfig & { _retry?: boolean };
    const isAuthEndpoint = original?.url?.includes('/auth/');

    if (error.response?.status === 401 && !original._retry && !isAuthEndpoint) {
      if (isRefreshing) {
        return new Promise((resolve, reject) => {
          failedQueue.push({
            resolve: () => resolve(api(original)),
            reject,
          });
        });
      }

      original._retry = true;
      isRefreshing = true;

      try {
        // Cookie tự gửi đi — không cần body. withCredentials đảm bảo cookie
        // refresh (path=/api/v1/auth) được attach.
        // [P1-3 / 2026-05-28] timeout 5s — nếu BE hang, queue requests không
        // bị kẹt indefinitely; user sẽ được redirect về /login như session
        // hết hạn thay vì spinner mãi mãi.
        await axios.post('/api/v1/auth/refresh', {}, {
          withCredentials: true,
          timeout: 5000,
        });
        processQueue(null);
        return api(original);
      } catch (e) {
        processQueue(e);
        if (!window.location.pathname.startsWith('/login')) {
          // [M12-M3 + CROSS-3 audit round 3] Preserve current URL so LoginPage
          // can redirect back after successful re-authentication.
          try {
            const returnTo = window.location.pathname + window.location.search;
            if (returnTo && returnTo !== '/' && returnTo !== '/login') {
              sessionStorage.setItem('postLoginRedirect', returnTo);
            }
          } catch { /* sessionStorage may be unavailable in private mode */ }
          // [Session UX 2026-06-23] handleSessionExpired() flip flag —
          // SessionExpiredDialog render modal + user chủ động click "Đăng
          // nhập lại" để redirect. KHÔNG còn auto window.location.href
          // ở đây (đó là root cause của silent logout user phản ánh).
          handleSessionExpired();
        }
        return Promise.reject(e);
      } finally {
        isRefreshing = false;
      }
    }
    return Promise.reject(error);
  },
);

export default api;
