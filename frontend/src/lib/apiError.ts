// [2026-05-28] Centralized error-message unwrap. Backend wraps errors in
// `{ error: { code, message, detail } }` (see backend/app/middleware/error_handler.py).
// Without this helper, axios surfaces `err.message = "Request failed with status code 409"`,
// hiding the actual cause (vd "Pipeline đang 'active' — chuyển sang inactive trước khi cập
// nhật cấu hình bảng/sink").
//
// Fallback chain (most → least specific):
//   1. err.response.data.error.message   ← AppException envelope (preferred)
//   2. err.response.data.error.detail    ← when message is missing but detail has reason
//   3. err.response.data.detail          ← FastAPI default exception_handler shape
//   4. err.response.statusText           ← e.g. "Conflict" / "Unprocessable Entity"
//   5. err.message                       ← axios "Request failed with status code N"
//   6. fallback                          ← caller-supplied generic
import { AxiosError } from 'axios';
import i18next from 'i18next';
import { toast } from 'sonner';

// Resolve the generic fallback lazily so it follows the active UI locale at
// call time. Non-component module → can't use the hook; i18next.t() reads the
// live language (same pattern as ErrorBoundary).
function defaultFallback(): string {
  return i18next.t('common.errorOccurred', 'Đã xảy ra lỗi');
}

interface AppErrorEnvelope {
  error?: {
    code?: string;
    message?: string;
    detail?: unknown;
  };
  detail?: unknown;
}

function stringifyDetail(detail: unknown): string | null {
  if (!detail) return null;
  if (typeof detail === 'string') return detail;
  if (Array.isArray(detail)) {
    // FastAPI validation errors: [{loc, msg, type}, ...]
    const first = detail[0] as { msg?: string; loc?: unknown[] } | undefined;
    if (first?.msg) {
      const loc = Array.isArray(first.loc) ? first.loc.join('.') : '';
      return loc ? `${loc}: ${first.msg}` : first.msg;
    }
  }
  if (typeof detail === 'object') {
    const obj = detail as Record<string, unknown>;
    if (typeof obj.message === 'string') return obj.message;
    if (typeof obj.reason === 'string') return obj.reason;
  }
  return null;
}

/**
 * Unwrap an error from any source (axios, fetch, generic Error, unknown) into
 * a user-facing string. Always returns a non-empty string.
 *
 * @param err     Caught error of unknown shape
 * @param fallback Localized generic fallback when nothing else parses
 */
export function extractApiError(err: unknown, fallback = defaultFallback()): string {
  if (!err) return fallback;

  // AxiosError path — covers the 99% case for our app.
  if (err && typeof err === 'object' && 'isAxiosError' in err) {
    const ax = err as AxiosError<AppErrorEnvelope>;
    const data = ax.response?.data;

    // 1. AppException envelope: { error: { message } }
    const envMsg = data?.error?.message;
    if (typeof envMsg === 'string' && envMsg.trim()) return envMsg.trim();

    // 2. AppException envelope: { error: { detail } } when message blank
    const envDetail = stringifyDetail(data?.error?.detail);
    if (envDetail) return envDetail;

    // 3. FastAPI default: { detail }
    const flatDetail = stringifyDetail(data?.detail);
    if (flatDetail) return flatDetail;

    // 4. HTTP statusText (e.g. "Conflict", "Bad Gateway")
    const statusText = ax.response?.statusText;
    const status = ax.response?.status;
    if (statusText && status) return `HTTP ${status} — ${statusText}`;

    // 5. axios default message
    if (ax.message) return ax.message;
  }

  // Generic Error
  if (err instanceof Error && err.message) return err.message;

  // String thrown
  if (typeof err === 'string' && err.trim()) return err.trim();

  return fallback;
}

/**
 * Convenience: format as "{prefix}: {detail}" — typical pattern for toasts
 * like "Save failed: Pipeline đang 'active'...".
 */
export function formatApiError(err: unknown, prefix: string, fallback = defaultFallback()): string {
  const detail = extractApiError(err, fallback);
  return `${prefix}: ${detail}`;
}

/**
 * Show a Sonner error toast with title + extracted backend cause as description.
 *
 * Rationale: bare `toast.error(extractApiError(e))` drops the action context
 * ("Tên đã tồn tại" → user doesn't know WHICH action failed). Bare
 * `toast.error(t('foo.renameFailed'))` drops the cause ("Đổi tên thất bại" →
 * user doesn't know HOW TO FIX). This helper combines both so the user sees
 * what action failed AND why.
 *
 * @example
 *   toastApiError(e, t('pipeline.renameFailed', 'Đổi tên pipeline thất bại'))
 *   // → Toast title: "Đổi tên pipeline thất bại"
 *   //   Description: "Tên 'foo' đã tồn tại — chọn tên khác"
 */
export function toastApiError(
  err: unknown,
  title: string,
  fallback = defaultFallback(),
): void {
  toast.error(title, {
    description: extractApiError(err, fallback),
  });
}
