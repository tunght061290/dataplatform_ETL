import { clsx, type ClassValue } from 'clsx';
import { twMerge } from 'tailwind-merge';

export function cn(...inputs: ClassValue[]) {
  return twMerge(clsx(inputs));
}

/**
 * Safe random ID — fallback cho insecure contexts (HTTP qua LAN IP).
 * `crypto.randomUUID` chỉ tồn tại trong secure context (HTTPS hoặc localhost),
 * nên truy cập dev server qua `http://192.168.x.x` sẽ throw `is not a function`.
 *
 * Ưu tiên: crypto.randomUUID → crypto.getRandomValues → Math.random fallback.
 * Không cần cryptographic strength — chỉ dùng cho tab IDs / list keys.
 */
export function safeRandomId(): string {
  try {
    if (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function') {
      return crypto.randomUUID();
    }
    if (typeof crypto !== 'undefined' && typeof crypto.getRandomValues === 'function') {
      const buf = new Uint8Array(16);
      crypto.getRandomValues(buf);
      // RFC4122 v4
      buf[6] = (buf[6] & 0x0f) | 0x40;
      buf[8] = (buf[8] & 0x3f) | 0x80;
      const hex = Array.from(buf, (b) => b.toString(16).padStart(2, '0')).join('');
      return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
    }
  } catch {
    /* fall through */
  }
  return `id-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;
}

/**
 * Safe clipboard write — fallback cho insecure contexts (HTTP qua LAN IP).
 * `navigator.clipboard.writeText` chỉ tồn tại trong secure context (HTTPS hoặc localhost),
 * nên truy cập app qua `http://192.168.x.x` sẽ throw hoặc trả về `undefined`.
 *
 * Ưu tiên: navigator.clipboard → document.execCommand('copy') với hidden textarea.
 * Trả về `true` nếu copy thành công, `false` nếu cả 2 đều fail.
 */
export async function safeClipboardWrite(text: string): Promise<boolean> {
  // 1. Modern API (HTTPS / localhost)
  try {
    if (
      typeof navigator !== 'undefined' &&
      navigator.clipboard &&
      typeof navigator.clipboard.writeText === 'function'
    ) {
      await navigator.clipboard.writeText(text);
      return true;
    }
  } catch {
    /* fall through to execCommand */
  }

  // 2. Legacy fallback (works in insecure HTTP context)
  try {
    if (typeof document === 'undefined') return false;
    const textarea = document.createElement('textarea');
    textarea.value = text;
    textarea.setAttribute('readonly', '');
    textarea.style.position = 'fixed';
    textarea.style.top = '0';
    textarea.style.left = '0';
    textarea.style.opacity = '0';
    textarea.style.pointerEvents = 'none';
    document.body.appendChild(textarea);
    textarea.focus();
    textarea.select();
    const ok = document.execCommand('copy');
    document.body.removeChild(textarea);
    return ok;
  } catch {
    return false;
  }
}
