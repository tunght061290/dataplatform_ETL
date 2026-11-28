// [C1-C6 2026-05-18] Slug + truncate-with-hash helpers for technical
// identifiers (connection slug, sink table names).
//
// NOTE on hashing parity with backend:
// - Backend (Python) uses MD5 in `app/utils/naming.py:truncate_with_hash`.
// - FE has 2 variants:
//   * `truncateWithHash` (async, Web Crypto SHA-256) — accurate hash but
//     async-only since Web Crypto has no sync API.
//   * `truncateWithHashSync` (djb2-style) — sync, deterministic, fast.
//     Used in the wizard live preview where we can't await per keystroke.
// The two FE variants and the backend MD5 will produce DIFFERENT hash
// suffixes for the same input — that's INTENTIONAL. The wizard preview is
// best-effort; the backend re-computes the canonical name on save, so the
// authoritative table name is whatever backend stores.

export function slugify(text: string, maxLength = 30): string {
  if (!text) return 'c_unnamed';
  let s = text.trim().toLowerCase().replace(/đ/g, 'd').replace(/Đ/g, 'd');
  // NFKD + strip combining marks — "kế toán" → "ke toan".
  s = s.normalize('NFKD').replace(/[\u0300-\u036f]/g, '');
  s = s
    .replace(/[^a-z0-9]+/g, '_')
    .replace(/^_+|_+$/g, '')
    .replace(/_+/g, '_');
  if (!s) return 'c_unnamed';
  if (!/^[a-z]/.test(s)) s = 'c_' + s;
  return s.slice(0, maxLength).replace(/_+$/, '') || 'c_unnamed';
}

export function isValidSlug(s: string): boolean {
  return /^[a-z][a-z0-9_]{1,29}$/.test(s);
}

// Detect VN/non-ASCII chars — used by ConnectionFormDialog to warn user
// instead of silently stripping (UX: explicit > implicit).
export function hasNonAscii(s: string): boolean {
  // eslint-disable-next-line no-control-regex
  return /[^\x00-\x7F]/.test(s);
}

// Async SHA-256 truncate (cryptographic-grade, browser only).
export async function truncateWithHash(name: string, maxLength = 63): Promise<string> {
  if (name.length <= maxLength) return name;
  const buf = new TextEncoder().encode(name);
  const hash = await crypto.subtle.digest('SHA-256', buf);
  const hex = Array.from(new Uint8Array(hash))
    .map((b) => b.toString(16).padStart(2, '0'))
    .join('');
  const digest = hex.slice(0, 5);
  const keep = maxLength - 6;
  return `${name.slice(0, keep)}_${digest}`;
}

// Synchronous djb2-style hash truncate — for hot paths (wizard live
// preview). Deterministic, NOT cryptographic. Sufficient since this is
// for table-name uniqueness, not security.
export function truncateWithHashSync(name: string, maxLength = 63): string {
  if (name.length <= maxLength) return name;
  let h = 5381;
  for (let i = 0; i < name.length; i++) {
    h = ((h << 5) + h + name.charCodeAt(i)) | 0;
  }
  const digest = (h >>> 0).toString(16).padStart(8, '0').slice(0, 5);
  const keep = maxLength - 6;
  return `${name.slice(0, keep)}_${digest}`;
}

// Compose the canonical sink table name from a connection slug + source
// schema + source table. Used by the wizard default mapping; user can
// still override per-row in Step 4.
// Convention `<SLUG>_<SCHEMA>_<TABLE>` UPPERCASE, the same as the SingleStore
// deployment and backend `derive_sink_table_convention()` (2026-09-26: the
// Lake used to lowercase, so Oracle names typed as-is did not resolve).
export function buildDefaultSinkTable(
  connSlug: string,
  sourceSchema: string | null | undefined,
  sourceTable: string,
): string {
  const prefix = connSlug.trim().toUpperCase();
  // slugify strips non-ASCII then upper — safe for the rare schema/table with
  // odd characters (Oracle is uppercase already, but defensive).
  const schemaSeg = slugify(sourceSchema ?? '', 60).toUpperCase();
  const tableSeg = slugify(sourceTable, 120).toUpperCase();
  const parts = [prefix, schemaSeg, tableSeg].filter(Boolean);
  const raw = parts.join('_');
  return truncateWithHashSync(raw, 63);
}
