// 2026-05-25 — Both Wave drawers retired:
//   * Column Bulk → moved to full page at /governance/columns-bulk
//   * Semantic Search → removed from UI (backend endpoint kept behind flag)
//
// File retained as a no-op so AppLayout import paths stay stable for any
// in-flight branches. Safe to delete once those branches land.
export default function WaveDrawerHost() {
  return null;
}
