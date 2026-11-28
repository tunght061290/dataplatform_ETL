// Pipeline wizard draft persistence — Sprint K-12 (2026-05-16).
//
// Why localStorage (not backend): drafts are personal scratch state with no
// multi-device or audit requirement. A backend table for half-filled wizard
// forms would be enterprise-tier feature; we deferred it (decision A in the
// Plan A scope call). 30-day TTL caps quota usage.
//
// Storage layout: one root key holds a `{[id]: DraftRecord}` map.
// Single-key design beats per-id keys + an index because:
//   (a) atomic snapshot — no risk of an orphan record if the user closes
//       the tab between two writes,
//   (b) listDrafts() doesn't have to iterate localStorage.
//
// Schema is versioned (`SCHEMA_VERSION`) so a future breaking change can
// reject (or migrate) old payloads instead of crashing the wizard.

import type { PickedTable } from '@/components/catalog/TablePicker';
import type {
  DeleteHandling,
  DetectReason,
  MappingRule,
  SchemaAutomationConfig,
  SourceSelector,
  SyncMode,
} from '@/types/pipeline';

const STORAGE_KEY = 'pipelineWizardDrafts.v1';
const SCHEMA_VERSION = 1;
const TTL_DAYS = 30;
const MAX_DRAFTS = 50;

// Subset of wizard state worth persisting. Transient flags
// (hydrated, defaultPrefixApplied, autoPrefixedKeysRef) reset on each
// open and would just create stale state bugs if persisted.
export interface WizardDraftPayload {
  schema_version: number;
  step: number;
  source_connection_id: string;
  table_mode: 'explicit' | 'pattern';
  selected: PickedTable[];
  selector: SourceSelector;
  schema_cfg: SchemaAutomationConfig;
  sync: {
    sync_mode: SyncMode;
    watermark_column: string | null;
  };
  rules: MappingRule[];
  sink_overrides: Record<string, string>;
  meta: { name: string; description: string };
  schedule: {
    schedule_type: 'manual' | 'cron' | 'event';
    depends_on_pipeline_id?: string | null;
    cron_expression: string | null;
  };
  // Reader ceiling inherited by tables that leave per-table tuning empty.
  // Optional keeps drafts created before the source-budget UI compatible.
  reader_budget?: number;
  file_table_name?: string;
  file_columns?: { name: string; col_type: string }[];
  // Mirrors PerTableSyncMap from Step3Sync — duplicated here so the
  // persistence layer doesn't import from a component file.
  per_table_sync: Record<
    string,
    {
      sync_mode: SyncMode;
      watermark_column: string | null;
      reason?: DetectReason;
      delete_handling?: DeleteHandling;
    }
  >;
}

export interface WizardDraftMeta {
  id: string;
  name: string; // empty string when user hasn't typed a name yet
  updated_at: string; // ISO
  created_at: string;
  // [Module4 P1-14 / 2026-05-19] Soft-deploy marker. Trước fix: deploy thành công
  // → deleteDraft() ngay. Tab B đang autosave cùng draft trong cửa sổ 1.5s sẽ
  // resurrect orphan record. Bây giờ mark deployed=true, listDrafts() filter
  // ra; autosave từ tab khác cũng kiểm tra cờ này trước khi ghi.
  deployed?: boolean;
  deployed_at?: string;
}

export interface WizardDraftRecord {
  meta: WizardDraftMeta;
  payload: WizardDraftPayload;
}

type DraftMap = Record<string, WizardDraftRecord>;

function readAll(): DraftMap {
  if (typeof window === 'undefined') return {};
  try {
    const raw = window.localStorage.getItem(STORAGE_KEY);
    if (!raw) return {};
    const parsed = JSON.parse(raw);
    if (!parsed || typeof parsed !== 'object') return {};
    return parsed as DraftMap;
  } catch {
    // Corrupt JSON — drop it. Logging here would just spam; the user can't act
    // on it. Next save rewrites cleanly.
    return {};
  }
}

function writeAll(map: DraftMap): boolean {
  if (typeof window === 'undefined') return false;
  try {
    window.localStorage.setItem(STORAGE_KEY, JSON.stringify(map));
    return true;
  } catch {
    return false;
  }
}

/** Save (insert or update). Returns the persisted record.
 *
 * [Module4 P1-14] If the existing record is `deployed`, skip the write entirely
 * — tab A đã deploy & mark, tab B autosave loop không được phép resurrect. */
export function saveDraft(
  id: string,
  name: string,
  payload: Omit<WizardDraftPayload, 'schema_version'>,
): WizardDraftRecord {
  const all = readAll();
  const now = new Date().toISOString();
  const prev = all[id];
  if (prev?.meta.deployed) {
    return prev;
  }
  const record: WizardDraftRecord = {
    meta: {
      id,
      name,
      created_at: prev?.meta.created_at ?? now,
      updated_at: now,
    },
    payload: { ...payload, schema_version: SCHEMA_VERSION },
  };
  all[id] = record;
  // Cap total drafts — keep the most recent MAX_DRAFTS to bound storage.
  const ids = Object.keys(all);
  if (ids.length > MAX_DRAFTS) {
    const sorted = ids
      .map((k) => [k, all[k].meta.updated_at] as const)
      .sort((a, b) => b[1].localeCompare(a[1]));
    for (const [k] of sorted.slice(MAX_DRAFTS)) delete all[k];
  }
  if (!writeAll(all)) throw new Error("Không thể lưu nháp trên trình duyệt. Kiểm tra dung lượng hoặc quyền lưu trữ trước khi rời trang.");
  return record;
}

export function loadDraft(id: string): WizardDraftRecord | null {
  const all = readAll();
  const rec = all[id];
  if (!rec) return null;
  if (rec.payload.schema_version !== SCHEMA_VERSION) return null;
  // Deployed drafts are tombstones — caller should treat as missing so the
  // wizard doesn't hydrate from a stale snapshot of an already-shipped pipeline.
  if (rec.meta.deployed) return null;
  return rec;
}

export function deleteDraft(id: string): void {
  const all = readAll();
  if (!(id in all)) return;
  delete all[id];
  writeAll(all);
}

/** [Module4 P1-14] Mark a draft as deployed instead of hard delete.
 *
 * Race-safe across tabs: a concurrent autosave from another tab checks the
 * `deployed` flag and skips the write. Tombstones are GC'd by `listDrafts`
 * (`TTL_DAYS`) and never resurface in the K-7 drafts page. */
export function markDeployed(id: string): void {
  const all = readAll();
  const rec = all[id];
  if (!rec) return;
  rec.meta.deployed = true;
  rec.meta.deployed_at = new Date().toISOString();
  rec.meta.updated_at = rec.meta.deployed_at;
  writeAll(all);
}

/** List drafts sorted by updated_at desc. Strips schema-mismatched + stale. */
export function listDrafts(): WizardDraftRecord[] {
  const all = readAll();
  const cutoff = Date.now() - TTL_DAYS * 24 * 60 * 60 * 1000;
  const keep: WizardDraftRecord[] = [];
  let mutated = false;
  for (const id of Object.keys(all)) {
    const r = all[id];
    if (
      r.payload.schema_version !== SCHEMA_VERSION ||
      new Date(r.meta.updated_at).getTime() < cutoff ||
      r.meta.deployed
    ) {
      // Deployed tombstones still GC by TTL but never appear in the list view.
      if (new Date(r.meta.updated_at).getTime() < cutoff) {
        delete all[id];
        mutated = true;
      }
      continue;
    }
    keep.push(r);
  }
  if (mutated) writeAll(all);
  keep.sort((a, b) => b.meta.updated_at.localeCompare(a.meta.updated_at));
  return keep;
}

export function draftCount(): number {
  return listDrafts().length;
}

/** Generate a draft id for a brand-new wizard session. */
export function newDraftId(): string {
  // crypto.randomUUID is available in evergreen browsers + Vite dev; fall
  // back to a timestamp-rand combo if not (Safari <15.4, etc.).
  if (typeof crypto !== 'undefined' && 'randomUUID' in crypto) {
    return crypto.randomUUID();
  }
  return `${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;
}
