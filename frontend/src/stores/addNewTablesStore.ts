// [2026-05-28] Inline dialog state for "Add new tables to pipeline" — triggered
// when user clicks a notification with event_metadata.kind="new_tables_detected".
// Mirrors the commandPaletteStore single-instance pattern: dialog mounted ONCE
// in AppLayout, opened from anywhere via `open()`.
//
// Why a global store (not local state on NotificationBell):
// - The bell dropdown closes on click → would unmount the dialog mid-open.
// - Future entry points (NotificationsPage list, /pipelines badge) reuse the
//   same dialog without duplicating state machinery.
import { create } from 'zustand';

export interface NewTableEntry {
  schema: string;
  table: string;
  // [2026-10-13] 'VIEW' for an Oracle view — never added to a CDC pipeline.
  object_type?: 'TABLE' | 'VIEW';
}

interface AddNewTablesPayload {
  connectionId: string;
  connectionName: string;
  newTables: NewTableEntry[];
  // Optional — surfaced in dialog footer for the TT09 audit trail (operator
  // can correlate the open to a specific catalog_crawl_runs row).
  crawlRunId?: string | null;
}

interface AddNewTablesState {
  open: boolean;
  payload: AddNewTablesPayload | null;
  openWith: (payload: AddNewTablesPayload) => void;
  close: () => void;
}

export const useAddNewTablesStore = create<AddNewTablesState>((set) => ({
  open: false,
  payload: null,
  openWith: (payload) => set({ open: true, payload }),
  close: () => set({ open: false, payload: null }),
}));
