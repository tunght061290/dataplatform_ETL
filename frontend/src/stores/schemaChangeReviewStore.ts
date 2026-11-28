// [2026-06-04 Mức 1] Inline-dialog state cho "Review schema column changes" —
// triggered khi user click notification SCHEMA_CHANGE với
// event_metadata.kind="schema_columns_changed". Pattern y hệt
// addNewTablesStore — mount 1 lần ở AppLayout, mở từ bell HOẶC inbox page.
import { create } from 'zustand';

export interface ColumnSnapshot {
  name: string;
  data_type: string;
  nullable: boolean;
  is_primary_key: boolean;
}

export interface ColumnModified {
  name: string;
  old: ColumnSnapshot;
  new: ColumnSnapshot;
}

export interface TableSchemaChange {
  schema: string;
  table: string;
  added: ColumnSnapshot[];
  removed: ColumnSnapshot[];
  modified: ColumnModified[];
}

interface SchemaChangeReviewPayload {
  connectionId: string;
  connectionName: string;
  crawlRunId?: string | null;
  totals: {
    added: number;
    removed: number;
    modified: number;
  };
  changes: TableSchemaChange[];
}

interface SchemaChangeReviewState {
  open: boolean;
  payload: SchemaChangeReviewPayload | null;
  openWith: (payload: SchemaChangeReviewPayload) => void;
  close: () => void;
}

export const useSchemaChangeReviewStore = create<SchemaChangeReviewState>(
  (set) => ({
    open: false,
    payload: null,
    openWith: (payload) => set({ open: true, payload }),
    close: () => set({ open: false, payload: null }),
  }),
);
