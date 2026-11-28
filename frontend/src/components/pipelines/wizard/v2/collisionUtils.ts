// [D-053 Phase 3.8 / 2026-05-14] sink_table collision detection + resolution.
//
// Backend yêu cầu `tables[].sink_table` duy nhất trong cùng pipeline. Khi user
// chọn cùng tên bảng ở các schema khác nhau (vd raw.orders + source_demo.orders)
// → mapping default identity → collision → 422.
//
// Triết lý xử lý (3-layer defense, no silent rewrite):
//   Layer 1  default mapping rule `add_prefix {schema}_` (sprint B, chưa).
//   Layer 2  Step 4 banner + actions (auto-prefix/suffix/manual).
//   Layer 3  block deploy khi vẫn còn collision sau resolve.
//
// Utility này dùng chung cho cả 3 layer.

import { applyMappingRulesClient } from './mappingClient';
import { buildDefaultSinkTable } from '@/lib/naming';
import type { PickedTable } from '@/components/catalog/TablePicker';
import type { MappingRule } from '@/types/pipeline';

// Composite key `schema.table` — tránh 2 row khác schema dùng chung 1 override
// slot (bug gốc khi key chỉ là `row.table`).
export function rowKey(row: PickedTable): string {
  return `${row.schema ?? ''}.${row.table}`;
}

// Tính sink_table effective: override > rules > canonical `{slug}_{schema}_{table}`.
// PHẢI khớp backend codegen — cùng buildDefaultSinkTable fallback ở submit path
// (PipelineWizardV2.buildPayload). Trước đó fallback rơi về identity `row.table`,
// gây display ≠ giá trị backend lưu → user phải click Auto-Map All cho khớp.
export function computeSinkTable(
  row: PickedTable,
  rules: MappingRule[],
  sinkOverrides: Record<string, string>,
  prefixSlug = '',
): string {
  // A source set names its own target (BILLING_CCS_ALL_DANHBA_DDS_TONGHOP).
  if (row.sourceSet && row.sinkTable) return row.sinkTable;
  const key = rowKey(row);
  const override = sinkOverrides[key]?.trim();
  if (override) return override;
  if (rules && rules.length > 0) return applyMappingRulesClient(row.table, rules);
  return buildDefaultSinkTable(prefixSlug, row.schema, row.table);
}

// [P6] Phân biệt 2 loại collision để UI hiển thị msg khác nhau:
//   - cross_schema: 2 row khác source_schema cùng sink (vd raw.orders +
//     source_demo.orders → orders). User dễ nhận ra.
//   - normalize: cùng schema nhưng mapping rule normalize 2 tên về 1
//     (vd `userData` + `user_data` cùng → `user_data`). Rare nhưng nguy hiểm
//     hơn vì user thường không thấy.
export type CollisionType = 'cross_schema' | 'normalize';

export interface CollisionGroup {
  sinkTable: string;
  rows: PickedTable[];
  type: CollisionType;
}

// Trả về các nhóm bảng có sink_table trùng nhau. Bỏ qua nhóm chỉ 1 row.
export function detectCollisions(
  selected: PickedTable[],
  rules: MappingRule[],
  sinkOverrides: Record<string, string>,
  prefixSlug = '',
): CollisionGroup[] {
  const buckets = new Map<string, PickedTable[]>();
  for (const row of selected) {
    const sink = computeSinkTable(row, rules, sinkOverrides, prefixSlug);
    const arr = buckets.get(sink) ?? [];
    arr.push(row);
    buckets.set(sink, arr);
  }
  const out: CollisionGroup[] = [];
  for (const [sinkTable, rows] of buckets.entries()) {
    if (rows.length > 1) {
      const schemas = new Set(rows.map((r) => r.schema ?? ''));
      const type: CollisionType = schemas.size > 1 ? 'cross_schema' : 'normalize';
      out.push({ sinkTable, rows, type });
    }
  }
  return out;
}

// [P4] PG identifier limit. SR (StarRocks) cũng ~64 char, dùng chung threshold.
export const SINK_TABLE_MAX_LENGTH = 63;

export interface SinkTableValidation {
  valid: boolean;
  length: number;
  reason?: 'empty' | 'too_long' | 'invalid_chars';
}

const IDENTIFIER_REGEX = /^[a-zA-Z_][a-zA-Z0-9_]*$/;

export function validateSinkTable(name: string): SinkTableValidation {
  const length = name.length;
  if (length === 0) return { valid: false, length, reason: 'empty' };
  if (length > SINK_TABLE_MAX_LENGTH) {
    return { valid: false, length, reason: 'too_long' };
  }
  if (!IDENTIFIER_REGEX.test(name)) {
    return { valid: false, length, reason: 'invalid_chars' };
  }
  return { valid: true, length };
}

// Sanitize identifier segment (chỉ giữ a-z A-Z 0-9 _).
function sanitize(s: string | null | undefined): string {
  return (s ?? '').replace(/[^a-zA-Z0-9_]/g, '_');
}

// Cấu trúc kết quả resolve: trả về cả overrides map mới và danh sách rename
// để caller hiển thị toast/diff cho user xác nhận.
export interface ResolveResult {
  overrides: Record<string, string>;
  renames: { from: string; to: string }[];
}

// Áp `{schema}_<sink>` cho mọi row đụng độ (giữ occurrence đầu nguyên tên gốc
// để bảng phổ biến nhất không bị đổi tên). Nếu schema empty → fallback `_N`.
export function resolveWithPrefix(
  collisions: CollisionGroup[],
  sinkOverrides: Record<string, string>,
): ResolveResult {
  const next = { ...sinkOverrides };
  const renames: { from: string; to: string }[] = [];
  for (const g of collisions) {
    g.rows.forEach((r, idx) => {
      if (idx === 0) return;
      const seg = sanitize(r.schema);
      const newName = seg ? `${seg}_${g.sinkTable}` : `${g.sinkTable}_${idx + 1}`;
      next[rowKey(r)] = newName;
      renames.push({ from: g.sinkTable, to: newName });
    });
  }
  return { overrides: next, renames };
}

export function resolveWithSuffix(
  collisions: CollisionGroup[],
  sinkOverrides: Record<string, string>,
): ResolveResult {
  const next = { ...sinkOverrides };
  const renames: { from: string; to: string }[] = [];
  for (const g of collisions) {
    g.rows.forEach((r, idx) => {
      if (idx === 0) return;
      const seg = sanitize(r.schema);
      const newName = seg ? `${g.sinkTable}_${seg}` : `${g.sinkTable}_${idx + 1}`;
      next[rowKey(r)] = newName;
      renames.push({ from: g.sinkTable, to: newName });
    });
  }
  return { overrides: next, renames };
}
