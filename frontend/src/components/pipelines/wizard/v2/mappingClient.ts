import type { MappingRule } from '@/types/pipeline';

// [D-038 Phase 3.7b] Client-side mirror of backend apply_mapping_rules.
// Used by Step4 per-table grid (≤10 mode) so each cell can resolve a sink
// name without round-tripping the API for every row. Logic MUST match
// backend/app/services/mapping_rules.py — keep in sync.

export function applyMappingRulesClient(sourceTable: string, rules: MappingRule[]): string {
  if (!sourceTable) return sourceTable;
  let result = sourceTable;
  if (!rules || rules.length === 0) return result;
  for (const rule of rules) {
    if (rule.kind === 'strip_prefix') {
      const v = rule.value || '';
      if (v && result.startsWith(v)) result = result.slice(v.length);
    } else if (rule.kind === 'add_suffix') {
      const v = rule.value || '';
      if (v) result = result + v;
    } else if (rule.kind === 'lowercase') {
      result = result.toLowerCase();
    } else if (rule.kind === 'replace_regex') {
      const pattern = rule.pattern || '';
      if (!pattern) continue;
      try {
        result = result.replace(new RegExp(pattern), rule.replacement ?? '');
      } catch {
        // invalid regex — skip
      }
    }
  }
  return result;
}
