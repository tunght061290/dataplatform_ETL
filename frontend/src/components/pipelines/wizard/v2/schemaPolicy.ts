import type { SchemaAutomationConfig } from '@/types/pipeline';

// 15/10: the wizard no longer asks how to treat source schema changes. Every
// configured pipeline had chosen "add new columns", which is also what
// Databricks and Stitch do without asking. New columns are added (nullable)
// and incompatible changes always pause — the backend default matches
// (`batch_schema_policy.py`), so API-made pipelines behave the same.
export function defaultSchemaConfig(): SchemaAutomationConfig {
  return {
    auto_add_tables: false,
    auto_update_schema: true,
    on_breaking_change: 'pause',
  };
}

/** Saved or drafted config → the fixed policy; only auto_add_tables survives. */
export function normalizeSchemaConfig(
  cfg: Partial<SchemaAutomationConfig> | null | undefined,
): SchemaAutomationConfig {
  return { ...defaultSchemaConfig(), auto_add_tables: cfg?.auto_add_tables === true };
}
