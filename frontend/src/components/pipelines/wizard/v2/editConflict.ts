// Two people editing one pipeline: what each of them changed, and how to
// save one person's changes on top of the other's.
//
// The server refuses a save made against an old version (409, reason
// `version_conflict`). Before 07/12/2026 the wizard only showed that error and
// kept the old version, so every retry failed again until the page was
// reloaded — and the operator's edits were lost with the reload. The wizard
// now compares, per section of the form:
//   - mine:   the form as it was right after loading vs. the form now;
//   - theirs: the pipeline it loaded vs. the pipeline the server has now;
// and saves only the sections the operator changed, against the new version.
// Sections the operator did not touch are left out of the request, so the
// server keeps whatever the other person saved there.
import type {
  Pipeline,
  PipelineCreatePayload,
  PipelineTable,
  PipelineUpdatePayload,
} from '@/types/pipeline';
import { normalizeSchemaConfig } from './schemaPolicy';

export type EditSection = 'meta' | 'tables' | 'schedule' | 'readers';
export const EDIT_SECTIONS: EditSection[] = ['meta', 'tables', 'schedule', 'readers'];
export type SectionFingerprints = Record<EditSection, string>;

/**
 * Payload fields that belong to each section. A section is sent whole: the
 * table list, sink names and pipeline-level sync mode travel together, since
 * a request carrying `sync_mode` without `tables` rewrites the tables' mode
 * on the server (01/10/2026).
 */
const SECTION_PAYLOAD_KEYS: Record<EditSection, (keyof PipelineCreatePayload)[]> = {
  meta: ['name', 'description'],
  tables: [
    'source_connection_id',
    'sink_database',
    'sink_schema',
    'source_schema',
    'source_selector',
    'sync_mode',
    'watermark_column',
    'mapping_rules',
    'tables',
  ],
  schedule: ['schedule_type', 'cron_expression', 'depends_on_pipeline_id'],
  readers: ['parallelism'],
};

export interface VersionConflict {
  savedBy: string | null;
  savedFrom: string | null;
  savedAt: string | null;
}

/** The 409 a stale save gets, or `null` for any other error. */
export function readVersionConflict(err: unknown): VersionConflict | null {
  const response = (err as {
    response?: {
      status?: number;
      data?: { error?: { message?: string; detail?: Record<string, unknown> } };
    };
  })?.response;
  if (response?.status !== 409) return null;
  const detail = response.data?.error?.detail ?? {};
  const message = response.data?.error?.message ?? '';
  // The message check covers a server that predates `reason`.
  if (detail.reason !== 'version_conflict' && !/người khác cập nhật/i.test(message)) {
    return null;
  }
  const text = (value: unknown) => (typeof value === 'string' && value ? value : null);
  return {
    savedBy: text(detail.saved_by),
    savedFrom: text(detail.saved_from),
    savedAt: text(detail.saved_at),
  };
}

/** Table settings an operator configures — not what runs write back. */
const TABLE_CONFIG_KEYS = [
  'source_schema', 'source_table', 'sink_table', 'sync_mode', 'watermark_column',
  'watermark_initial', 'watermark_value_kind', 'delete_handling', 'where_filter',
  'partition_column', 'partition_splits', 'partition_lower_bound', 'partition_upper_bound',
  'partition_values', 'read_split_mode', 'reader_parallelism', 'shard_key', 'sort_key',
  'field_mappings', 'source_set',
] as const;

/**
 * `null`, `''`, `[]` and `{}` all mean "not set". A save through the wizard
 * writes the empty form of a field the server held as null, so without this
 * the first save of a pipeline made outside the wizard read as "they changed
 * the tables" when only the description had changed (15/12/2026).
 */
function unset(value: unknown): unknown {
  if (value === undefined || value === null || value === '') return null;
  if (Array.isArray(value)) return value.length ? value : null;
  if (typeof value === 'object' && Object.keys(value as object).length === 0) return null;
  return value;
}

function tableConfig(t: PipelineTable) {
  const row = t as unknown as Record<string, unknown>;
  return TABLE_CONFIG_KEYS.map((key) => unset(row[key]));
}

/**
 * The part of `mapping_rules` the form reads back: the rules and the schema
 * policy as the form normalises it. `sink_schema` is derived from the sink on
 * every save, and a null `mapping_rules` reads as the defaults.
 */
function mappingConfig(p: Pipeline) {
  return [unset(p.mapping_rules?.rules), normalizeSchemaConfig(p.mapping_rules?.schema)];
}

/** The form reads a selector only in pattern mode; any other is "explicit tables". */
function selectorConfig(p: Pipeline) {
  const s = p.source_selector;
  if (s?.mode !== 'pattern') return null;
  return [unset(s.schema_name), unset(s.pattern), unset(s.exclude)];
}

/** One comparable string per section of a saved pipeline. */
export function pipelineFingerprints(p: Pipeline): SectionFingerprints {
  const tables = [...(p.tables ?? [])].sort((a, b) => a.ordinal - b.ordinal).map(tableConfig);
  return {
    meta: JSON.stringify([p.name, unset(p.description)]),
    tables: JSON.stringify([
      p.source_connection_id,
      selectorConfig(p),
      mappingConfig(p),
      tables,
    ]),
    schedule: JSON.stringify([
      p.schedule_type,
      p.schedule_type === 'cron' ? p.cron_expression ?? null : null,
      p.schedule_type === 'event' ? p.depends_on_pipeline_id ?? null : null,
    ]),
    readers: JSON.stringify(p.parallelism ?? null),
  };
}

/** Sections that differ. Without a baseline, every section counts as changed. */
export function changedSections(
  before: SectionFingerprints | null,
  after: SectionFingerprints,
): EditSection[] {
  if (!before) return [...EDIT_SECTIONS];
  return EDIT_SECTIONS.filter((section) => before[section] !== after[section]);
}

/** The part of a full wizard payload that carries the given sections. */
export function pickSections(
  payload: PipelineCreatePayload,
  sections: EditSection[],
): PipelineUpdatePayload {
  const out: Record<string, unknown> = {};
  for (const section of sections) {
    for (const key of SECTION_PAYLOAD_KEYS[section]) {
      if (key in payload) out[key] = payload[key];
    }
  }
  return out as PipelineUpdatePayload;
}
