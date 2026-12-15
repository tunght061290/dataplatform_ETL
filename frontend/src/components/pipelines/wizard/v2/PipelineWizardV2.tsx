import { useEffect, useMemo, useState, useRef } from 'react';
import { useNavigate } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import { toast } from 'sonner';
import { Save } from 'lucide-react';
import {
  Dialog,
  DialogContent,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { ConfirmDialog } from '@/components/ui/confirm-dialog';
import { checkCron } from '@/lib/cron';
import { useConnections } from '@/hooks/useConnections';
import { useAppConfig } from '@/hooks/useAppConfig';
import {
  useCreatePipeline,
  useExpandPattern,
  usePipeline,
  useUpdatePipeline,
  usePipelineFreshness,
  useSetPipelineFreshness,
} from '@/hooks/usePipelines';
import api from '@/lib/api';
import { extractApiError } from '@/lib/apiError';
import type { PickedTable } from '@/components/catalog/TablePicker';
import type {
  FieldMapping,
  MappingRule,
  Pipeline,
  PipelineCreatePayload,
  PipelineTableInput,
  PipelineUpdatePayload,
  SchemaAutomationConfig,
  SourceSelector,
  SyncMode,
} from '@/types/pipeline';
import WizardLayout, { type StepMeta, WIZARD_V2_TOTAL_STEPS } from './WizardLayout';
import Step0Connect from './Step0Connect';
import Step1Tables, { type Step1Mode } from './Step1Tables';
import Step1FileSchema, { type FileColumn, isValidColName } from './Step1FileSchema';
import { defaultSchemaConfig, normalizeSchemaConfig } from './schemaPolicy';
import Step3Sync, { type PerTableSyncMap } from './Step3Sync';
import Step3Settings from './Step3Settings';
import SourceSetSummary from './SourceSetSummary';
import { applyMappingRulesClient } from './mappingClient';
import {
  computeSinkTable,
  detectCollisions,
  rowKey,
  validateSinkTable,
  SINK_TABLE_MAX_LENGTH,
} from './collisionUtils';
import {
  defaultFreshnessMinutes,
  defaultSchedule,
  type ScheduleValue,
} from './ScheduleSection';
import {
  deleteDraft,
  loadDraft,
  newDraftId,
  saveDraft,
} from '@/lib/wizardDraft';
import { buildDefaultSinkTable } from '@/lib/naming';
import { fixedPointLiteral, inferEncodedDateNameKind, isLiteralValid } from './watermarkSemantics';
import { formatAppDateTime } from '@/lib/formatters';
import EditConflictDialog, { type EditConflictState } from './EditConflictDialog';
import {
  changedSections,
  EDIT_SECTIONS,
  pickSections,
  pipelineFingerprints,
  readVersionConflict,
  type SectionFingerprints,
  type VersionConflict,
} from './editConflict';

type WizardMode = 'create' | 'edit';

interface Props {
  open: boolean;
  onOpenChange: (o: boolean) => void;
  // Edit mode: hydrate state from existing pipeline + PUT instead of POST.
  // Source connection + sink + table-mode get locked; everything else stays
  // editable so the user can iterate without rebuilding from scratch.
  mode?: WizardMode;
  pipelineId?: string;
  // [K-12 / K-7 2026-05-16] Resume from a localStorage draft. Only honored in
  // `create` mode; passing alongside `edit` is a no-op (edit is server-of-record).
  draftId?: string;
  // [2026-05-28] Fire AFTER successful PUT in edit mode. Used by IngestionList
  // pause-for-edit flow to know when to show the "Resume?" dialog. Not called
  // on create or on cancel/close.
  onSaveSuccess?: () => void;
  // Optional deep-link for contextual edit actions. Normal edit still opens
  // at Connection; schema-drift blockers open directly at Load method.
  initialStep?: number;
}

// Guided flow: Source · Tables · Load method · Settings & create. The final
// summary lives inside Settings to avoid a separate read-only click.
// Phase 3 polish 2026-05-14: now dual-purpose create | edit. Edit mode wires
// the pencil button in IngestionList directly into this dialog instead of
// pushing the user into the detail page — they keep one mental model.
const STEPS: StepMeta[] = [
  { index: 0, labelKey: 'pipelines.wizardV2.steps.connect' },
  { index: 1, labelKey: 'pipelines.wizardV2.steps.tables' },
  { index: 2, labelKey: 'pipelines.wizardV2.steps.sync' },
  { index: 3, labelKey: 'pipelines.wizardV2.steps.settings' },
].slice(0, WIZARD_V2_TOTAL_STEPS);

const emptySelector = (): SourceSelector => ({
  mode: 'explicit',
  schema_name: '',
  pattern: '',
  exclude: [],
});

// [P0-B / 2026-05-28 → 2026-09-27] The ingest namespace comes from
// `/public/app-config` (`lakehouse_database` = LAKE_INGEST_NAMESPACE, now
// `raw_daily`); `sink_database` and `sink_schema` are both set to it so
// they can never disagree. `raw` is only the fallback before the config loads.
const DEFAULT_SINK_SCHEMA = 'raw';

interface Meta {
  name: string;
  description: string;
}

// Compute sink overrides from a hydrated pipeline. So sánh giá trị persisted
// với fallback chain (rules > canonical) — chỉ giữ row LỆCH (user thực sự
// override) làm override map. Row khớp canonical thì để display layer fallback
// tự render → tránh "ghost override" khiến rule change về sau không update
// được sink name.
function deriveSinkOverrides(
  tables: Pipeline['tables'],
  rules: MappingRule[],
  prefixSlug: string,
): Record<string, string> {
  // [D-053] Key = `schema.table` (rowKey convention) — sync với
  // collisionUtils.rowKey để 2 row khác schema có override độc lập.
  const out: Record<string, string> = {};
  for (const tb of tables) {
    if (tb.source_set) continue; // a source set names its own target
    const auto =
      rules && rules.length > 0
        ? applyMappingRulesClient(tb.source_table, rules)
        : buildDefaultSinkTable(prefixSlug, tb.source_schema, tb.source_table);
    if (tb.sink_table && tb.sink_table !== auto) {
      const key = `${tb.source_schema ?? ''}.${tb.source_table}`;
      out[key] = tb.sink_table;
    }
  }
  return out;
}

export default function PipelineWizardV2({
  open,
  onOpenChange,
  mode = 'create',
  pipelineId,
  draftId,
  onSaveSuccess,
  initialStep = 0,
}: Props) {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const create = useCreatePipeline();
  const update = useUpdatePipeline();
  const isEdit = mode === 'edit' && !!pipelineId;

  // [2026-05-29] Auto-pause-and-resume on save. The backend blocks codegen
  // (tables/sink/...) changes while a pipeline is 'active' (409). Editing
  // those via this wizard is the whole point, so instead of dumping the
  // "chuyển inactive trước" error on the user, transparently pause → save →
  // re-activate. REACTIVE (only on the 409 codegen lock) so metadata-only
  // edits — which the backend allows while active — still save directly with
  // no needless pause toggle.
  const saveEdit = async (
    payload: PipelineUpdatePayload,
  ): Promise<Pipeline> => {
    try {
      return await update.mutateAsync({ id: pipelineId!, payload });
    } catch (e) {
      const status = (e as { response?: { status?: number } })?.response?.status;
      const msg = extractApiError(e, '');
      const isCodegenLock = status === 409 && /codegen|inactive/i.test(msg);
      if (!isCodegenLock) throw e;
      // Pause → save → restore active, whether or not the save went through.
      // A restore that fails is said out loud: swallowing it left
      // BSS_MONTHLY_INCREMENTAL paused with nobody told (02/11/2026).
      await update.mutateAsync({
        id: pipelineId!,
        payload: { status: 'inactive', expected_version: payload.expected_version },
      });
      const resume = async (): Promise<boolean> => {
        try {
          await update.mutateAsync({ id: pipelineId!, payload: { status: 'active' } });
          return true;
        } catch (e3) {
          toast.error(
            t('pipelines.wizardV2.resumeFailed', {
              msg: extractApiError(e3, t('common.error')),
            }),
          );
          return false;
        }
      };
      let saved: Pipeline;
      try {
        saved = await update.mutateAsync({ id: pipelineId!, payload });
      } catch (e2) {
        await resume();
        throw e2;
      }
      if (await resume()) toast.info(t('pipelines.wizardV2.autoPausedResumed'));
      return saved;
    }
  };

  // In edit mode we fetch the live pipeline to seed wizard state. `enabled` is
  // tied to `open` so we don't pay the fetch cost while the dialog is closed.
  // Always fetched fresh on open (staleTime 0) and only hydrated from a
  // response that arrived after opening: a cached copy that someone else had
  // since saved over made every save fail until the page was reloaded.
  const pipeQ = usePipeline(isEdit && open ? pipelineId : undefined, { staleTime: 0 });

  const [step, setStep] = useState(0);
  const [sourceId, setSourceId] = useState('');
  const [sinkId, setSinkId] = useState('');
  const [tableMode, setTableMode] = useState<Step1Mode>('explicit');
  const [selected, setSelected] = useState<PickedTable[]>([]);
  const [selector, setSelector] = useState<SourceSelector>(emptySelector());
  const [schemaCfg, setSchemaCfg] = useState<SchemaAutomationConfig>(defaultSchemaConfig());
  const [sync, setSync] = useState<{
    sync_mode: SyncMode;
    watermark_column: string | null;
  }>({ sync_mode: 'full_load', watermark_column: null });
  const [rules, setRules] = useState<MappingRule[]>([]);
  const [sinkOverrides, setSinkOverrides] = useState<Record<string, string>>({});
  const [meta, setMeta] = useState<Meta>({ name: '', description: '' });
  const [schedule, setSchedule] = useState<ScheduleValue>(defaultSchedule());
  // Late-load alert threshold. `null` = off. Follows the schedule until the
  // operator touches it, so picking "Hằng ngày lúc 02:00" arrives with a
  // sensible 26h alert instead of the empty box nobody ever filled in.
  const [freshnessMinutes, setFreshnessMinutes] = useState<number | null>(null);
  const freshnessTouchedRef = useRef(false);
  const [readerBudget, setReaderBudget] = useState(8);
  const readerBudgetTouchedRef = useRef(false);
  // [D-056 / 2026-05-14] Per-table sync_mode override map (key = rowKey).
  // Hydrate từ detect-incremental ở Step 3 OR từ pipeline.tables[] khi edit.
  const [perTableSync, setPerTableSync] = useState<PerTableSyncMap>({});
  // Column mappings of the tables being edited (key = rowKey). The wizard has
  // no editor for them, so a save sends back what each table already had.
  const [savedMappings, setSavedMappings] = useState<Record<string, FieldMapping[]>>({});
  // [081 / 2026-06-10] File/REST_API source: schema khai báo tay (1 bảng logic
  // + N cột). KHÔNG persist trong draft phase này — declaration nhanh, resume
  // thì user khai lại. Wire qua Step1FileSchema khi sourceConn.db_type=file/api.
  const [fileTableName, setFileTableName] = useState('');
  const [fileColumns, setFileColumns] = useState<FileColumn[]>([]);
  const expandPattern = useExpandPattern();

  // Hydrate-once latch — keep the user's in-progress edits from being clobbered
  // by background refetches of the pipeline query.
  const [hydrated, setHydrated] = useState(false);

  // [K-12 2026-05-16] Draft autosave (create mode only). Each wizard session
  // gets a stable `currentDraftIdRef.current` so the autosave effect updates
  // the same record instead of spawning new drafts on every keystroke.
  // Edit mode skips draft mechanics entirely — pipeline state is server-of-record.
  const currentDraftIdRef = useRef<string | null>(null);
  const draftHydratedRef = useRef(false);
  const [draftSavedAt, setDraftSavedAt] = useState<Date | null>(null);
  const [draftSaveError, setDraftSaveError] = useState<string | null>(null);
  const editVersionRef = useRef<number | undefined>(undefined);
  // Concurrent edits (see editConflict.ts): the pipeline this form loaded,
  // the form as it stood right after loading, and the open conflict, if any.
  const openedAtRef = useRef(0);
  const basePipelineRef = useRef<Pipeline | null>(null);
  const baseSlicesRef = useRef<SectionFingerprints | null>(null);
  const rehydrateStepRef = useRef<number | null>(null);
  const [conflict, setConflict] = useState<EditConflictState | null>(null);
  const latestRef = useRef<Pipeline | null>(null);

  // [Module4 P0-3 / 2026-05-19] Unsaved-changes tracking. Trước fix: user gõ
  // 30 phút config, đóng tab trong cửa sổ 1.5s autosave → mất sạch. Bây giờ:
  //   - beforeunload listener block native tab close khi dirty.
  //   - Custom close handler (in-app) → AlertDialog "Lưu draft và rời?".
  // Dirty = đã nhập gì đó & draft saveAt < dirty time (≤ 500ms gap).
  const lastEditAtRef = useRef<number>(0);
  const [closePending, setClosePending] = useState(false);

  // [2026-05-28] Edit-mode dirty tracking. Trước fix: hasUnsavedWork() return
  // false ngay nếu isEdit → user sửa sink_table / mapping / sync → click ngoài
  // → mất sạch không cảnh báo. Bây giờ: latch flip true khi any state mutate
  // SAU hydration. Lý do không deep-diff vs pipeQ.data: hydration đôi khi
  // normalize value (vd null → ''), false-positive an toàn hơn miss-warn.
  const editDirtyRef = useRef(false);

  const hasUnsavedWork = () => {
    if (isEdit) {
      // Edit mode: chỉ true sau hydration + có mutation. Hydration set hydrated=true
      // ở cuối effect → sau đó mọi setSourceId/setSelected/setMeta/... đều bump
      // dirty (qua effect dưới).
      return hydrated && editDirtyRef.current;
    }
    if (!draftHydratedRef.current) return false;
    if (!lastEditAtRef.current) return false;
    // [2026-05-22] Removed the "draft autosaved within 500ms = clean"
    // shortcut. Draft autosave fires every 1.5s on Step 5, so a user who
    // accidentally clicks outside after pausing would silently lose the
    // open wizard with no confirmation. The draft *is* preserved for
    // resumption, but the close intent itself deserves an explicit ack
    // (the dialog copy already mentions the draft is kept).
    // Empty state still counts as clean.
    return Boolean(
      sourceId || selected.length > 0 || meta.name.trim() || selector.schema_name || selector.pattern,
    );
  };

  // Resolve labels for summary card (avoid passing raw UUIDs into the recap).
  const sourcesQ = useConnections({ role: 'source', page_size: 100 });
  const sinksQ = useConnections({ role: 'sink', page_size: 100 });
  const appConfig = useAppConfig();

  // Runtime default comes from backend/.env so changing the platform policy
  // does not require rebuilding the frontend. Never overwrite a resumed draft
  // or a value the operator has already touched in this open wizard session.
  useEffect(() => {
    if (!open || isEdit || draftId || readerBudgetTouchedRef.current) return;
    const configured = appConfig.data?.batch_source_default_reader_budget;
    if (configured == null) return;
    const hardMax = appConfig.data?.batch_source_max_reader_budget ?? 10;
    setReaderBudget(Math.max(1, Math.min(hardMax, configured)));
  }, [appConfig.data, draftId, isEdit, open]);
  // The late-load threshold tracks the schedule until the operator sets one.
  // Choosing "Hằng ngày lúc 02:00" should already imply "tell me if it has not
  // finished 26 hours later" — nobody wants to translate a cadence into
  // minutes by hand, and the empty box proved they simply won't.
  useEffect(() => {
    if (!open || freshnessTouchedRef.current) return;
    if (isEdit && !hydrated) return;
    setFreshnessMinutes(defaultFreshnessMinutes(schedule));
  }, [hydrated, isEdit, open, schedule]);

  // An operator who turned the alert off keeps it off — reopening the wizard
  // must never silently re-arm it. A pipeline nobody has answered for is a
  // different case: it falls through to the schedule-derived default above,
  // which is how the pipelines that predate this field get covered at all.
  const freshnessQ = usePipelineFreshness(isEdit && open ? pipelineId : undefined);
  const setFreshness = useSetPipelineFreshness();
  useEffect(() => {
    if (!isEdit || !open || !freshnessQ.data?.configured) return;
    freshnessTouchedRef.current = true;
    setFreshnessMinutes(freshnessQ.data.minutes);
  }, [freshnessQ.data, isEdit, open]);

  const changeFreshness = (value: number | null) => {
    freshnessTouchedRef.current = true;
    setFreshnessMinutes(value);
  };

  /**
   * Persist the threshold once the pipeline itself exists.
   *
   * Deliberately after the save and deliberately non-fatal: the pipeline is
   * what the operator asked for, and losing an alert threshold must not make
   * a successful deploy look like a failure. They are told, and the field is
   * one click away on re-open.
   */
  const saveFreshness = async (id: string) => {
    try {
      await setFreshness.mutateAsync({ id, minutes: freshnessMinutes });
    } catch (e: unknown) {
      toast.warning(
        t('pipelines.wizardV2.freshnessSaveFailed', {
          msg: extractApiError(e, t('common.error')),
          defaultValue: 'Pipeline đã lưu, nhưng chưa đặt được cảnh báo nạp trễ: {{msg}}',
        }),
      );
    }
  };

  const sourceConn = sourcesQ.data?.items.find((c) => c.id === sourceId);
  const sourceReaderMax = Math.max(
    1,
    Math.min(
      appConfig.data?.batch_source_max_reader_budget ?? 10,
      sourceConn?.max_pool_size != null
        ? Math.max(
            1,
            sourceConn.max_pool_size - (sourceConn.db_type === 'oracle' ? 1 : 0),
          )
        : appConfig.data?.batch_source_default_reader_budget ?? 8,
    ),
  );

  // A source-specific pool can be lower than the platform maximum (TTS is 5,
  // for example). Clamp immediately when the operator switches source so the
  // wizard cannot save an apparently valid value that codegen later rejects.
  useEffect(() => {
    setReaderBudget((current) => Math.min(current, sourceReaderMax));
  }, [sourceReaderMax]);
  const sourceLabel = sourceConn?.name ?? '';
  // [081 / 2026-06-10] file/rest_api source → declaration mode (Step1FileSchema,
  // skip schema-automation Step 2, force full_load Step 3).
  const isFileOrApi =
    sourceConn?.db_type === 'file' || sourceConn?.db_type === 'rest_api';
  // [C1-C6 2026-05-18] Use connection slug as the technical prefix for
  // sink table names. Empty fallback before sourceConn hydrates — the
  // submit path re-computes after sourcesQ resolves.
  // The connection's target-table prefix wins, as on the backend
  // (effective_sink_table_prefix); the slug is only its fallback. Using the
  // slug ignored a prefix the operator set on the connection.
  const sourceSlug = sourceConn?.sink_table_prefix || sourceConn?.slug || '';
  const sinkConn = sinksQ.data?.items.find((c) => c.id === sinkId);
  // [2026-05-26] Reverted to source-slug prefix. Multiple sources can land
  // in the same `raw` namespace; using sinkSlug ("lake") for ALL sources
  // → `lake_public_transactions` collides across N source DBs that share
  // `public.transactions`. Source slug is the natural disambiguator.
  // Connection slug is locked immutable post-create (BE 072) to keep FQN
  // stable across renames.
  const sinkSlug = sinkConn?.slug ?? '';
  const prefixSlug = sourceSlug || sinkSlug;
  const sinkServiceLabel =
    sinksQ.data?.items.find((c) => c.id === sinkId)?.name ??
    appConfig.data?.sink_label ??
    'StarRocks';
  const managedSinkDatabase = appConfig.data?.lakehouse_database ?? '';
  const sinkLabel = `${managedSinkDatabase || '…'} (${sinkServiceLabel})`;

  const reset = () => {
    setStep(0);
    setSourceId('');
    setSinkId('');
    setTableMode('explicit');
    setSelected([]);
    setSelector(emptySelector());
    setSchemaCfg(defaultSchemaConfig());
    setSync({ sync_mode: 'full_load', watermark_column: null });
    setRules([]);
    setSinkOverrides({});
    setMeta({ name: '', description: '' });
    setSchedule(defaultSchedule());
    setFreshnessMinutes(null);
    freshnessTouchedRef.current = false;
    setReaderBudget(8);
    readerBudgetTouchedRef.current = false;
    setPerTableSync({});
    setFileTableName('');
    setFileColumns([]);
    setHydrated(false);
    currentDraftIdRef.current = null;
    draftHydratedRef.current = false;
    setDraftSavedAt(null);
    setDraftSaveError(null);
    editDirtyRef.current = false;
    dirtyArmedRef.current = false;
    basePipelineRef.current = null;
    baseSlicesRef.current = null;
    setConflict(null);
  };

  // Reset state whenever the dialog closes so the next open (even on a
  // different pipeline) starts from a clean slate.
  useEffect(() => {
    if (!open) reset();
  }, [open]);

  // [081 / 2026-06-10] File/API: giữ `selected` đồng bộ với bảng logic khai báo.
  // Toàn bộ downstream (collision check, Step4 sink override, buildPayload) đọc
  // `selected` → set 1 entry {schema:'', table: fileTableName}. force full_load.
  // [081 audit] Edit mode: KHÔNG chạy cho tới khi hydrated (tránh clobber
  // fileTableName/fileColumns vừa seed từ pipeline → clear selected oan).
  useEffect(() => {
    if (!isFileOrApi) return;
    if (isEdit && !hydrated) return;
    if (fileTableName.trim()) {
      setSelected([{ schema: '', table: fileTableName.trim() }]);
    } else {
      setSelected([]);
    }
    setTableMode('explicit');
    setSync({ sync_mode: 'full_load', watermark_column: null });
  }, [isFileOrApi, fileTableName, isEdit, hydrated]);

  // [C1-C6 / 2026-06-11 refactor] Default canonical `{slug}_{schema}_{table}`
  // KHÔNG còn auto-write vào sinkOverrides nữa. Trước đó effect ghi sẵn vào
  // override để display/collision đọc → bị race với prefixSlug pending +
  // không cover edit mode (rule mới chèn bảng mới sau hydrate). Bây giờ
  // computeSinkTable tự fallback canonical khi không có override + không có
  // rules — display, collision, submit dùng chung 1 hàm. Auto-Map All vẫn
  // còn cho user "lock-in" giá trị muốn customize.

  // Edit-mode hydration — Effect 1: seed pipeline state ngay khi pipeQ.data
  // sẵn sàng, KHÔNG chờ prefixSlug (sourcesQ có thể chậm hơn pipeQ).
  // Trước đây check `!prefixSlug` → kẹt "Đang tải pipeline..." khi sourcesQ
  // chưa resolve (race condition). Fix: hydrate sớm với sinkOverrides rỗng;
  // Effect 2 bên dưới recompute sinkOverrides khi prefixSlug có.
  useEffect(() => {
    if (open) openedAtRef.current = Date.now();
  }, [open]);

  useEffect(() => {
    if (!open || !isEdit || hydrated || !pipeQ.data) return;
    // Wait for the fetch made on open; a failed fetch falls back to the copy.
    if (
      pipeQ.dataUpdatedAt < openedAtRef.current &&
      pipeQ.errorUpdatedAt < openedAtRef.current
    ) return;
    const p = pipeQ.data;
    if (!hydrated) editVersionRef.current = p.version;
    basePipelineRef.current = p;
    const nextMode: Step1Mode =
      p.source_selector?.mode === 'pattern' ? 'pattern' : 'explicit';
    const nextRules = p.mapping_rules?.rules ?? [];
    setSourceId(p.source_connection_id);
    // sinkId stays empty in edit mode — Step0Connect renders a read-only
    // "datalake.raw" hint instead of the dropdown when readOnly=true.
    setSinkId('');
    setTableMode(nextMode);
    // [081 audit] File/API edit hydration — pipeline.tables[0] carry source_table
    // + field_mappings(col_type). Seed fileTableName/fileColumns để Step1FileSchema
    // hiện đúng schema đã lưu (không thì sync-effect clear sạch selected).
    const firstTbl = p.tables[0];
    const looksFileApi = !!firstTbl?.field_mappings?.some((m) => !!m.col_type);
    if (looksFileApi && firstTbl) {
      setFileTableName(firstTbl.source_table);
      setFileColumns(
        (firstTbl.field_mappings ?? [])
          .filter((m) => !!m.col_type)
          .map((m) => ({ name: m.sink || m.source, col_type: m.col_type as string })),
      );
    }
    if (nextMode === 'explicit') {
      setSelected(
        p.tables.map((tb) =>
          tb.source_set
            ? {
                schema: '',
                table: tb.source_table,
                sourceSet: tb.source_set,
                sinkTable: tb.sink_table,
                memberCount: tb.source_set.include?.length || undefined,
              }
            : {
                schema: tb.source_schema ?? '',
                table: tb.source_table,
              },
        ),
      );
      setSelector(emptySelector());
    } else {
      setSelected([]);
      setSelector({
        mode: 'pattern',
        schema_name: p.source_selector.schema_name ?? '',
        pattern: p.source_selector.pattern ?? '',
        exclude: p.source_selector.exclude ?? [],
      });
    }
    setSchemaCfg(normalizeSchemaConfig(p.mapping_rules?.schema));
    setSync({
      sync_mode: p.sync_mode,
      watermark_column: p.watermark_column,
    });
    setRules(nextRules);
    // sinkOverrides tính tạm với prefixSlug hiện tại (có thể rỗng);
    // Effect 2 recompute lại khi prefixSlug resolve.
    setSinkOverrides(deriveSinkOverrides(p.tables, nextRules, prefixSlug));
    // [D-056] Hydrate per-table sync_mode + watermark từ pipeline.tables[].
    const perTable: PerTableSyncMap = {};
    const mappings: Record<string, FieldMapping[]> = {};
    for (const tb of p.tables) {
      const key = `${tb.source_schema ?? ''}.${tb.source_table}`;
      mappings[key] = tb.field_mappings ?? [];
      perTable[key] = {
        sync_mode: tb.sync_mode,
        watermark_column: tb.watermark_column,
        delete_handling: tb.delete_handling,
        watermark_initial: tb.watermark_initial ?? null,
        watermark_value_kind: tb.watermark_value_kind ?? null,
        where_filter: tb.where_filter ?? null,
        partition_column: tb.partition_column ?? null,
        reader_parallelism: tb.reader_parallelism ?? null,
        partition_splits: tb.partition_splits ?? null,
        partition_lower_bound: tb.partition_lower_bound ?? null,
        partition_upper_bound: tb.partition_upper_bound ?? null,
        partition_values: tb.partition_values ?? null,
        read_split_mode: tb.read_split_mode ?? null,
      };
    }
    setPerTableSync(perTable);
    setSavedMappings(mappings);
    setMeta({ name: p.name, description: p.description ?? '' });
    setSchedule({
      schedule_type: p.schedule_type,
      depends_on_pipeline_id: p.depends_on_pipeline_id,
      cron_expression: p.cron_expression,
    });
    setReaderBudget(p.parallelism);
    setStep(rehydrateStepRef.current ?? Math.max(0, Math.min(initialStep, STEPS.length - 1)));
    rehydrateStepRef.current = null;
    setHydrated(true);
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [open, isEdit, hydrated, pipeQ.data, pipeQ.dataUpdatedAt, pipeQ.errorUpdatedAt, initialStep]);

  // Effect 2: recompute sinkOverrides khi prefixSlug resolve (sourcesQ chậm
  // hơn pipeQ). Chỉ chạy SAU hydration và khi slug thay đổi từ '' → giá trị
  // thật. Dùng deriveSinkOverrides với slug mới để xóa ghost-overrides.
  // [2026-06-24] No-op khi value mới ≡ hiện tại (JSON-equal) — tránh React
  // re-render thừa + ngăn dirty latch bắt nhầm re-derivation không thay đổi.
  useEffect(() => {
    if (!isEdit || !hydrated || !prefixSlug || !pipeQ.data) return;
    const p = pipeQ.data;
    const nextRules = p.mapping_rules?.rules ?? [];
    const next = deriveSinkOverrides(p.tables, nextRules, prefixSlug);
    setSinkOverrides((prev) => {
      if (JSON.stringify(prev) === JSON.stringify(next)) return prev;
      return next;
    });
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [isEdit, hydrated, prefixSlug]);

  // [2026-05-28] Edit-mode dirty latch. Once pipeline hydrated, any subsequent
  // change to a persisted slice flips editDirtyRef.current = true. We do NOT
  // reset it after that point in this open-session — the close-handler clears
  // via reset() when the dialog actually closes (or after a successful save).
  // Why coarse-grained: deep-diff would mis-flag normalization (null→''),
  // and missing a warn = lost work; extra warn = one extra click.
  //
  // [2026-06-23 fix false-positive] Hydration chạy 2 effect: (1) seed state
  // ngay khi pipeQ.data, (2) re-derive sinkOverrides khi prefixSlug resolve.
  // Effect 2 set lại sinkOverrides → fires dirty effect lần 2 → cờ dirty
  // bị bật dù user chưa sửa gì.
  //
  // [2026-06-24 triệt để] Fix cũ (setTimeout(0) sau hydrated) RACE với Effect 2:
  // arm xong rồi Effect 2 mới fires → setSinkOverrides → dirty effect bắt được.
  // Bây giờ: arm CHỜ tới khi `sourcesQ` & `sinksQ` đã load xong (prefixSlug
  // ổn định, Effect 2 đã chạy xong). Combine với JSON-equal guard ở Effect 2
  // = 2 lớp bảo vệ: dù Effect 2 có fires thêm cũng no-op state.
  // One comparable string per form section, for "what did I change".
  const editSlices = (): SectionFingerprints => ({
    meta: JSON.stringify(meta),
    tables: JSON.stringify([
      sourceId, tableMode, selected, selector, schemaCfg, sync, rules,
      sinkOverrides, perTableSync, savedMappings, fileTableName, fileColumns,
    ]),
    schedule: JSON.stringify([
      schedule.schedule_type,
      schedule.schedule_type === 'cron' ? schedule.cron_expression ?? null : null,
      schedule.schedule_type === 'event' ? schedule.depends_on_pipeline_id ?? null : null,
    ]),
    readers: JSON.stringify(readerBudget),
  });
  const editSlicesRef = useRef(editSlices);
  useEffect(() => {
    editSlicesRef.current = editSlices;
  });
  const dirtyArmedRef = useRef(false);
  useEffect(() => {
    if (!open || !isEdit || !hydrated) {
      dirtyArmedRef.current = false;
      return;
    }
    if (dirtyArmedRef.current) return;
    // Đợi mọi metadata query liên quan hydration settle. sourcesQ/sinksQ
    // resolve → prefixSlug + display labels final → Effect 2 đã commit
    // setSinkOverrides cuối cùng. Chỉ sau đó mới arm dirty latch.
    if (sourcesQ.isLoading || sinksQ.isLoading) return;
    // 50ms cushion để effect Effect 2 + dirty-tracking effect process
    // setSinkOverrides queued state update trước khi arm chính thức.
    const id = window.setTimeout(() => {
      dirtyArmedRef.current = true;
      // The baseline "what I changed" is measured against.
      baseSlicesRef.current = editSlicesRef.current();
    }, 50);
    return () => window.clearTimeout(id);
  }, [open, isEdit, hydrated, sourcesQ.isLoading, sinksQ.isLoading]);

  useEffect(() => {
    if (!open || !isEdit || !hydrated) return;
    if (!dirtyArmedRef.current) return;
    editDirtyRef.current = true;
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [
    open,
    isEdit,
    hydrated,
    // Same persisted slices the draft autosave tracks. tableMode cannot change
    // in the wizard, so skip it.
    selected,
    selector,
    schemaCfg,
    sync,
    rules,
    sinkOverrides,
    meta,
    schedule,
    readerBudget,
    perTableSync,
    fileTableName,
    fileColumns,
  ]);

  // [K-12 / K-7 2026-05-16] Draft hydration on open (create mode only).
  // Runs once per open-session: if a `draftId` is provided AND we haven't
  // already restored it, load the snapshot and seed all wizard state. If
  // no draftId, mint a new one — the autosave effect below will persist
  // under that id so the user can resume after closing the tab.
  useEffect(() => {
    if (!open || isEdit) return;
    if (draftHydratedRef.current) return;
    if (draftId) {
      const rec = loadDraft(draftId);
      if (rec) {
        const p = rec.payload;
        // Drafts saved while the wizard had 5 steps can carry step=4, which
        // renders nothing now — clamp to the last real step.
        setStep(Math.min(Math.max(0, p.step), WIZARD_V2_TOTAL_STEPS - 1));
        setSourceId(p.source_connection_id);
        // No mode toggle any more: a draft saved in pattern mode reopens as
        // a table list rather than in a mode the operator cannot leave.
        setTableMode('explicit');
        setSelected(p.selected);
        setSelector(p.selector);
        setSchemaCfg(normalizeSchemaConfig(p.schema_cfg));
        setSync(p.sync);
        setRules(p.rules);
        setSinkOverrides(p.sink_overrides);
        setMeta(p.meta);
        setSchedule(p.schedule);
        setReaderBudget(p.reader_budget ?? 8);
        setPerTableSync(p.per_table_sync);
        setFileTableName(p.file_table_name ?? '');
        setFileColumns(p.file_columns ?? []);
        currentDraftIdRef.current = draftId;
        setDraftSavedAt(new Date(rec.meta.updated_at));
      } else {
        // Draft was deleted/expired between list view and open — start fresh
        // under a new id instead of orphaning the URL state.
        currentDraftIdRef.current = newDraftId();
      }
    } else {
      currentDraftIdRef.current = newDraftId();
    }
    draftHydratedRef.current = true;
  }, [open, isEdit, draftId]);

  // [K-12] Debounced autosave. Fires whenever any persisted slice changes
  // in create mode. 1.5s debounce — long enough that fast typing doesn't
  // thrash localStorage, short enough that an accidental close + reopen
  // loses ≤ a few characters.
  const persistDraft = () => {
    const id = currentDraftIdRef.current;
    if (isEdit || !id) return true;
      try {
      const rec = saveDraft(id, meta.name.trim(), {
        step,
        source_connection_id: sourceId,
        table_mode: tableMode,
        selected,
        selector,
        schema_cfg: schemaCfg,
        sync,
        rules,
        sink_overrides: sinkOverrides,
        meta,
        schedule,
        file_table_name: fileTableName,
        file_columns: fileColumns,
        reader_budget: readerBudget,
        per_table_sync: perTableSync,
      });
      setDraftSavedAt(new Date(rec.meta.updated_at));
      setDraftSaveError(null);
      return true;
      } catch (error) {
        setDraftSaveError(String(error instanceof Error ? error.message : error));
        return false;
      }
  };
  const persistDraftRef = useRef(persistDraft);
  persistDraftRef.current = persistDraft;

  useEffect(() => {
    if (!open || isEdit) return;
    if (!draftHydratedRef.current) return;
    const id = currentDraftIdRef.current;
    if (!id) return;
    // Skip empty initial state — saving a brand-new blank draft as the user
    // opens the dialog would pollute the K-7 drafts page with phantom entries.
    const isEmpty =
      !sourceId &&
      selected.length === 0 &&
      !meta.name.trim() &&
      !selector.schema_name &&
      !selector.pattern;
    if (isEmpty) return;
    // [Module4 P0-3 / 2026-05-19] Edits coming through this effect mean state
     // mutated since last write. Track timestamp so hasUnsavedWork() can compare
     // against draftSavedAt below.
    lastEditAtRef.current = Date.now();
    const handle = window.setTimeout(persistDraft, 1500);
    return () => window.clearTimeout(handle);
  }, [
    open,
    isEdit,
    step,
    sourceId,
    tableMode,
    selected,
    selector,
    schemaCfg,
    sync,
    rules,
    sinkOverrides,
    meta,
    schedule,
    readerBudget,
    perTableSync,
    fileTableName,
    fileColumns,
  ]);

  // [Module4 P0-3 / 2026-05-19] Native tab close warning. Browser shows the
  // generic "Changes you made may not be saved" dialog; can't be customized.
  // Only the act of returnValue assignment matters — string content ignored.
  useEffect(() => {
    if (!open) return;
    const handler = (e: BeforeUnloadEvent) => {
      if (!hasUnsavedWork()) return;
      if (!isEdit) persistDraftRef.current();
      e.preventDefault();
      e.returnValue = '';
    };
    window.addEventListener('beforeunload', handler);
    return () => window.removeEventListener('beforeunload', handler);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [open, isEdit, sourceId, selected.length, meta.name, selector.schema_name, selector.pattern, draftSavedAt]);

  const close = (o: boolean) => {
    // [Module4 P0-3 / 2026-05-19] Trap in-app close on dirty wizard.
    // beforeunload only catches tab close — clicking outside the Dialog or
    // pressing Esc takes a different path through onOpenChange.
    if (!o && hasUnsavedWork()) {
      setClosePending(true);
      return;
    }
    onOpenChange(o);
  };

  const confirmClose = () => {
    if (!persistDraft()) { setClosePending(false); return; }
    setClosePending(false);
    onOpenChange(false);
  };

  // Incremental needs a concrete, reviewable table list. Freeze the current
  // pattern result here (not silently at Deploy), then let Smart Detect render
  // suggestions while the operator explicitly confirms every watermark.
  const convertPatternToExplicit = async (): Promise<boolean> => {
    if (tableMode !== 'pattern') return true;
    if (!selector.schema_name?.trim() || !selector.pattern?.trim()) {
      toast.error(t('pipelines.wizardV2.errPatternIncomplete'));
      return false;
    }
    try {
      const expanded = await expandPattern.mutateAsync({
        connection_id: sourceId,
        schema_name: selector.schema_name.trim(),
        pattern: selector.pattern.trim(),
        exclude: (selector.exclude ?? []).filter((item) => item.trim() !== ''),
      });
      if (expanded.items.length === 0) {
        toast.error(t('pipelines.wizardV2.patternEmpty'));
        return false;
      }
      if (expanded.truncated) {
        toast.error(
          t(
            'pipelines.wizardV2.patternFreezeTruncated',
            'Pattern khớp {{total}} bảng nhưng chỉ đọc được {{shown}} bảng. Hãy thu hẹp pattern trước khi chọn “Chỉ lấy dữ liệu mới”.',
            { total: expanded.total, shown: expanded.items.length },
          ),
        );
        return false;
      }

      const frozen = expanded.items.map((item) => ({
        schema: item.schema_name,
        table: item.table_name,
      }));
      const nextPerTable: PerTableSyncMap = {};
      frozen.forEach((row) => {
        nextPerTable[rowKey(row)] = {
          sync_mode: 'incremental',
          watermark_column: null,
          delete_handling: 'none',
          watermark_initial: null,
          watermark_value_kind: null,
          where_filter: null,
        };
      });
      setSelected(frozen);
      setTableMode('explicit');
      setSelector(emptySelector());
      setSync({ sync_mode: 'incremental', watermark_column: null });
      setPerTableSync(nextPerTable);
      setSchemaCfg((current) => ({
        ...current,
        auto_add_tables: false,
        on_breaking_change: 'pause',
      }));
      toast.info(
        t(
          'pipelines.wizardV2.patternFrozen',
          'Đã cố định {{count}} bảng hiện tại. Hãy xác nhận cột mốc cho từng bảng.',
          { count: frozen.length },
        ),
      );
      return true;
    } catch (error) {
      toast.error(extractApiError(error, t('common.error')));
      return false;
    }
  };

  // Per-step validation — surfaces error text via toast on Next click.
  const nextBlock = useMemo((): string | null => {
    if (appConfig.isLoading || !managedSinkDatabase) {
      return t('pipelines.wizardV2.errConfigUnavailable');
    }
    if (step === 0) {
      if (!sourceId) return t('pipelines.wizardV2.errSource');
      // Sink is always Iceberg-internal (env USE_ICEBERG_SINK) — sink_connection_id
      // is never sent to BE. Only block if user explicitly picked a sink that
      // then disappeared (stale sinkId pointing to deleted connection).
      return null;
    }
    if (step === 1) {
      // [081] File/API declaration mode — validate tên bảng + cột.
      if (isFileOrApi) {
        if (!fileTableName.trim()) {
          return t('pipelines.wizardV2.fileSchema.errTableName');
        }
        const validCols = fileColumns.filter((c) => c.name.trim());
        if (validCols.length === 0) {
          return t('pipelines.wizardV2.fileSchema.errNoColumns');
        }
        // Cột trùng tên → SeaTunnel schema sẽ vỡ.
        const names = validCols.map((c) => c.name.trim().toLowerCase());
        if (new Set(names).size !== names.length) {
          return t('pipelines.wizardV2.fileSchema.errDupColumns');
        }
        // [081 audit] Tên cột phải là identifier hợp lệ (BE FieldMapping.sink
        // validate → 422 nếu sai). Bắt sớm ở FE.
        const badName = validCols.find((c) => !isValidColName(c.name));
        if (badName) {
          return t('pipelines.wizardV2.fileSchema.errColName', {
            name: badName.name.trim(),
          });
        }
        return null;
      }
      if (tableMode === 'explicit') {
        if (selected.length === 0) return t('pipelines.wizardV2.errNoTables');
        const sets = selected.filter((r) => r.sourceSet).length;
        if (sets > 0 && sets < selected.length) {
          return 'Pipeline gộp bảng không chứa bảng thường — tách bảng thường sang pipeline khác.';
        }
      } else {
        if (!selector.schema_name?.trim()) return t('pipelines.wizardV2.errPatternSchema');
        if (!selector.pattern?.trim()) return t('pipelines.wizardV2.errPatternGlob');
      }
      return null;
    }
    if (step === 2) {
      // [081] File/API luôn full_load — bỏ qua validation watermark.
      if (isFileOrApi) return null;
      if (tableMode === 'pattern' && sync.sync_mode === 'incremental') {
        return t(
          'pipelines.wizardV2.patternMustFreeze',
          'Cố định danh sách bảng hiện tại trước khi tiếp tục với “Chỉ lấy dữ liệu mới”.',
        );
      }
      // [D-056] Per-table watermark validation thay vì pipeline-level. Chỉ
      // gate ở Step 3 cho explicit mode — pattern mode pre-expand ở submit
      // sẽ validate lại sau khi detect chạy.
      if (tableMode === 'explicit') {
        const missing: string[] = [];
        for (const row of selected) {
          if (row.sourceSet) continue; // the month comes from the table name
          const key = `${row.schema ?? ''}.${row.table}`;
          const per = perTableSync[key];
          const rowMode = per?.sync_mode ?? sync.sync_mode;
          if (rowMode === 'incremental' && !per?.watermark_column?.trim()) {
            missing.push(key);
          }
          const storedKind = per?.watermark_value_kind;
          const inferredPeriodKind = per?.watermark_column
            ? inferEncodedDateNameKind(per.watermark_column)
            : null;
          // Loading needs no format (`>` orders both YYYYMM and YYYYMMDD); a
          // typed start value does — `KY_CUOC >= 20260101` finds nothing in 202601.
          if (
            rowMode === 'incremental'
            && per?.watermark_column?.trim()
            && per?.watermark_initial?.trim()
            && (
              storedKind === 'date_key'
              || storedKind === 'unknown'
              || (!storedKind && inferredPeriodKind === 'date_key')
            )
          ) {
            return t(
              'pipelines.wizardV2.step3.watermarkFormatRequiredForTable',
              'Bảng {{table}}: chọn dạng giá trị của cột mốc để hiểu đúng mốc bắt đầu đã nhập.',
              { table: key },
            );
          }
          if (rowMode === 'incremental' && fixedPointLiteral(per?.watermark_initial) === '') {
            return t(
              'pipelines.wizardV2.step3.wmPointFixedRequiredForTable',
              'Bảng {{table}}: nhập giá trị cố định cho {{column}}.',
              { table: key, column: per?.watermark_column ?? '' },
            );
          }
          if (
            rowMode === 'incremental'
            && per?.watermark_initial?.trim()
            && !isLiteralValid(per.watermark_initial, per.watermark_value_kind ?? 'unknown')
          ) {
            return t(
              'pipelines.wizardV2.step3.invalidWatermarkValueForTable',
              'Mốc của bảng {{table}} chưa đúng định dạng đã chọn.',
              { table: key },
            );
          }
        }
        if (missing.length > 0) {
          return t('pipelines.wizardV2.errWatermarkPerTable', {
            count: missing.length,
            sample: missing.slice(0, 3).join(', '),
          });
        }
      }
      return null;
    }
    if (step === 3 || step === 4) {
      if (!meta.name.trim()) return t('pipelines.wizardV2.errName');
      if (schedule.schedule_type === 'event' && !schedule.depends_on_pipeline_id) return t('batchOps.chooseDependency');
      if (schedule.schedule_type === 'cron') {
        const trimmed = schedule.cron_expression?.trim() ?? '';
        if (!trimmed) return t('pipelines.wizardV2.errCron');
        // [Module4 P0-5 / 2026-05-19] Block Deploy nếu cron không parse được.
        // cronstrue throw → checkCron trả error → block ngay ở Step 4 thay vì
        // để BE 422 sau khi user đã đóng wizard.
        const ck = checkCron(trimmed);
        if (!ck.valid) {
          return t('pipelines.wizardV2.errCronInvalid', { error: ck.error });
        }
      }
      return null;
    }
    return null;
  }, [step, sourceId, sinkId, isEdit, tableMode, selected, selector, sync, meta, schedule, perTableSync, isFileOrApi, fileTableName, fileColumns, appConfig.isLoading, managedSinkDatabase, t]);

  // Build POST /pipelines or PUT /pipelines/{id} payload from wizard state.
  // Same shape for both — backend PipelineUpdate accepts the full create
  // payload (all fields Optional).
  const buildPayload = (): PipelineCreatePayload => {
    // [D-038 Amend] auto_add_tables is hidden in explicit mode — force-clear
    // any stale `true` from a prior pattern-mode toggle so it never reaches
    // the backend in explicit deployments. The column policy is fixed.
    const normalizedSchemaCfg = normalizeSchemaConfig(schemaCfg);
    const effectiveSchemaCfg: SchemaAutomationConfig =
      tableMode === 'explicit'
        ? { ...normalizedSchemaCfg, auto_add_tables: false }
        : normalizedSchemaCfg;
    const base: PipelineCreatePayload = {
      name: meta.name.trim(),
      description: meta.description.trim() || null,
      source_connection_id: sourceId,
      sink_database: managedSinkDatabase,
      sink_schema: managedSinkDatabase || DEFAULT_SINK_SCHEMA,
      sync_mode: sync.sync_mode,
      watermark_column:
        sync.sync_mode === 'incremental' ? sync.watermark_column?.trim() || null : null,
      schedule_type: schedule.schedule_type,
      depends_on_pipeline_id: schedule.schedule_type === 'event' ? schedule.depends_on_pipeline_id : null,
      cron_expression:
        schedule.schedule_type === 'cron'
          ? schedule.cron_expression?.trim() || null
          : null,
      parallelism: readerBudget,
      mapping_rules: {
        schema: effectiveSchemaCfg,
        rules,
        sink_schema: managedSinkDatabase || DEFAULT_SINK_SCHEMA,
      },
    };

    // [081 / 2026-06-10] File/REST_API: 1 bảng logic, schema khai báo tay.
    // field_mappings carry {source, sink, transform:NONE, col_type} → codegen
    // render SeaTunnel schema.fields. Luôn full_load.
    if (isFileOrApi) {
      const key = `.${fileTableName.trim()}`;
      const sinkTable =
        sinkOverrides[key]?.trim() ||
        buildDefaultSinkTable(prefixSlug, '', fileTableName.trim());
      base.tables = [
        {
          source_schema: null,
          source_table: fileTableName.trim(),
          sink_table: sinkTable,
          field_mappings: fileColumns
            .filter((c) => c.name.trim())
            .map((c) => ({
              source: c.name.trim(),
              sink: c.name.trim(),
              transform: 'NONE' as const,
              col_type: c.col_type,
            })),
          sync_mode: 'full_load',
          watermark_column: null,
          delete_handling: 'none',
        },
      ];
      base.source_schema = null;
      return base;
    }

    if (tableMode === 'explicit') {
      // [D-053 Layer 3] Không silent rewrite. Compute thẳng sink_table từ
      // override (key = `schema.table`) hoặc rules. Detect collision đã được
      // gate ở submit (xem onSubmit) → khi đến đây phải là clean.
      // [D-056] Per-table sync_mode/watermark từ perTableSync map. Fallback
      // pipeline-level cho row chưa có entry (vd user pick full_load → map
      // rỗng).
      const tables: PipelineTableInput[] = selected.map((row) => {
        if (row.sourceSet) {
          // [OpenSpec 011] The backend derives the rest (sync mode from the
          // kind, no watermark, no mappings) from the set itself.
          return {
            source_schema: null,
            source_table: row.table,
            sink_table: row.sinkTable ?? computeSinkTable(row, rules, sinkOverrides, prefixSlug),
            source_set: row.sourceSet,
            field_mappings: [],
            sync_mode: row.sourceSet.kind === 'periodic' ? 'incremental' : 'full_load',
            watermark_column: null,
            delete_handling: 'none',
          };
        }
        const key = `${row.schema ?? ''}.${row.table}`;
        const per = perTableSync[key];
        const rowMode: SyncMode = per?.sync_mode ?? sync.sync_mode;
        const partitionValues = per?.partition_values?.trim() || null;
        return {
          source_schema: row.schema || null,
          source_table: row.table,
          // [C1-C6 2026-05-18] sink_table fallback chain (override > rules >
          // canonical `{slug}_{schema}_{table}`) — dùng chung computeSinkTable
          // với display + collision để 3 layer luôn khớp giá trị backend lưu.
          sink_table: computeSinkTable(row, rules, sinkOverrides, prefixSlug),
          field_mappings: savedMappings[key] ?? [],
          sync_mode: rowMode,
          watermark_column:
            rowMode === 'incremental' ? per?.watermark_column ?? null : null,
          // [2026-06-11] Mốc bắt đầu — chỉ gửi khi incremental + có watermark.
          watermark_initial:
            rowMode === 'incremental' && per?.watermark_column
              ? per?.watermark_initial ?? null
              : null,
          watermark_value_kind:
            rowMode === 'incremental' && per?.watermark_column
              ? per?.watermark_value_kind ?? null
              : null,
          // [D-056 Phase 2] BE reject delete_handling != 'none' khi full_load
          // → coerce ở FE để khỏi bị 422.
          delete_handling:
            rowMode === 'incremental' ? per?.delete_handling ?? 'none' : 'none',
          where_filter: per?.where_filter?.trim() || null,
          partition_column: per?.partition_column?.trim() || null,
          reader_parallelism: per?.reader_parallelism ?? null,
          // A value domain and a numeric range are two different reader
          // strategies for the same column; BE rejects sending both, so drop
          // any range settings left over from before the domain was filled in.
          partition_splits: partitionValues ? null : per?.partition_splits ?? null,
          partition_lower_bound: partitionValues
            ? null
            : per?.partition_lower_bound?.trim() || null,
          partition_upper_bound: partitionValues
            ? null
            : per?.partition_upper_bound?.trim() || null,
          partition_values: partitionValues,
          read_split_mode: per?.read_split_mode ?? null,
        };
      });
      base.tables = tables;
      // One table: its mode is the pipeline's. Left at the step default, the
      // pipeline read full_load over an incremental table, and a later save
      // without `tables` copied that back onto the table (01/10).
      if (tables.length === 1) base.sync_mode = tables[0].sync_mode ?? base.sync_mode;
      else if (tables.length > 0 && tables.every((tb) => tb.sync_mode === 'incremental')) base.sync_mode = 'incremental';
      base.source_schema = selected[0]?.schema || null;
    } else {
      // Pattern mode — lazy expand at trigger (D-033).
      base.source_schema = selector.schema_name?.trim() || null;
      base.source_selector = {
        mode: 'pattern',
        schema_name: selector.schema_name!.trim(),
        pattern: selector.pattern!.trim(),
        exclude: (selector.exclude ?? []).filter((x) => x.trim() !== ''),
      };
    }
    return base;
  };

  const checkCrossCollisionsOrConfirm = async (sinkTablesToCheck: string[]): Promise<boolean> => {
    const names = [...new Set(sinkTablesToCheck.filter((name) => name.trim()))];
    if (!names.length) return true;
    try {
      const { data } = await api.get<{ collisions: { sink_table: string; pipeline_name: string }[] }>('/pipelines/sink-collisions', {
        params: { sink_schema: managedSinkDatabase || DEFAULT_SINK_SCHEMA, names: names.join(','), exclude: isEdit ? pipelineId : undefined },
      });
      if (!data.collisions.length) return true;
      toast.error(t('pipelines.wizardV2.targetOwned', 'Bảng đích đã thuộc pipeline khác. Hãy đổi tên đích hoặc mở pipeline hiện có.'), {
        description: data.collisions.slice(0, 5).map((item) => `${item.sink_table} (${item.pipeline_name})`).join(', '),
      });
      return false;
    } catch (error) {
      toast.error(extractApiError(error, t('pipelines.wizardV2.targetCheckRetry', 'Chưa kiểm tra được bảng đích. Hãy thử lại trước khi lưu.')));
      return false;
    }
  };

  const onSubmit = async () => {
    if (nextBlock) {
      toast.error(nextBlock);
      return;
    }

    // Defense in depth for resumed legacy drafts. The normal UI freezes a
    // pattern immediately when Incremental is selected, so Deploy must never
    // expand a hidden or possibly truncated list.
    if (tableMode === 'pattern' && sync.sync_mode === 'incremental') {
      toast.error(
        t(
          'pipelines.wizardV2.patternMustFreeze',
          'Cố định danh sách bảng hiện tại trước khi tiếp tục với “Chỉ lấy dữ liệu mới”.',
        ),
      );
      return;
    }

    // [D-053 Layer 3] Hard block deploy nếu còn collision. Không silent
    // rewrite — buộc user resolve trong Step 4 (banner + actions).
    if (tableMode === 'explicit') {
      // [P4] Validate length + charset của mọi sink_table trước collision check.
      // Identifier xấu gây 500 ở DDL stage chứ không phải 422 ở validate stage
      // → bắt FE trước.
      const invalids: { key: string; reason: string; len: number }[] = [];
      for (const row of selected) {
        const key = rowKey(row);
        const sinkVal = computeSinkTable(row, rules, sinkOverrides, prefixSlug);
        const v = validateSinkTable(sinkVal);
        if (!v.valid) invalids.push({ key, reason: v.reason!, len: v.length });
      }
      if (invalids.length > 0) {
        const first = invalids[0];
        toast.error(
          t('pipelines.wizardV2.invalidSinkBlocked', {
            count: invalids.length,
            key: first.key,
            reason: t(`pipelines.wizardV2.collision.invalid.${first.reason}`, {
              max: SINK_TABLE_MAX_LENGTH,
              len: first.len,
            }),
          }),
        );
        return;
      }
      const collisions = detectCollisions(selected, rules, sinkOverrides, prefixSlug);
      if (collisions.length > 0) {
        toast.error(
          t('pipelines.wizardV2.collisionBlocked', {
            count: collisions.length,
            sample: collisions.slice(0, 3).map((c) => c.sinkTable).join(', '),
          }),
        );
        return;
      }
      // [Module4 P1-1 / 2026-05-19] Cross-pipeline sink_table collision —
      // explicit mode. Pattern mode handled separately above after expand.
      const sinkNamesExplicit = selected.map((row) =>
        computeSinkTable(row, rules, sinkOverrides, prefixSlug),
      );
      const proceedExplicit = await checkCrossCollisionsOrConfirm(sinkNamesExplicit);
      if (!proceedExplicit) return;
    }
    if (isEdit) {
      await submitEdit({ ...buildPayload(), expected_version: editVersionRef.current });
      return;
    }
    try {
      const created = await create.mutateAsync(buildPayload());
      await saveFreshness(created.id);
      // [K-12] Successful deploy — drop the draft.
      if (currentDraftIdRef.current) deleteDraft(currentDraftIdRef.current);
      toast.success(t('pipelines.wizardV2.deployed', { name: created.name }));
      close(false);
      navigate(`/pipelines/${created.id}`);
    } catch (e: unknown) {
      const msg = extractApiError(e, t('common.error'));
      toast.error(t('pipelines.wizardV2.deployFailed', { msg }));
    }
  };

  const submitEdit = async (payload: PipelineUpdatePayload, merged = false) => {
    try {
      const updated = await saveEdit(payload);
      await saveFreshness(updated.id);
      toast.success(
        merged
          ? t('pipelines.wizardV2.conflict.savedMerged', { name: updated.name })
          : t('pipelines.wizardV2.saved', { name: updated.name }),
      );
      editDirtyRef.current = false;
      setConflict(null);
      close(false);
      onSaveSuccess?.();
    } catch (e: unknown) {
      const versionConflict = readVersionConflict(e);
      if (versionConflict && pipelineId) {
        await openConflict(versionConflict);
        return;
      }
      const msg = extractApiError(e, t('common.error'));
      toast.error(t('pipelines.wizardV2.saveFailed', { msg }));
    }
  };

  /** Someone saved first: work out who changed what, then let the operator choose. */
  const openConflict = async (info: VersionConflict) => {
    let latest: Pipeline;
    try {
      latest = (await api.get<Pipeline>(`/pipelines/${pipelineId}`)).data;
    } catch (e: unknown) {
      toast.error(t('pipelines.wizardV2.saveFailed', { msg: extractApiError(e, t('common.error')) }));
      return;
    }
    latestRef.current = latest;
    setConflict({
      ...info,
      savedAt: info.savedAt ?? latest.updated_at,
      mine: changedSections(baseSlicesRef.current, editSlices()),
      theirs: basePipelineRef.current
        ? changedSections(pipelineFingerprints(basePipelineRef.current), pipelineFingerprints(latest))
        : [...EDIT_SECTIONS],
    });
  };
  /** Drop this form's edits and load the saved pipeline, without a page reload. */
  const reloadLatest = () => {
    rehydrateStepRef.current = step;
    reset();
    openedAtRef.current = Date.now();
    void pipeQ.refetch();
    // The late-load threshold lives on its own endpoint; reapply what is saved.
    void freshnessQ.refetch().then((res) => {
      if (res.data?.configured) {
        freshnessTouchedRef.current = true;
        setFreshnessMinutes(res.data.minutes);
      }
    });
    toast.info(t('pipelines.wizardV2.conflict.reloaded'));
  };

  /** Save only the sections this operator changed, on top of the new version. */
  const applyMine = async () => {
    const latest = latestRef.current;
    if (!conflict || !latest) return;
    await submitEdit(
      { ...pickSections(buildPayload(), conflict.mine), expected_version: latest.version },
      true,
    );
  };

  const onNext = () => {
    if (nextBlock) {
      toast.error(nextBlock);
      return;
    }
    if (step < WIZARD_V2_TOTAL_STEPS - 1) {
      setStep((s) => s + 1);
      return;
    }
    void onSubmit();
  };

  const onBack = () => setStep((s) => Math.max(0, s - 1));

  const isFinal = step === WIZARD_V2_TOTAL_STEPS - 1;
  const nextDisabled = nextBlock !== null;
  const isSubmitting = create.isPending || update.isPending;

  // Hold the wizard body until edit-mode hydration completes — prevents flash
  // of an empty wizard before pipeline data lands.
  // hydrationLoading: đợi pipeQ load + hydrate xong. Không cần đợi sourcesQ
  // (sinkOverrides recompute ở Effect 2 sau khi prefixSlug ready, nhưng UI
  // đã có thể hiển thị với slug rỗng tạm — không kẹt màn hình loading nữa).
  const hydrationLoading = isEdit && (!hydrated || pipeQ.isLoading);

  return (
    <Dialog open={open} onOpenChange={close}>
      <DialogContent contentInsideOverlay className="flex h-[min(92dvh,820px)] max-h-[calc(100dvh-1rem)] w-[calc(100vw-1rem)] min-w-0 max-w-6xl flex-col gap-0 overflow-hidden p-0 transition-none sm:w-[95vw]">
        <DialogHeader className="min-w-0 shrink-0 px-4 pb-2 pr-12 pt-5 text-left sm:px-6 sm:pr-12">
          <DialogTitle className="flex items-center gap-2">
            {isEdit
              ? t('pipelines.wizardV2.titleEdit')
              : t('pipelines.wizardV2.title')}

          </DialogTitle>
          {!isEdit && draftSavedAt && (
            <p
              className="inline-flex items-center gap-1 text-[11px] font-normal text-muted-foreground mt-0.5"
              title={formatAppDateTime(draftSavedAt)}
            >
              <Save className="h-3 w-3" />
              {t('pipelines.wizardV2.draftSavedLocally', 'Đã lưu nháp trên trình duyệt này')}
            </p>
          )}
          {draftSaveError && <p role="alert" className="text-xs text-destructive">{draftSaveError}</p>}
        </DialogHeader>
        <WizardLayout
          step={step}
          steps={STEPS}
          onCancel={() => close(false)}
          onBack={onBack}
          onNext={onNext}
          nextDisabled={nextDisabled || hydrationLoading}
          nextBlockReason={hydrationLoading ? null : nextBlock}
          isSubmitting={isSubmitting}
          isFinal={isFinal}
          submitLabelKey={
            isEdit ? 'pipelines.wizardV2.saveButton' : 'pipelines.wizardV2.deploy'
          }
        >
          {hydrationLoading ? (
            <div className="text-sm text-muted-foreground py-10 text-center">
              {t('pipelines.wizardV2.loading')}
            </div>
          ) : (
            <>
              {step === 0 && (
                <Step0Connect
                  sourceConnectionId={sourceId}
                  onSourceChange={setSourceId}
                  readOnly={isEdit}
                />
              )}
              {step === 1 && (
                isFileOrApi ? (
                  <Step1FileSchema
                    dbType={sourceConn?.db_type ?? 'file'}
                    connectionId={sourceId}
                    tableName={fileTableName}
                    setTableName={setFileTableName}
                    columns={fileColumns}
                    setColumns={setFileColumns}
                  />
                ) : (
                  <Step1Tables
                    connectionId={sourceId}
                    mode={tableMode}
                    selected={selected}
                    setSelected={setSelected}
                    selector={selector}
                    setSelector={setSelector}
                  />
                )
              )}
              {step === 2 && (
                isFileOrApi ? (
                  <div className="flex items-start gap-2 rounded-md border bg-muted/30 p-4 text-sm text-muted-foreground">
                    <span>{t('pipelines.wizardV2.fileSchema.fullLoadOnly')}</span>
                  </div>
                ) : tableMode === 'explicit' && selected.length > 0 && selected.every((r) => r.sourceSet) ? (
                  <SourceSetSummary rows={selected} schedule={schedule} setSchedule={setSchedule} />
                ) : (
                  <Step3Sync
                    value={sync}
                    onChange={setSync}
                    connectionId={sourceId}
                    selected={selected}
                    tableMode={tableMode}
                    perTableSync={perTableSync}
                    setPerTableSync={setPerTableSync}
                    pipelineId={isEdit ? pipelineId : undefined}
                    sourceDbType={sourceConn?.db_type ?? null}
                    onConvertPatternToExplicit={convertPatternToExplicit}
                    patternConversionPending={expandPattern.isPending}
                  />
                )
              )}
              {step === 3 && (
                <Step3Settings
                  meta={meta}
                  setMeta={setMeta}
                  selected={selected}
                  // Same schema the deploy-time check uses (line ~1173): checking
                  // 'raw' here missed collisions in the managed database.
                  sinkSchema={managedSinkDatabase || DEFAULT_SINK_SCHEMA}
                  rules={rules}
                  setRules={setRules}
                  sinkOverrides={sinkOverrides}
                  setSinkOverrides={setSinkOverrides}
                  schedule={schedule}
                  setSchedule={setSchedule}
                  freshnessMinutes={freshnessMinutes}
                  setFreshnessMinutes={changeFreshness}
                  schemaCfg={schemaCfg}
                  tableMode={tableMode}
                  supportsSchemaAutomation={!isFileOrApi}
                  pipelineIdForExclude={isEdit ? pipelineId : undefined}
                  prefixSlug={prefixSlug}
                  sourceLabel={sourceLabel}
                  sinkLabel={sinkLabel}
                  selector={selector}
                  sync={sync}
                  perTableSync={perTableSync}
                  readerBudget={readerBudget}
                  setReaderBudget={(value) => {
                    readerBudgetTouchedRef.current = true;
                    setReaderBudget(value);
                  }}
                  maxReaderBudget={sourceReaderMax}
                />
              )}
            </>
          )}
        </WizardLayout>
      </DialogContent>
      {/* [Module4 P0-3 / 2026-05-19] In-app unsaved-changes guard. Native
          beforeunload only fires on tab close — this catches Esc / outside
          click / Cancel button. Draft is auto-saved every 1.5s so "Leave"
          is safe; only "Discard" warning would lie. Surface what we know. */}
      <ConfirmDialog
        open={closePending}
        onOpenChange={(o) => setClosePending(o)}
        title={t('pipelines.wizardV2.unsavedTitle')}
        description={t('pipelines.wizardV2.unsavedDescription')}
        confirmLabel={t('pipelines.wizardV2.unsavedConfirm')}
        cancelLabel={t('pipelines.wizardV2.unsavedCancel')}
        onConfirm={confirmClose}
      />
      <EditConflictDialog
        conflict={conflict}
        onClose={() => setConflict(null)}
        onReload={reloadLatest}
        onApply={applyMine}
      />
    </Dialog>
  );
}
