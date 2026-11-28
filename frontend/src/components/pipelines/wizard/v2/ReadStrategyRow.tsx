/** Reader controls never change the business filter or the saved legacy domain. */
import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Gauge, ChevronDown } from 'lucide-react';
import type { ReadPlanSuggestion } from '@/types/pipeline';

interface Override {
  partition_column?: string | null;
  partition_values?: string | null;
  reader_parallelism?: number | null;
  partition_splits?: number | null;
  partition_lower_bound?: string | null;
  partition_upper_bound?: string | null;
  read_split_mode?: string | null;
}
type Choice = 'auto' | 'single' | 'native';
interface Props {
  plan?: ReadPlanSuggestion | null;
  override: Override;
  dbType?: string | null;
  onChange: (patch: Override) => void;
}
const NATIVE = 'auto:segments';
// The whole LIST domain read from the Oracle dictionary: it restricts no rows,
// so switching it to native partitions or to automatic is not a scope change.
const ORACLE_LIST = 'oracle:list';

export function ReadStrategyRow({ plan, override, dbType, onChange }: Props) {
  const { t } = useTranslation();
  const [open, setOpen] = useState(false);
  const legacyDomain = !!override.partition_values
    && override.partition_values !== NATIVE && override.partition_values !== ORACLE_LIST;
  const legacyRange = !!override.partition_column && !override.partition_values && override.reader_parallelism !== 1;
  const choice: Choice = override.reader_parallelism === 1 ? 'single'
    : override.partition_values === NATIVE ? 'native' : 'auto';
  const nativeSupported = dbType === 'oracle' && !legacyDomain;
  const label = (c: Choice) => t(`pipelines.wizardV2.step3.readChoice.${c}`);
  const summary = legacyRange ? t('pipelines.wizardV2.step3.readLegacyRange', { key: override.partition_column })
    : t('pipelines.wizardV2.step3.readChoiceSummary', { choice: label(choice) });
  const change = (next: Choice) => {
    if (next === 'native' && !nativeSupported) return;
    // Existing value domains restrict rows. Retain them when adjusting reader
    // count; clearing one is a scope change, not a performance setting.
    if (legacyDomain) {
      onChange({ reader_parallelism: next === 'single' ? 1 : null });
      return;
    }
    onChange({
      partition_column: null,
      partition_values: next === 'native' ? NATIVE : null,
      reader_parallelism: next === 'single' ? 1 : null,
      partition_splits: null,
      partition_lower_bound: null,
      partition_upper_bound: null,
    });
  };
  return (
    <div className="rounded-md border bg-muted/30" data-testid="read-strategy">
      <div className="flex flex-wrap items-center gap-2 px-3 py-2 text-xs">
        <Gauge className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />
        <span className="font-medium">{summary}</span>
        <button type="button" aria-expanded={open} onClick={() => setOpen(v => !v)}
          className="ml-auto inline-flex items-center gap-1 rounded px-1.5 py-0.5 text-muted-foreground hover:bg-muted hover:text-foreground">
          {t('pipelines.wizardV2.step3.readPlanChange')}
          <ChevronDown className={`h-3 w-3 transition-transform ${open ? 'rotate-180' : ''}`} />
        </button>
      </div>
      {open && <div className="space-y-3 border-t px-3 py-3">
        <div className="flex flex-wrap gap-2" role="group" aria-label={t('pipelines.wizardV2.step3.readPlanChange')}>
          {(['auto', 'single', 'native'] as Choice[]).map(c => (
            <button key={c} type="button" aria-pressed={!legacyRange && choice === c}
              disabled={c === 'native' && !nativeSupported} onClick={() => change(c)}
              className={`rounded-md border px-2.5 py-1.5 text-xs disabled:cursor-not-allowed disabled:opacity-50 ${!legacyRange && choice === c ? 'border-primary bg-primary/10 font-medium' : 'hover:bg-muted'}`}>
              {label(c)}
            </button>
          ))}
        </div>
        <p className="text-xs leading-relaxed text-muted-foreground">{t(`pipelines.wizardV2.step3.readChoiceHelp.${choice}`)}</p>
        {choice === 'native' && nativeSupported && <label className="flex items-start gap-2 text-xs">
          <input type="checkbox" className="mt-0.5" checked={override.read_split_mode !== 'off'}
            onChange={e => onChange({ read_split_mode: e.target.checked ? null : 'off' })} />
          <span>
            <span className="font-medium">{t('pipelines.wizardV2.step3.readSplitHeavy')}</span>
            <span className="block text-muted-foreground">{t('pipelines.wizardV2.step3.readSplitHeavyHelp')}</span>
          </span>
        </label>}
        {choice === 'auto' && dbType === 'oracle' && !legacyDomain && !legacyRange && <label className="flex items-start gap-2 text-xs">
          <input type="checkbox" className="mt-0.5" checked={override.read_split_mode !== 'off'}
            onChange={e => onChange({ read_split_mode: e.target.checked ? null : 'off' })} />
          <span>
            <span className="font-medium">{t('pipelines.wizardV2.step3.readSplitPlain')}</span>
            <span className="block text-muted-foreground">{t('pipelines.wizardV2.step3.readSplitPlainHelp')}</span>
          </span>
        </label>}
        {!nativeSupported && <p className="text-xs text-muted-foreground">{t(legacyDomain ? 'pipelines.wizardV2.step3.readLegacyDomain' : 'pipelines.wizardV2.step3.readNativeUnsupported')}</p>}
        {!plan && <p className="text-xs text-muted-foreground">{t('pipelines.wizardV2.step3.readMetadataUnknown')}</p>}
        <p className="text-xs text-muted-foreground">{t('pipelines.wizardV2.step3.readScopeUnchanged')}</p>
      </div>}
    </div>
  );
}
