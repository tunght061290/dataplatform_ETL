import { useTranslation } from 'react-i18next';

const num = (value: unknown) => (typeof value === 'number' && Number.isFinite(value) ? value : 0);

// Shown on a run whose Oracle reads were split into ROWID ranges: automatically
// (oracle_rowid_mode = "auto") or by an explicit one-table trial.
export default function BatchReadTrialSummary({ metadata }: {
  metadata?: Record<string, unknown> | null;
}) {
  const { t } = useTranslation();
  const trial = metadata?.oracle_rowid_trial === true;
  const rawPlans = metadata?.oracle_rowid_plans;
  const plans = Array.isArray(rawPlans)
    ? rawPlans.filter((plan): plan is Record<string, unknown> =>
      plan !== null && typeof plan === 'object' && !Array.isArray(plan))
    : null;
  if (!trial && !(plans && plans.length)) return null;

  const readers = plans?.reduce((sum, plan) => sum + num(plan.reader_count), 0) ?? 0;
  const chunks = plans?.reduce((sum, plan) => sum + num(plan.chunk_count), 0) ?? 0;
  const sampleSeconds = plans?.reduce((sum, plan) => {
    const sampling = plan.sampling as Record<string, unknown> | undefined;
    return sum + num(sampling?.seconds);
  }, 0) ?? 0;
  const tables = (plans ?? []).map(plan => String(plan.sink_table ?? plan.table ?? '')).filter(Boolean);
  const state = plans === null ? 'preparing' : plans.length ? 'applied' : 'fallback';
  const verified = typeof metadata?.oracle_rowid_topology_verified_at === 'string';

  return <div className="rounded-md border border-primary/30 bg-primary/5 p-3 text-sm">
    <p className="font-medium">{t('batchOps.readTrial.title')}</p>
    <p className="mt-1 text-muted-foreground">{t(`batchOps.readTrial.${state}`)}</p>
    {state === 'applied' && readers > 0 && chunks > 0 && <p className="mt-1">
      {t('batchOps.readTrial.summary', { readers, chunks, seconds: sampleSeconds.toFixed(0) })}
    </p>}
    {state === 'applied' && tables.length > 0 && <p className="mt-1 break-all">
      {t('batchOps.readTrial.tables', { tables: tables.join(', ') })}
    </p>}
    {state === 'applied' && verified && <p className="mt-1">{t('batchOps.readTrial.verified')}</p>}
    <p className="mt-1 text-xs text-muted-foreground">{t('batchOps.readTrial.consistency')}</p>
    {trial && <p className="mt-1 text-xs text-muted-foreground">{t('batchOps.readTrial.runOnly')}</p>}
  </div>;
}
