import { useEffect, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { toast } from 'sonner';
import { extractApiError, toastApiError } from '@/lib/apiError';
import { CheckCircle2, Play, XCircle } from 'lucide-react';
import {
  Dialog,
  DialogContent,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import { NumericInput } from '@/components/ui/numeric-input';
import { Label } from '@/components/ui/label';
import { Button } from '@/components/ui/button';
import { Switch } from '@/components/ui/switch';
import { Skeleton } from '@/components/ui/skeleton';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import api from '@/lib/api';
import {
  useCreateAlertRule,
  useUpdateAlertRule,
} from '@/hooks/useMonitoring';
import type {
  AlertRule,
  AlertRuleCreate,
  AlertSeverity,
  AlertType,
  ComparisonOp,
  NotificationChannel,
} from '@/types/monitoring';

interface Props {
  open: boolean;
  onClose: () => void;
  rule?: AlertRule | null;
}

const ALERT_TYPES: AlertType[] = [
  'job_failed',
  'job_duration',
  'sla_breach',
  'row_anomaly',
  'no_data',
  'system_resource',
  'dq_drop',
  'custom_promql',
];
const DATABASE_ALERT_TYPES = new Set<AlertType>([
  'job_failed',
  'job_duration',
  'sla_breach',
  'no_data',
  'dq_drop',
]);

// [M4] PromQL preset templates — banking VN ops context. Copy-paste starting
// points to lower the PromQL learning curve for first-time admins.
// label/description are rendered via t('monitoring.promqlPreset.<id>.{label,description}').
interface PromqlPreset {
  id: string;
  alert_type: AlertType;
  promql: string;
  comparison_op: ComparisonOp;
  threshold: number;
}
const PROMQL_PRESETS: PromqlPreset[] = [
  {
    id: 'pipeline_failed_5m',
    alert_type: 'job_failed',
    promql:
      'sum(increase(dataplatform_pipeline_runs_total{status="failed"}[5m]))',
    comparison_op: '>',
    threshold: 0,
  },
  {
    id: 'pipeline_duration_p95',
    alert_type: 'job_duration',
    promql:
      'histogram_quantile(0.95, sum by (le) (rate(dataplatform_pipeline_run_duration_seconds_bucket[15m])))',
    comparison_op: '>',
    threshold: 1800,
  },
  {
    id: 'no_data_15m',
    alert_type: 'no_data',
    promql:
      'sum(increase(dataplatform_pipeline_runs_total[15m]))',
    comparison_op: '==',
    threshold: 0,
  },
  {
    id: 'host_memory_high',
    alert_type: 'system_resource',
    promql:
      '(1 - node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes) * 100',
    comparison_op: '>',
    threshold: 90,
  },
  {
    id: 'dq_score_drop',
    alert_type: 'dq_drop',
    promql: 'avg(dataplatform_dq_score_per_asset)',
    comparison_op: '<',
    threshold: 80,
  },
];

const SEVERITIES: AlertSeverity[] = ['info', 'warning', 'error', 'critical'];
const OPS: ComparisonOp[] = ['>', '<', '>=', '<=', '==', '!='];
const CHANNELS: NotificationChannel[] = [
  'in_app',
  'email',
  'telegram',
];

const EMPTY: AlertRuleCreate = {
  name: '',
  display_name: '',
  description: '',
  alert_type: 'custom_promql',
  promql_query: '',
  comparison_op: '>',
  threshold: 0,
  duration_seconds: 60,
  evaluation_interval: 60,
  severity: 'warning',
  channels: ['in_app'],
  enabled: true,
};

// [M3] Result type for the Test PromQL probe — shape mirrors Prometheus
// vector instant query: list of {metric, value: [ts, "value"]} dicts.
type PromInstantSample = {
  metric?: Record<string, string>;
  value?: [number, string];
};
type TestState =
  | { kind: 'idle' }
  | { kind: 'loading' }
  | { kind: 'ok'; samples: PromInstantSample[] }
  | { kind: 'error'; message: string };

export default function AlertRuleForm({ open, onClose, rule }: Props) {
  const { t } = useTranslation();
  const [form, setForm] = useState<AlertRuleCreate>(EMPTY);
  const [test, setTest] = useState<TestState>({ kind: 'idle' });
  // [M8-NEW-1 2026-05-20] Remount key for the PromQL preset Select so it
  // visually resets to the placeholder after each preset apply.
  const [presetSelectKey, setPresetSelectKey] = useState(0);
  // [M8-C3 audit round 3] Track the PromQL that was last tested so we can
  // mark results as stale when the user edits the query after testing.
  const testedPromqlRef = useRef<string>('');
  const createMut = useCreateAlertRule();
  const updateMut = useUpdateAlertRule();

  useEffect(() => {
    if (rule) {
      setForm({
        name: rule.name,
        display_name: rule.display_name ?? '',
        description: rule.description ?? '',
        alert_type: rule.alert_type,
        promql_query: rule.promql_query,
        comparison_op: rule.comparison_op,
        threshold: Number(rule.threshold),
        duration_seconds: rule.duration_seconds,
        evaluation_interval: rule.evaluation_interval,
        severity: rule.severity,
        channels: rule.channels,
        enabled: rule.enabled,
      });
    } else {
      setForm(EMPTY);
    }
    setTest({ kind: 'idle' });
    testedPromqlRef.current = '';
  }, [rule, open]);

  const onChange = <K extends keyof AlertRuleCreate>(
    key: K,
    value: AlertRuleCreate[K],
  ) => setForm((f) => ({ ...f, [key]: value }));

  // [M8-M1 audit round 3] Clone mode: rule object exists but id is empty
  const isEdit = !!rule && !!rule.id;
  const isDatabaseAlert = DATABASE_ALERT_TYPES.has(form.alert_type);

  // [ISS-37] Client-side snake_case validation on the rule name. Backend
  // already enforces but immediate feedback prevents the user from filling
  // out the whole form, hitting Submit, and getting a backend 400.
  // Same limits as the API (AlertRuleCreate: 3–255 chars, snake_case).
  const NAME_REGEX = /^[a-z0-9_]{3,255}$/;
  const nameInvalid = form.name.length > 0 && !NAME_REGEX.test(form.name);

  const onSubmit = async () => {
    if (!form.name.trim() || !form.promql_query.trim()) {
      toast.error(t('monitoring.nameAndPromqlRequired'));
      return;
    }
    try {
      if (isEdit) {
        await updateMut.mutateAsync({ id: rule!.id, payload: form });
        toast.success(t('monitoring.ruleUpdated'));
      } else {
        await createMut.mutateAsync(form);
        toast.success(t('monitoring.ruleCreated'));
      }
      onClose();
    } catch (e: unknown) {
      toastApiError(e, isEdit ? t('monitoring.updateRuleFailed') : t('monitoring.createRuleFailed'));
    }
  };

  const toggleChannel = (ch: NotificationChannel) => {
    const has = form.channels.includes(ch);
    onChange(
      'channels',
      has ? form.channels.filter((c) => c !== ch) : [...form.channels, ch],
    );
  };

  // [M3] Probe PromQL against Prometheus via existing /monitoring/metrics/instant
  // endpoint. Returns list of vector samples; empty list = query is valid but
  // matches no series right now (still useful — operator sees no syntax error).
  const onTestPromql = async () => {
    if (!form.promql_query.trim()) {
      toast.error(t('monitoring.enterPromqlBeforeTest'));
      return;
    }
    setTest({ kind: 'loading' });
    // [M8-C3 audit round 3] Snapshot the query being tested so stale detection works.
    const querySnapshot = form.promql_query;
    try {
      const { data } = await api.get<PromInstantSample[]>(
        '/monitoring/metrics/instant',
        { params: { q: querySnapshot } },
      );
      testedPromqlRef.current = querySnapshot;
      setTest({ kind: 'ok', samples: Array.isArray(data) ? data : [] });
    } catch (e: unknown) {
      const msg = extractApiError(e, t('monitoring.promqlInvalid'));
      testedPromqlRef.current = querySnapshot;
      setTest({ kind: 'error', message: msg });
    }
  };

  // [M4] Apply preset — fills PromQL + alert_type + comparison + threshold.
  // Doesn't touch name/severity/channels (operator-specific).
  const applyPreset = (presetId: string) => {
    const p = PROMQL_PRESETS.find((x) => x.id === presetId);
    if (!p) return;
    setForm((f) => ({
      ...f,
      alert_type: p.alert_type,
      promql_query: p.promql,
      comparison_op: p.comparison_op,
      threshold: p.threshold,
      description: f.description || t(`monitoring.promqlPreset.${p.id}.description`),
    }));
    setTest({ kind: 'idle' });
    testedPromqlRef.current = '';
  };

  return (
    <Dialog open={open} onOpenChange={(o) => !o && onClose()}>
      <DialogContent dismissOnOutsideClick={false} className="max-w-2xl max-h-[90vh] overflow-y-auto">
        <DialogHeader>
          {/* [M8-M1 audit round 3] Clone shows "Tạo" title, not "Sửa" */}
          <DialogTitle>
            {isEdit ? t('monitoring.editRuleTitle') : t('monitoring.createRuleTitle')}
          </DialogTitle>
        </DialogHeader>

        <div className="grid gap-4 py-2">
          <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
            <div className="space-y-1.5">
              <Label>{t('monitoring.fieldName')}</Label>
              <Input
                value={form.name}
                onChange={(e) => onChange('name', e.target.value)}
                placeholder="pipeline_failed_any"
                disabled={isEdit}
                aria-invalid={nameInvalid}
                className={nameInvalid ? 'border-destructive focus-visible:ring-destructive' : ''}
              />
              {nameInvalid && (
                <p className="text-xs text-destructive">
                  {t('monitoring.nameSnakeCaseHint')}
                </p>
              )}
            </div>
            <div className="space-y-1.5">
              <Label>{t('monitoring.fieldDisplayName')}</Label>
              <Input
                value={form.display_name ?? ''}
                onChange={(e) => onChange('display_name', e.target.value)}
                placeholder={t('monitoring.displayNamePlaceholder')}
              />
            </div>
          </div>

          <div className="space-y-1.5">
            <Label>{t('monitoring.fieldDescription')}</Label>
            <Input
              value={form.description ?? ''}
              onChange={(e) => onChange('description', e.target.value)}
            />
          </div>

          <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
            <div className="space-y-1.5">
              <Label>{t('monitoring.fieldType')}</Label>
              <Select
                value={form.alert_type}
                onValueChange={(v) => onChange('alert_type', v as AlertType)}
                disabled={isEdit}
              >
                <SelectTrigger>
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {ALERT_TYPES.map((at) => (
                    <SelectItem key={at} value={at}>
                      {t(`monitoring.alertType.${at}`)}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>
            <div className="space-y-1.5">
              <Label>{t('monitoring.fieldSeverity')}</Label>
              <Select
                value={form.severity}
                onValueChange={(v) =>
                  onChange('severity', v as AlertSeverity)
                }
              >
                <SelectTrigger>
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {SEVERITIES.map((s) => (
                    <SelectItem key={s} value={s}>
                      {t(`monitoring.severity.${s}`)}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>
          </div>

          {/* [M4] Preset templates — placed above PromQL textarea so they
              prefill the field before the operator starts typing. */}
          {/* [M8-NEW-1 2026-05-20] presetSelectKey bumps on each apply so
              Radix Select remounts and SelectValue re-shows the placeholder
              instead of the last-picked label (controlled value="" alone is
              not enough — Radix caches the visible label internally). */}
          <div className="space-y-1.5">
            <Label>{t('monitoring.promqlPresetsLabel')}</Label>
            <Select
              key={presetSelectKey}
              value=""
              onValueChange={(v) => {
                applyPreset(v);
                setPresetSelectKey((k) => k + 1);
              }}
            >
              <SelectTrigger>
                <SelectValue placeholder={t('monitoring.promqlPresetsPlaceholder')} />
              </SelectTrigger>
              <SelectContent>
                {PROMQL_PRESETS.map((p) => (
                  <SelectItem key={p.id} value={p.id}>
                    <div className="flex flex-col">
                      <span>{t(`monitoring.promqlPreset.${p.id}.label`)}</span>
                      <span className="text-xs text-muted-foreground">
                        {t(`monitoring.promqlPreset.${p.id}.description`)}
                      </span>
                    </div>
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>

          <div className="space-y-1.5">
            <div className="flex items-center justify-between">
              <Label>PromQL</Label>
              {/* [M3] Test button — probes Prometheus instant API. Empty
                  result = query syntactically valid but matches no series. */}
              {!isDatabaseAlert && (
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  onClick={onTestPromql}
                  disabled={test.kind === 'loading' || !form.promql_query.trim()}
                  className="h-7 text-xs"
                >
                  <Play className="h-3 w-3 mr-1" />
                  {test.kind === 'loading' ? t('monitoring.testing') : t('monitoring.testPromql')}
                </Button>
              )}
            </div>
            <textarea
              value={form.promql_query}
              onChange={(e) => {
                onChange('promql_query', e.target.value);
                // [M8-C3 audit round 3] Don't clear test result on edit —
                // keep it visible but stale-indicated via testedPromqlRef comparison.
              }}
              className="min-h-24 w-full rounded-md border bg-background px-3 py-2 text-sm font-mono"
              placeholder='sum(increase(dataplatform_pipeline_runs_total{status="failed"}[5m]))'
            />
            {isDatabaseAlert && (
              <p className="text-xs text-muted-foreground">
                {t('monitoring.databaseAlertQueryHint')}
              </p>
            )}
            {/* [Module8 P1-7 / 2026-05-19] Skeleton block during test —
                consistent with other loading patterns in the app. */}
            {test.kind === 'loading' && (
              <div className="rounded-md border bg-muted/40 p-2 space-y-1.5">
                <div className="text-xs text-muted-foreground">
                  {t('monitoring.testingPromql')}
                </div>
                <Skeleton className="h-4 w-full" />
                <Skeleton className="h-4 w-full" />
                <Skeleton className="h-4 w-3/4" />
              </div>
            )}
            {/* [M8-C3 audit round 3] Stale indicator: when PromQL has changed
                since the last test, dim the result and show a warning label
                so the user doesn't mistake old results for the current query. */}
            {test.kind === 'ok' && (() => {
              const isStale = form.promql_query !== testedPromqlRef.current;
              return (
                <div className={`rounded-md border bg-muted/40 p-2 text-xs space-y-1 ${isStale ? 'opacity-50' : ''}`}>
                  {isStale && (
                    <div className="text-amber-600 font-medium text-xs mb-1">
                      {t('monitoring.staleResult')}
                    </div>
                  )}
                  <div className="flex items-center gap-1.5 text-green-700">
                    <CheckCircle2 className="h-3.5 w-3.5" />
                    <span className="font-medium">
                      {t('monitoring.promqlValidSeries', { n: test.samples.length })}
                    </span>
                  </div>
                  {test.samples.slice(0, 5).map((s, i) => (
                    <div
                      key={i}
                      className="font-mono text-muted-foreground truncate"
                    >
                      {JSON.stringify(s.metric ?? {})} ={' '}
                      <span className="text-foreground font-medium">
                        {s.value?.[1] ?? '—'}
                      </span>
                    </div>
                  ))}
                  {test.samples.length > 5 && (
                    <div className="text-muted-foreground">
                      {t('monitoring.moreRows', { n: test.samples.length - 5 })}
                    </div>
                  )}
                  {test.samples.length === 0 && (
                    <div className="text-muted-foreground">
                      {t('monitoring.noSeriesMatch')}
                    </div>
                  )}
                </div>
              );
            })()}
            {test.kind === 'error' && (() => {
              const isStale = form.promql_query !== testedPromqlRef.current;
              return (
                <div className={`rounded-md border border-destructive/30 bg-destructive/5 p-2 text-xs ${isStale ? 'opacity-50' : ''}`}>
                  {isStale && (
                    <div className="text-amber-600 font-medium text-xs mb-1">
                      {t('monitoring.staleResult')}
                    </div>
                  )}
                  <div className="flex items-start gap-1.5 text-destructive">
                    <XCircle className="h-3.5 w-3.5 mt-0.5 shrink-0" />
                    <span>{test.message}</span>
                  </div>
                </div>
              );
            })()}
          </div>

          <div className="grid grid-cols-3 gap-3">
            <div className="space-y-1.5">
              <Label>{t('monitoring.fieldOperator')}</Label>
              <Select
                value={form.comparison_op}
                onValueChange={(v) =>
                  onChange('comparison_op', v as ComparisonOp)
                }
              >
                <SelectTrigger>
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {OPS.map((o) => (
                    <SelectItem key={o} value={o}>
                      {o}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>
            <div className="space-y-1.5">
              <Label>{t('monitoring.fieldThreshold')}</Label>
              <NumericInput
                emptyValue={0}
                value={form.threshold}
                onValueChange={(v) => onChange('threshold', v ?? 0)}
              />
            </div>
            <div className="space-y-1.5">
              <Label>{t('monitoring.fieldDuration')}</Label>
              <NumericInput
                integer
                min={0}
                max={86400}
                emptyValue={0}
                value={form.duration_seconds ?? 0}
                onValueChange={(v) => onChange('duration_seconds', v ?? 0)}
              />
            </div>
          </div>

          {/* [M8-M2 audit round 3] evaluation_interval with preset buttons + "giây" hint */}
          <div className="space-y-1.5">
            <Label>{t('monitoring.fieldEvalInterval')}</Label>
            <div className="flex items-center gap-2">
              <NumericInput
                integer
                min={15}
                max={3600}
                emptyValue={60}
                value={form.evaluation_interval ?? 60}
                onValueChange={(v) => onChange('evaluation_interval', v ?? 60)}
                className="w-28"
              />
              <span className="text-xs text-muted-foreground">{t('monitoring.seconds')}</span>
              <div className="flex gap-1">
                {[
                  { label: '1m', value: 60 },
                  { label: '5m', value: 300 },
                  { label: '15m', value: 900 },
                ].map((p) => (
                  <Button
                    key={p.value}
                    type="button"
                    variant={
                      form.evaluation_interval === p.value
                        ? 'default'
                        : 'outline'
                    }
                    size="sm"
                    className="h-7 text-xs px-2"
                    onClick={() => onChange('evaluation_interval', p.value)}
                  >
                    {p.label}
                  </Button>
                ))}
              </div>
            </div>
          </div>

          <div className="space-y-1.5">
            <Label>{t('monitoring.fieldChannels')}</Label>
            <div className="flex flex-wrap gap-2">
              {CHANNELS.map((ch) => {
                const active = form.channels.includes(ch);
                return (
                  <Button
                    key={ch}
                    type="button"
                    variant={active ? 'default' : 'outline'}
                    size="sm"
                    onClick={() => toggleChannel(ch)}
                  >
                    {t(`monitoring.channel.${ch}`)}
                  </Button>
                );
              })}
            </div>
            {/* [M12] Discoverability — admin chọn email/telegram nhưng không
                biết kênh được cấu hình ở đâu. Link đến SystemSettingsPage
                (đã có sẵn từ Sprint G3, không cần build mới). */}
            {(form.channels.includes('email') ||
              form.channels.includes('telegram')) && (
              <p className="text-xs text-muted-foreground">
                {t('monitoring.channelConfigHintPrefix')}{' '}
                <a
                  href="/settings?tab=system"
                  className="text-primary hover:underline"
                  target="_blank"
                  rel="noopener noreferrer"
                >
                  {t('monitoring.channelConfigHintLink')}
                </a>{' '}
                {t('monitoring.channelConfigHintSuffix')}
              </p>
            )}
          </div>

          <div className="flex items-center gap-2 pt-2">
            <Switch
              checked={form.enabled ?? true}
              onCheckedChange={(c) => onChange('enabled', c)}
              id="enabled"
            />
            <Label htmlFor="enabled" className="cursor-pointer">
              {t('monitoring.enableRule')}
            </Label>
          </div>
        </div>

        <DialogFooter>
          <Button variant="ghost" onClick={onClose}>
            {t('common.cancel')}
          </Button>
          <Button
            onClick={onSubmit}
            disabled={createMut.isPending || updateMut.isPending || nameInvalid}
          >
            {isEdit ? t('common.save') : t('common.create')}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
