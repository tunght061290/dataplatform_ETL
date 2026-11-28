// SubscriptionMatrixPage — admin: edit role × event_type matrix.
import { useMemo, useState } from 'react';
import GuidanceLightbulb from '@/guidance/GuidanceLightbulb';
import { useTranslation } from 'react-i18next';
import { toast } from 'sonner';
import { toastApiError } from '@/lib/apiError';
import { Save } from 'lucide-react';
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from '@/components/ui/card';
import { Button } from '@/components/ui/button';
import { Switch } from '@/components/ui/switch';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { Skeleton } from '@/components/ui/skeleton';
import {
  useBulkUpdateMatrix,
  useSubscriptionMatrix,
} from '@/hooks/useNotifications';
import type { MatrixBulkUpdateRow, MatrixRow, Scope } from '@/types/notification';

const EVENT_TYPES = [
  'ALERT_FIRING',
  'ALERT_RESOLVED',
  'PIPELINE_FAILED',
  'PIPELINE_SUCCESS',
  'DQ_FAILED',
  'TRANSFORM_FAILED',
  'SCHEMA_CHANGE',
];

const EVENT_LABEL_KEYS: Record<string, string> = {
  ALERT_FIRING: 'admin.subscriptionMatrix.eventAlertFiring',
  ALERT_RESOLVED: 'admin.subscriptionMatrix.eventAlertResolved',
  PIPELINE_FAILED: 'admin.subscriptionMatrix.eventPipelineFailed',
  PIPELINE_SUCCESS: 'admin.subscriptionMatrix.eventPipelineSuccess',
  DQ_FAILED: 'admin.subscriptionMatrix.eventDqFailed',
  TRANSFORM_FAILED: 'admin.subscriptionMatrix.eventTransformFailed',
  SCHEMA_CHANGE: 'admin.subscriptionMatrix.eventSchemaChange',
};

interface PendingChange {
  id: string;
  scope?: Scope;
  enabled?: boolean;
}

export default function SubscriptionMatrixPage() {
  const { t } = useTranslation();
  const { data: rows, isLoading } = useSubscriptionMatrix();
  const bulkUpdate = useBulkUpdateMatrix();
  const [pending, setPending] = useState<Map<string, PendingChange>>(new Map());

  const roles = useMemo(() => {
    if (!rows) return [] as string[];
    return Array.from(new Set(rows.map((r) => r.role_name))).sort();
  }, [rows]);

  const eventTypes = useMemo(() => {
    if (!rows) return [] as string[];
    const available = new Set(rows.map((row) => row.event_type));
    const known = EVENT_TYPES.filter((eventType) => available.has(eventType));
    const future = Array.from(available)
      .filter((eventType) => !EVENT_TYPES.includes(eventType))
      .sort();
    return [...known, ...future];
  }, [rows]);

  const byKey = useMemo(() => {
    const m = new Map<string, MatrixRow>();
    (rows || []).forEach((r) => m.set(`${r.role_name}:${r.event_type}`, r));
    return m;
  }, [rows]);

  const getValue = (row: MatrixRow) => {
    const change = pending.get(row.id);
    return {
      scope: change?.scope ?? row.scope,
      enabled: change?.enabled ?? row.enabled,
    };
  };

  const setChange = (row: MatrixRow, partial: Partial<PendingChange>) => {
    setPending((prev) => {
      const next = new Map(prev);
      const cur = next.get(row.id) || { id: row.id };
      const merged: PendingChange = { ...cur, ...partial };
      // Invariant: scope="none" ⇔ enabled=false. Otherwise the row says
      // "subscribed but to nothing", which fires no notifications and just
      // confuses admins. Auto-sync whichever side wasn't explicitly set.
      const effectiveScope = merged.scope ?? row.scope;
      const effectiveEnabled = merged.enabled ?? row.enabled;
      if ('scope' in partial && partial.scope === 'none' && effectiveEnabled) {
        merged.enabled = false;
      } else if ('enabled' in partial && partial.enabled === true && effectiveScope === 'none') {
        merged.scope = 'own';
      } else if ('enabled' in partial && partial.enabled === false && effectiveScope !== 'none') {
        merged.scope = 'none';
      }
      next.set(row.id, merged);
      return next;
    });
  };

  const onSave = async () => {
    if (pending.size === 0) return;
    const payload: MatrixBulkUpdateRow[] = Array.from(pending.values());
    try {
      await bulkUpdate.mutateAsync(payload);
      toast.success(t('admin.subscriptionMatrix.cellsUpdated', { count: payload.length }));
      setPending(new Map());
    } catch (e) {
      toastApiError(e, t('admin.subscriptionMatrix.updateFailed'));
    }
  };

  return (
    <div className="space-y-4 p-6">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-2xl font-semibold flex items-center gap-2">{t('admin.subscriptionMatrix.title')}<GuidanceLightbulb /></h1>
          <p className="text-sm text-muted-foreground">
            {t('admin.subscriptionMatrix.subtitle')}
          </p>
        </div>
        <Button onClick={onSave} disabled={pending.size === 0 || bulkUpdate.isPending}>
          <Save className="mr-2 h-4 w-4" />
          {t('admin.subscriptionMatrix.save', { count: pending.size })}
        </Button>
      </div>

      <Card>
        <CardHeader>
          <CardTitle>{t('admin.subscriptionMatrix.cardTitle')}</CardTitle>
          <CardDescription>
            <b>Scope:</b> {t('admin.subscriptionMatrix.scopeHint')}
          </CardDescription>
        </CardHeader>
        <CardContent className="overflow-x-auto">
          {isLoading && <Skeleton className="h-64" />}
          {!isLoading && rows && (
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>{t('admin.subscriptionMatrix.eventColumn')}</TableHead>
                  {roles.map((r) => (
                    <TableHead key={r} className="text-center">
                      {r.toUpperCase()}
                    </TableHead>
                  ))}
                </TableRow>
              </TableHeader>
              <TableBody>
                {eventTypes.map((evt) => (
                  <TableRow key={evt}>
                    <TableCell className="whitespace-nowrap font-medium">
                      <div>{EVENT_LABEL_KEYS[evt] ? t(EVENT_LABEL_KEYS[evt]) : evt}</div>
                      <div className="text-[10px] text-muted-foreground">{evt}</div>
                    </TableCell>
                    {roles.map((role) => {
                      const row = byKey.get(`${role}:${evt}`);
                      if (!row) {
                        return (
                          <TableCell key={role} className="text-center text-muted-foreground">
                            —
                          </TableCell>
                        );
                      }
                      const v = getValue(row);
                      const dirty = pending.has(row.id);
                      return (
                        <TableCell
                          key={role}
                          className={`text-center ${dirty ? 'bg-amber-50 dark:bg-amber-900/20' : ''}`}
                        >
                          <div className="flex flex-col items-center gap-1">
                            <Switch
                              checked={v.enabled}
                              onCheckedChange={(e) => setChange(row, { enabled: e })}
                            />
                            <Select
                              value={v.scope}
                              onValueChange={(s) => setChange(row, { scope: s as Scope })}
                            >
                              <SelectTrigger className="h-7 w-24 text-xs">
                                <SelectValue />
                              </SelectTrigger>
                              <SelectContent>
                                <SelectItem value="all">all</SelectItem>
                                <SelectItem value="own">own</SelectItem>
                                <SelectItem value="none">none</SelectItem>
                              </SelectContent>
                            </Select>
                          </div>
                        </TableCell>
                      );
                    })}
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          )}
        </CardContent>
      </Card>
    </div>
  );
}
