import { useMemo } from 'react';
import { useTranslation } from 'react-i18next';
import { CheckCircle2, Circle, Lock, XCircle } from 'lucide-react';
import { Label } from '@/components/ui/label';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { useConnections } from '@/hooks/useConnections';
import { useAppConfig } from '@/hooks/useAppConfig';
import CatalogStatusWidget from '@/components/catalog/CatalogStatusWidget';
import type { Connection } from '@/types/connection';

interface Props {
  sourceConnectionId: string;
  onSourceChange: (id: string) => void;
  readOnly?: boolean;
}

// The only choice here is the source. The platform-managed destination is
// context, not a fake choice, so it is shown as a compact locked value.
export default function Step0Connect({
  sourceConnectionId,
  onSourceChange,
  readOnly = false,
}: Props) {
  const { t } = useTranslation();
  const sourcesQ = useConnections({ role: 'source', page_size: 100 });
  const appConfig = useAppConfig();
  const lakehouseDb = appConfig.data?.lakehouse_database ?? '…';
  const sinkLabel = appConfig.data?.sink_label ?? 'Lakehouse';
  const i18nSinkVars = { lakehouseDb, sinkLabel };

  const sources = sourcesQ.data?.items ?? [];

  const source = useMemo(
    () => sources.find((c) => c.id === sourceConnectionId),
    [sources, sourceConnectionId],
  );

  return (
    <div className="space-y-6">
      <div>
        <h2 className="text-lg font-semibold">{t('pipelines.wizardV2.step0.title')}</h2>
        <p className="text-sm text-muted-foreground mt-0.5">
          {t('pipelines.wizardV2.step0.subtitle')}
        </p>
      </div>

      <div className="max-w-2xl space-y-4">
        <div className="space-y-2">
          <Label className="text-sm font-medium flex items-center gap-1.5">
            {t('pipelines.wizardV2.step0.source')}
            {readOnly && <Lock className="h-3 w-3 text-muted-foreground" />}
          </Label>
          <Select
            value={sourceConnectionId || undefined}
            onValueChange={onSourceChange}
            disabled={readOnly}
          >
            <SelectTrigger className="min-w-0 [&>span]:truncate [&>span]:text-left">
              <SelectValue placeholder={t('pipelines.wizardV2.step0.selectSource')} />
            </SelectTrigger>
            <SelectContent>
              {sources.map((c) => (
                <SelectItem key={c.id} value={c.id}>
                  {c.name} <span className="text-xs text-muted-foreground">({c.db_type})</span>
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
          {source && <ConnectionHealthIndicator conn={source} />}
          {readOnly && (
            <p className="text-[11px] text-muted-foreground">
              {t('pipelines.wizardV2.sourceLockedHint')}
            </p>
          )}
        </div>

        <div className="flex flex-wrap items-center gap-2 rounded-md border bg-muted/30 px-3 py-2 text-xs text-muted-foreground">
          <Lock className="h-3.5 w-3.5 shrink-0" />
          <span>{t('pipelines.wizardV2.step0.destinationContext', 'Đích dữ liệu')}:</span>
          <span className="font-mono font-medium text-foreground">{lakehouseDb}</span>
          <span>({sinkLabel})</span>
          <span className="sr-only">
            {t('pipelines.wizardV2.sinkInternalLockedHint', i18nSinkVars)}
          </span>
        </div>
      </div>

      {source && (
        <div className="space-y-2">
          <Label className="text-sm font-medium">
            {t('pipelines.wizardV2.step0.catalogStatus')}
          </Label>
          <CatalogStatusWidget connectionId={source.id} />
        </div>
      )}
    </div>
  );
}

function ConnectionHealthIndicator({ conn }: { conn: Connection }) {
  const { t } = useTranslation();
  const status = conn.last_test_status;
  if (status === 'success') {
    return (
      <div className="flex items-center gap-1.5 text-xs text-success">
        <CheckCircle2 className="h-3.5 w-3.5" />
        <span>{t('pipelines.wizardV2.step0.health.healthy')}</span>
      </div>
    );
  }
  if (status === 'failed') {
    return (
      <div className="flex items-center gap-1.5 text-xs text-destructive">
        <XCircle className="h-3.5 w-3.5" />
        <span>{t('pipelines.wizardV2.step0.health.failed')}</span>
        {conn.last_test_message && (
          <span className="text-muted-foreground truncate">— {conn.last_test_message}</span>
        )}
      </div>
    );
  }
  return (
    <div className="flex items-center gap-1.5 text-xs text-muted-foreground">
      <Circle className="h-3.5 w-3.5" />
      <span>{t('pipelines.wizardV2.step0.health.untested')}</span>
    </div>
  );
}
