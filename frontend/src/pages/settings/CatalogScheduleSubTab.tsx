// [2026-05-28] Sub-tab "Quét nguồn" inside JobsManagementTab (Option B).
// Exposes Layer-3 auto crawl schedule toggle + cron expression. Backed by
// `system_settings` section `catalog_scheduling` (existing settings infra).
//
// Enable/disable is hot-reload (schedule reads DB per tick). Changing cron
// expression requires `dagster-daemon` restart — surfaced in UI note.
import { useEffect, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { toast } from 'sonner';
import { AlertTriangle, Info } from 'lucide-react';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { Switch } from '@/components/ui/switch';
import { Skeleton } from '@/components/ui/skeleton';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { useSettingsSection, useUpdateSection } from '@/hooks/useSettings';

const CRON_PRESETS: { labelKey: string; value: string }[] = [
  { labelKey: 'settings.catalogSchedule.preset.every30m', value: '*/30 * * * *' },
  { labelKey: 'settings.catalogSchedule.preset.hourly', value: '0 * * * *' },
  { labelKey: 'settings.catalogSchedule.preset.every6h', value: '0 */6 * * *' },
  { labelKey: 'settings.catalogSchedule.preset.daily2am', value: '0 2 * * *' },
  { labelKey: 'settings.catalogSchedule.preset.weeklySun', value: '0 23 * * 0' },
  { labelKey: 'settings.catalogSchedule.preset.custom', value: '__custom__' },
];

function matchPreset(cron: string): string {
  const hit = CRON_PRESETS.find((p) => p.value === cron);
  return hit ? hit.value : '__custom__';
}

export default function CatalogScheduleSubTab() {
  const { t } = useTranslation();
  const { data, isLoading } = useSettingsSection('catalog_scheduling');
  const update = useUpdateSection();

  const [enabled, setEnabled] = useState(false);
  const [cron, setCron] = useState('0 */6 * * *');
  const [preset, setPreset] = useState<string>('0 */6 * * *');
  const [baseline, setBaseline] = useState<{ enabled: boolean; cron: string }>({
    enabled: false,
    cron: '0 */6 * * *',
  });

  useEffect(() => {
    if (!data) return;
    const it = data.items ?? {};
    const en = Boolean(it.enabled ?? false);
    const cr = String(it.cron ?? '0 */6 * * *');
    setEnabled(en);
    setCron(cr);
    setPreset(matchPreset(cr));
    setBaseline({ enabled: en, cron: cr });
  }, [data]);

  const dirty = enabled !== baseline.enabled || cron !== baseline.cron;

  const onPresetChange = (v: string) => {
    setPreset(v);
    if (v !== '__custom__') setCron(v);
  };

  const onSave = async () => {
    // Basic cron validation — 5 fields separated by whitespace.
    const parts = cron.trim().split(/\s+/);
    if (parts.length !== 5) {
      toast.error(
        t(
          'settings.catalogSchedule.cronInvalid',
          'Cron không hợp lệ — phải đúng 5 trường (phút giờ ngày tháng thứ).',
        ),
      );
      return;
    }
    try {
      await update.mutateAsync({
        section: 'catalog_scheduling',
        items: { enabled, cron: cron.trim() },
      });
      setBaseline({ enabled, cron: cron.trim() });
      toast.success(t('settings.system.saved', 'Đã lưu'));
    } catch {
      toast.error(t('settings.system.saveFailed', 'Lưu thất bại'));
    }
  };

  if (isLoading) {
    return (
      <div className="space-y-2">
        <Skeleton className="h-9 w-full max-w-md" />
        <Skeleton className="h-48 w-full" />
      </div>
    );
  }

  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-base">
          {t('settings.catalogSchedule.title', 'Tự động quét bảng mới ở nguồn')}
        </CardTitle>
      </CardHeader>
      <CardContent className="space-y-5">
        <div className="rounded-md border border-info/30 bg-info/5 px-3 py-2 text-sm flex items-start gap-2">
          <Info className="mt-0.5 h-4 w-4 shrink-0 text-info" />
          <div className="space-y-1">
            <p>
              {t(
                'settings.catalogSchedule.explain',
                'Khi bật, hệ thống định kỳ quét schema mọi connection vai trò Source để phát hiện bảng mới ở DB nguồn. Khi có bảng mới, gửi thông báo cho admin để chủ động thêm vào pipeline.',
              )}
            </p>
            <p className="text-muted-foreground text-xs">
              {t(
                'settings.catalogSchedule.warnLoad',
                'Lưu ý: mỗi lần quét đọc information_schema + sample ~100 dòng/bảng. Với core banking source, nên đặt 1 lần/ngày off-peak.',
              )}
            </p>
          </div>
        </div>

        <div className="flex items-start justify-between gap-4 rounded-md border p-4">
          <div className="space-y-1">
            <div className="font-medium">
              {t('settings.catalogSchedule.enabled', 'Bật quét theo lịch')}
            </div>
            <p className="text-sm text-muted-foreground">
              {t(
                'settings.catalogSchedule.enabledHint',
                'Thay đổi cờ này có hiệu lực ngay ở lần tick kế tiếp (không cần restart daemon).',
              )}
            </p>
          </div>
          <Switch
            checked={enabled}
            onCheckedChange={setEnabled}
            aria-label={t('settings.catalogSchedule.enabled', 'Bật quét theo lịch')}
          />
        </div>

        <div className="space-y-2">
          <Label>
            {t('settings.catalogSchedule.cron', 'Lịch chạy (cron expression)')}
          </Label>
          <div className="grid gap-2 sm:grid-cols-[1fr_2fr]">
            <Select value={preset} onValueChange={onPresetChange}>
              <SelectTrigger>
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                {CRON_PRESETS.map((p) => (
                  <SelectItem key={p.value} value={p.value}>
                    {t(p.labelKey)}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
            <Input
              value={cron}
              onChange={(e) => {
                setCron(e.target.value);
                setPreset(matchPreset(e.target.value));
              }}
              placeholder="0 */6 * * *"
              className="font-mono"
              // Always editable: the box used to lock itself the moment the
              // typed text matched a preset. The dropdown just mirrors it.
            />
          </div>
          <div className="rounded-md border border-warning/30 bg-warning/5 px-3 py-2 text-xs text-warning flex items-start gap-2">
            <AlertTriangle className="mt-0.5 h-3.5 w-3.5 shrink-0" />
            <span>
              {t(
                'settings.catalogSchedule.cronRestartNote',
                'Thay đổi cron expression cần restart dịch vụ dagster-daemon mới có hiệu lực (giới hạn của Dagster). Chỉ thao tác bật/tắt mới hot-reload.',
              )}
            </span>
          </div>
        </div>

        <div className="flex justify-end gap-2">
          {dirty && (
            <Button
              variant="ghost"
              onClick={() => {
                setEnabled(baseline.enabled);
                setCron(baseline.cron);
                setPreset(matchPreset(baseline.cron));
              }}
              disabled={update.isPending}
            >
              {t('settings.system.discard', 'Hủy')}
            </Button>
          )}
          <Button onClick={onSave} disabled={!dirty || update.isPending}>
            {update.isPending
              ? t('settings.system.saving', 'Đang lưu...')
              : t('settings.system.save', 'Lưu')}
          </Button>
        </div>
      </CardContent>
    </Card>
  );
}
