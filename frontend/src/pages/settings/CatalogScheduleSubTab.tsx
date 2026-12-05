// [2026-05-28] Sub-tab "Quét nguồn" inside JobsManagementTab.
// Exposes Layer-3 auto crawl schedule toggle + visual cron builder. Backed by
// `system_settings` section `catalog_scheduling` (existing settings infra).
//
// Both the on/off flag and the cron are re-read by the Dagster schedule every
// 5 minutes, so a saved change applies without restarting dagster-daemon. The
// API returns the effective values (env defaults) while nothing is saved yet.
import { useEffect, useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { toast } from 'sonner';
import { AlertTriangle, Info } from 'lucide-react';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Button } from '@/components/ui/button';
import { Switch } from '@/components/ui/switch';
import { Skeleton } from '@/components/ui/skeleton';
import ScheduleSection from '@/components/pipelines/wizard/v2/ScheduleSection';
import { checkCron } from '@/lib/cron';
import { useSettingsSection, useUpdateSection } from '@/hooks/useSettings';

export default function CatalogScheduleSubTab() {
  const { t } = useTranslation();
  const { data, isLoading } = useSettingsSection('catalog_scheduling');
  const update = useUpdateSection();

  const [enabled, setEnabled] = useState(false);
  const [cron, setCron] = useState('0 */6 * * *');
  const [resetKey, setResetKey] = useState(0);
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
    setBaseline({ enabled: en, cron: cr });
    setResetKey((k) => k + 1);
  }, [data]);

  const cronCheck = useMemo(() => checkCron(cron), [cron]);
  const dirty = enabled !== baseline.enabled || cron.trim() !== baseline.cron.trim();

  const onSave = async () => {
    const trimmed = cron.trim();
    if (!cronCheck.valid) {
      toast.error(
        cronCheck.error ||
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
        items: { enabled, cron: trimmed },
      });
      setCron(trimmed);
      setBaseline({ enabled, cron: trimmed });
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
                'Lưu ý: mỗi lần quét đọc information_schema và lấy mẫu ~100 dòng/bảng. Với nguồn nghiệp vụ lớn, nên đặt 1 lần/ngày ngoài giờ cao điểm.',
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

        <div className="space-y-3">
          <ScheduleSection
            key={resetKey}
            cronOnly
            label={t('settings.catalogSchedule.cron', 'Lịch chạy')}
            value={{ schedule_type: 'cron', cron_expression: cron }}
            onChange={(next) => setCron(next.cron_expression ?? '')}
          />
          <div className="rounded-md border border-warning/30 bg-warning/5 px-3 py-2 text-xs text-warning flex items-start gap-2">
            <AlertTriangle className="mt-0.5 h-3.5 w-3.5 shrink-0" />
            <span>
              {t(
                'settings.catalogSchedule.cronRestartNote',
                'Thay đổi có hiệu lực trong vòng 5 phút, không cần khởi động lại dịch vụ. Lịch được tính theo múi giờ hệ thống; lịch dày hơn 5 phút/lần chỉ chạy tối đa 5 phút/lần.',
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
                setResetKey((k) => k + 1);
              }}
              disabled={update.isPending}
            >
              {t('settings.system.discard', 'Hủy')}
            </Button>
          )}
          <Button
            onClick={onSave}
            disabled={!dirty || !cronCheck.valid || update.isPending}
          >
            {update.isPending
              ? t('settings.system.saving', 'Đang lưu...')
              : t('settings.system.save', 'Lưu')}
          </Button>
        </div>
      </CardContent>
    </Card>
  );
}
