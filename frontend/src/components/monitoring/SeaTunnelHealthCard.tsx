// SeaTunnel engine health for the batch platform: is the Zeta cluster
// reachable, and how many jobs are running on it right now. Every batch
// table load is one SeaTunnel job, so a down engine means no load can start.
import { useTranslation } from 'react-i18next';
import { CheckCircle2, Cpu, XCircle } from 'lucide-react';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Skeleton } from '@/components/ui/skeleton';
import { Badge } from '@/components/ui/badge';
import type { SeaTunnelHealth } from '@/types/monitoring';

interface Props {
  seatunnel: SeaTunnelHealth | null | undefined;
  loading: boolean;
}

export default function SeaTunnelHealthCard({ seatunnel, loading }: Props) {
  const { t } = useTranslation();
  if (!loading && !seatunnel) return null;
  const up = seatunnel?.status === 'up';

  return (
    <Card>
      <CardHeader className="pb-3">
        <CardTitle className="text-base flex items-center justify-between gap-2 flex-wrap">
          <span className="flex items-center gap-2">
            <Cpu className="h-4 w-4" />
            {t('monitoring.seatunnel.title', 'SeaTunnel (máy nạp dữ liệu)')}
          </span>
          {seatunnel && (
            <Badge
              variant={up ? 'default' : 'destructive'}
              className="flex items-center gap-1 font-normal text-[10px] h-5"
            >
              {up ? <CheckCircle2 className="h-3 w-3" /> : <XCircle className="h-3 w-3" />}
              {up ? t('monitoring.seatunnel.up', 'Đang chạy') : t('monitoring.seatunnel.down', 'Không kết nối được')}
            </Badge>
          )}
        </CardTitle>
      </CardHeader>
      <CardContent>
        {loading ? (
          <Skeleton className="h-10 w-full" />
        ) : up ? (
          <p className="text-sm">
            {t('monitoring.seatunnel.runningJobs', {
              n: seatunnel?.running_jobs ?? 0,
              defaultValue: 'Số job đang chạy: {{n}}',
            })}
          </p>
        ) : (
          <p className="text-sm text-destructive">
            {t(
              'monitoring.seatunnel.downHint',
              'Không gọi được REST API của SeaTunnel (SEATUNNEL_API_URL). Lượt nạp mới sẽ không gửi được job cho tới khi cụm hoạt động lại.',
            )}
          </p>
        )}
      </CardContent>
    </Card>
  );
}
