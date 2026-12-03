import { CalendarClock, Check, Layers } from 'lucide-react';
import { Button } from '@/components/ui/button';
import type { PickedTable } from '@/components/catalog/TablePicker';
import type { SourceSetConfig } from '@/types/pipeline';
import type { ScheduleValue } from './ScheduleSection';

// [OpenSpec 011] Step "Đồng bộ" for a pipeline of source sets: nothing to
// choose (no watermark — the period is in the table name), so it says what a
// run does and offers a schedule that fits the sets' cadence.

const EVERY: Record<NonNullable<SourceSetConfig['snapshot_every']>, string> = {
  run: 'mỗi lần chạy',
  day: 'mỗi ngày một lần',
  month: 'mỗi tháng một lần',
};

function loadsDaily(cfg?: SourceSetConfig): boolean {
  if (!cfg) return false;
  if (cfg.kind === 'snapshot') return (cfg.snapshot_every ?? 'run') !== 'month';
  return cfg.table.includes('{YYYYMMDD}');
}

export function suggestedSourceSetCron(rows: PickedTable[]): string {
  // A set that loads every day runs nightly. Monthly sets run on the first
  // evenings of the month: the later evenings only catch up a late source,
  // and snapshots go a day after the periods so both do not read the source
  // on the same evening.
  if (rows.some((r) => loadsDaily(r.sourceSet))) return '0 1 * * *';
  return rows.every((r) => r.sourceSet?.kind === 'snapshot') ? '0 20 3-9 * *' : '0 20 2-8 * *';
}

function cronLabel(cron: string): string {
  const [min, hour, days] = cron.split(' ');
  const time = `${hour.padStart(2, '0')}:${min.padStart(2, '0')}`;
  return days === '*' ? `${time} hằng ngày` : `${time} ngày ${days} hằng tháng`;
}

export default function SourceSetSummary({
  rows,
  schedule,
  setSchedule,
}: {
  rows: PickedTable[];
  schedule: ScheduleValue;
  setSchedule: (value: ScheduleValue) => void;
}) {
  const cron = suggestedSourceSetCron(rows);
  const applied = schedule.schedule_type === 'cron' && schedule.cron_expression?.trim() === cron;
  const periodic = rows.filter((r) => r.sourceSet?.kind === 'periodic');
  const snapshots = rows.filter((r) => r.sourceSet?.kind === 'snapshot');
  const everies = [...new Set(snapshots.map((r) => EVERY[r.sourceSet?.snapshot_every ?? 'run']))];
  const windows = [...new Set(rows.map((r) => r.sourceSet?.window).filter(Boolean))];

  return (
    <div className="space-y-4">
      <div>
        <h2 className="text-lg font-semibold">Cách nạp bảng gộp</h2>
        <p className="mt-0.5 text-sm text-muted-foreground">
          Không cần cột mốc: kỳ nằm trong tên bảng. Mỗi lần chạy chỉ thay phần của mình trong bảng đích; người đọc
          thấy bản cũ cho tới khi bản mới ghi xong.
        </p>
      </div>

      {periodic.length > 0 && (
        <div className="space-y-1.5 rounded-md border p-3 text-sm">
          <div className="flex items-center gap-2 font-medium"><Layers className="h-4 w-4" /> Theo kỳ ({periodic.length} bảng đích)</div>
          <ul className="ml-6 list-disc space-y-1 text-muted-foreground">
            <li>Nạp kỳ gần nhất: xóa kỳ đó ở đích rồi ghi lại từ mọi bảng nguồn của kỳ.</li>
            <li>Chu kỳ sau nạp lại để so: nguồn đã sửa thì thay, giống hệt thì <b>đã chốt</b> và thôi đọc.</li>
            <li>Lỡ lượt thì lượt sau nạp bù; bảng nguồn chưa có thì chờ lượt sau.</li>
          </ul>
        </div>
      )}
      {snapshots.length > 0 && (
        <div className="space-y-1.5 rounded-md border p-3 text-sm">
          <div className="flex items-center gap-2 font-medium"><Layers className="h-4 w-4" /> Hiện trạng ({snapshots.length} bảng đích)</div>
          <ul className="ml-6 list-disc space-y-1 text-muted-foreground">
            <li>Thay cả bảng đích bằng dữ liệu hiện tại của mọi bảng nguồn, {everies.join(' / ')}.</li>
            <li>Bảng nguồn có cột mới thì đích tự thêm cột.</li>
          </ul>
        </div>
      )}

      <div className="flex flex-wrap items-center justify-between gap-3 rounded-md border bg-muted/30 p-3 text-sm">
        <div className="flex items-start gap-2">
          <CalendarClock className="mt-0.5 h-4 w-4 shrink-0" />
          <div>
            <div className="font-medium">Lịch gợi ý: {cronLabel(cron)}</div>
            <div className="text-xs text-muted-foreground">
              Đã nạp đủ thì lượt sau tự bỏ qua, không tạo run.
              {windows.length > 0 && ` Lượt tự động chỉ chạy trong ${windows.join(', ')}.`}
            </div>
          </div>
        </div>
        <Button
          type="button"
          size="sm"
          variant={applied ? 'secondary' : 'default'}
          disabled={applied}
          onClick={() => setSchedule({ ...schedule, schedule_type: 'cron', cron_expression: cron })}
        >
          {applied ? <><Check className="mr-1 h-3.5 w-3.5" /> Đã đặt lịch này</> : 'Dùng lịch gợi ý'}
        </Button>
      </div>
    </div>
  );
}
