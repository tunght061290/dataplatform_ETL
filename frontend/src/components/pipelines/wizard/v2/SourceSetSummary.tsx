import { CalendarClock, Check, Layers } from 'lucide-react';
import { Button } from '@/components/ui/button';
import type { PickedTable } from '@/components/catalog/TablePicker';
import type { ScheduleValue } from './ScheduleSection';

// [OpenSpec 011] Step "Đồng bộ" for a pipeline of source sets: nothing to
// choose (no watermark — the month is in the table name), so it explains
// what a run does and offers the schedule the sets were sized for.

export function suggestedSourceSetCron(rows: PickedTable[]): string {
  // Month tables appear on the 1st–2nd; snapshots go a day later so the two
  // kinds do not read the same source on the same evening.
  return rows.every((r) => r.sourceSet?.kind === 'snapshot') ? '0 20 3-9 * *' : '0 20 2-8 * *';
}

function exampleMonths(): { run: string; period: string } {
  const d = new Date();
  const run = new Date(d.getFullYear(), d.getMonth() + 1, 2);
  const period = new Date(d.getFullYear(), d.getMonth(), 1);
  return {
    run: `02/${String(run.getMonth() + 1).padStart(2, '0')}`,
    period: `${String(period.getMonth() + 1).padStart(2, '0')}/${period.getFullYear()}`,
  };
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
  const ex = exampleMonths();
  const periodic = rows.filter((r) => r.sourceSet?.kind === 'periodic');
  const snapshots = rows.filter((r) => r.sourceSet?.kind === 'snapshot');
  const days = cron.split(' ')[2];

  return (
    <div className="space-y-4">
      <div>
        <h2 className="text-lg font-semibold">Cách nạp bảng gộp</h2>
        <p className="mt-0.5 text-sm text-muted-foreground">
          Không cần chọn cột mốc: kỳ nằm sẵn trong tên bảng nguồn. Mỗi lần chạy chỉ thay đúng phần của mình trong bảng
          đích, trong một giao dịch — người đọc thấy bản cũ cho tới khi bản mới ghi xong.
        </p>
      </div>

      {periodic.length > 0 && (
        <div className="rounded-md border p-3 text-sm space-y-1.5">
          <div className="flex items-center gap-2 font-medium"><Layers className="h-4 w-4" /> Theo tháng ({periodic.length} bảng đích)</div>
          <ul className="ml-6 list-disc space-y-1 text-muted-foreground">
            <li>Chạy ngày {ex.run} nạp kỳ {ex.period}: xóa kỳ {ex.period} ở đích rồi ghi lại từ mọi bảng tỉnh của kỳ đó.</li>
            <li>Tháng sau nạp lại kỳ đó một lần nữa: nguồn đã sửa thì thay, giống hệt lần trước thì đánh dấu <b>đã chốt</b> và thôi đọc.</li>
            <li>Lỡ một tháng thì lượt kế tiếp nạp bù kỳ còn thiếu; bảng tỉnh chưa có hoặc mới tạo dưới 1 giờ thì chờ lượt hôm sau.</li>
          </ul>
        </div>
      )}
      {snapshots.length > 0 && (
        <div className="rounded-md border p-3 text-sm space-y-1.5">
          <div className="flex items-center gap-2 font-medium"><Layers className="h-4 w-4" /> Hiện trạng ({snapshots.length} bảng đích)</div>
          <ul className="ml-6 list-disc space-y-1 text-muted-foreground">
            <li>Mỗi tháng chụp một lần: thay toàn bộ nội dung bảng đích bằng dữ liệu hiện tại của mọi bảng nguồn.</li>
            <li>Bảng nguồn có cột mới thì đích tự thêm cột; nguồn rỗng bất thường thì không thay.</li>
          </ul>
        </div>
      )}

      <div className="flex flex-wrap items-center justify-between gap-3 rounded-md border bg-muted/30 p-3 text-sm">
        <div className="flex items-start gap-2">
          <CalendarClock className="mt-0.5 h-4 w-4 shrink-0" />
          <div>
            <div className="font-medium">Lịch gợi ý: 20:00 ngày {days} hằng tháng</div>
            <div className="text-xs text-muted-foreground">
              Ngày đã nạp đủ thì các lượt sau tự bỏ qua, không tạo run. Lượt tự động chỉ chạy trong 18:00–02:00.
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
