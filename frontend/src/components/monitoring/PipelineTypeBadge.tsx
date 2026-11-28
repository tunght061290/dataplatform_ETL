// [M14] Visual separator between scheduled batch jobs and streaming CDC.
// Operators wire dashboards that mix uptime (CDC) with run-count (batch),
// so an at-a-glance Type chip on every row prevents misreading the data.
import { Badge } from '@/components/ui/badge';
import type { PipelineType } from '@/types/pipeline';

export function PipelineTypeBadge({ type }: { type: PipelineType }) {
  if (type === 'cdc') {
    return (
      <Badge variant="info" className="font-mono text-[10px] px-1.5 py-0">
        CDC
      </Badge>
    );
  }
  return (
    <Badge variant="secondary" className="font-mono text-[10px] px-1.5 py-0">
      BATCH
    </Badge>
  );
}
