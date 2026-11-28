import { useTranslation } from 'react-i18next';
import { AlertTriangle } from 'lucide-react';
import { Link } from 'react-router-dom';
import type { SinkCollisionItem } from '@/types/pipeline';

// [D-053 P5 Phase 3.8 / 2026-05-14] Cross-pipeline sink collision warning.
//
// Khác với CollisionBanner (đỏ, intra-pipeline) — banner này màu amber, cảnh báo
// rằng sink_table đề xuất đã được pipeline KHÁC đang dùng trong cùng sink_schema.
// KHÔNG hard-block ở FE: deploy vẫn được phép vì:
//   1. User có thể chủ ý overwrite (case merge 2 pipeline cũ vào 1).
//   2. BE chưa có UNIQUE constraint nên cũng không gate cứng.
// Trách nhiệm là phải làm user thấy rõ + cho action force-rename inline.

interface Props {
  collisions: SinkCollisionItem[];
  isLoading: boolean;
}

export default function CrossPipelineCollisionBanner({ collisions, isLoading }: Props) {
  const { t } = useTranslation();
  if (isLoading) return null;
  if (collisions.length === 0) return null;

  // Group by pipeline để hiển thị compact: "Pipeline X: orders, customers".
  const byPipeline = new Map<string, { name: string; tables: string[] }>();
  for (const c of collisions) {
    const cur = byPipeline.get(c.pipeline_id) ?? { name: c.pipeline_name, tables: [] };
    cur.tables.push(c.sink_table);
    byPipeline.set(c.pipeline_id, cur);
  }

  return (
    <div className="rounded-md border-2 border-amber-500/60 bg-amber-50 dark:bg-amber-950/20 p-3 space-y-1.5">
      <div className="flex items-start gap-2">
        <AlertTriangle className="h-4 w-4 mt-0.5 text-amber-600 dark:text-amber-400 shrink-0" />
        <div className="flex-1 min-w-0">
          <div className="text-sm font-semibold text-amber-900 dark:text-amber-200">
            {t('pipelines.wizardV2.crossCollision.title', { count: collisions.length })}
          </div>
          <div className="text-xs text-amber-800/80 dark:text-amber-300/80 mt-0.5">
            {t('pipelines.wizardV2.crossCollision.subtitle')}
          </div>
        </div>
      </div>
      <ul className="pl-6 space-y-0.5 text-xs">
        {[...byPipeline.entries()].map(([pid, { name, tables }]) => (
          <li key={pid} className="text-amber-900 dark:text-amber-200">
            <Link
              to={`/pipelines/${pid}`}
              className="font-medium underline-offset-2 hover:underline"
              target="_blank"
              rel="noreferrer"
            >
              {name}
            </Link>
            <span className="text-muted-foreground">: </span>
            <span className="font-mono">{tables.join(', ')}</span>
          </li>
        ))}
      </ul>
    </div>
  );
}
